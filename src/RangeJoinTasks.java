import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.Function;

/** The Spark task for one shared Parquet range. Owner: Pranay. */
public final class RangeJoinTasks {
    private static final Configuration PARQUET_CONFIG = new Configuration();
    private static final long CACHE_LIMIT = 256L * 1024 * 1024;
    private static final Map<String, long[]> CACHE = new LinkedHashMap<>(256, 0.75f, true);
    private static long cacheBytes;

    private static final class Tokens {
        final long first;
        final long second;

        Tokens(long first, long second) {
            this.first = first;
            this.second = second;
        }
    }

    private static final class Rows {
        final List<Tokens> previous = new ArrayList<>();
        final List<Tokens> arriving = new ArrayList<>();
    }

    private static long[] fragment(String path) throws IOException {
        synchronized (CACHE) {
            long[] existing = CACHE.get(path);
            if (existing != null) {
                return existing;
            }
        }
        long[] values = new long[4096];
        int length = 0;
        try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), new Path(path))
                .withConf(new Configuration(PARQUET_CONFIG)).build()) {
            Group row;
            while ((row = reader.read()) != null) {
                if (length == values.length) {
                    values = java.util.Arrays.copyOf(values, values.length * 2);
                }
                values[length++] = row.getLong("join_key", 0);
                values[length++] = row.getLong("batch_id", 0);
                values[length++] = row.getLong("h1", 0);
                values[length++] = row.getLong("h2", 0);
            }
        }
        long[] result = java.util.Arrays.copyOf(values, length);
        cache(path, result);
        return result;
    }

    private static void cache(String path, long[] rows) {
        long bytes = (long) rows.length * Long.BYTES;
        if (bytes > CACHE_LIMIT) {
            return;
        }
        synchronized (CACHE) {
            long[] replaced = CACHE.put(path, rows);
            cacheBytes += bytes - (replaced == null ? 0 : (long) replaced.length * Long.BYTES);
            Iterator<long[]> oldest = CACHE.values().iterator();
            while (cacheBytes > CACHE_LIMIT && oldest.hasNext()) {
                cacheBytes -= (long) oldest.next().length * Long.BYTES;
                oldest.remove();
            }
        }
    }

    public static void register(byte[] payload) {
        ByteBuffer buffer = ByteBuffer.wrap(payload).order(ByteOrder.LITTLE_ENDIAN);
        while (buffer.hasRemaining()) {
            byte[] name = new byte[buffer.getInt()];
            buffer.get(name);
            long[] rows = new long[buffer.getInt()];
            buffer.asLongBuffer().get(rows);
            buffer.position(buffer.position() + rows.length * Long.BYTES);
            cache(new String(name, StandardCharsets.UTF_8), rows);
        }
    }

    private static Map<Long, Rows> read(List<String> paths, int batch) throws IOException {
        Map<Long, Rows> byKey = new HashMap<>();
        for (String path : paths) {
            long[] values = fragment(path);
            for (int i = 0; i < values.length; i += 4) {
                Rows key = byKey.computeIfAbsent(values[i], unused -> new Rows());
                List<Tokens> destination = values[i + 1] == batch ? key.arriving : key.previous;
                destination.add(new Tokens(values[i + 2], values[i + 3]));
            }
        }
        return byKey;
    }

    private static void addPairs(List<Tokens> left, List<Tokens> right, long[] result) {
        result[0] += (long) left.size() * right.size();
        long first = 0;
        long second = 0;
        for (Tokens r : left) {
            for (Tokens s : right) {
                first += r.first * s.first;
                second += r.second * s.second;
            }
        }
        result[1] += first;
        result[2] += second;
    }

    private static final class JoinRange implements Function<List<List<String>>, byte[]> {
        private static final long serialVersionUID = 1L;
        private final int batch;

        JoinRange(int batch) {
            this.batch = batch;
        }

        @Override
        public byte[] call(List<List<String>> paths) throws IOException {
            Map<Long, Rows> left = read(paths.get(0), batch);
            Map<Long, Rows> right = read(paths.get(1), batch);
            ByteBuffer output = ByteBuffer.allocate(Math.min(left.size(), right.size()) * 32)
                                          .order(ByteOrder.LITTLE_ENDIAN);
            for (Map.Entry<Long, Rows> entry : left.entrySet()) {
                Rows r = entry.getValue();
                Rows s = right.get(entry.getKey());
                if (s == null) {
                    continue;
                }
                long[] result = new long[3];
                addPairs(r.arriving, s.arriving, result);
                addPairs(r.arriving, s.previous, result);
                addPairs(r.previous, s.arriving, result);
                if (result[0] > 0) {
                    output.putLong(entry.getKey()).putLong(result[0]).putLong(result[1]).putLong(result[2]);
                }
            }
            byte[] result = new byte[output.position()];
            output.flip();
            output.get(result);
            return result;
        }
    }

    public static byte[] run(JavaSparkContext spark, String descriptions, int batch) throws IOException {
        List<List<List<String>>> tasks = new ObjectMapper().readValue(
                descriptions, new TypeReference<List<List<List<String>>>>() { });
        List<byte[]> pieces = spark.parallelize(tasks, tasks.size()).map(new JoinRange(batch)).collect();
        int length = pieces.stream().mapToInt(piece -> piece.length).sum();
        ByteBuffer output = ByteBuffer.allocate(length);
        pieces.forEach(output::put);
        return output.array();
    }
}
