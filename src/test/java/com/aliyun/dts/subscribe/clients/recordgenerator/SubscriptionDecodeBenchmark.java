package com.aliyun.dts.subscribe.clients.recordgenerator;

import com.aliyun.dts.subscribe.clients.ConsumerContext;
import com.aliyun.dts.subscribe.clients.formats.avro.Character;
import com.aliyun.dts.subscribe.clients.formats.avro.Field;
import com.aliyun.dts.subscribe.clients.formats.avro.Operation;
import com.aliyun.dts.subscribe.clients.formats.avro.Record;
import com.aliyun.dts.subscribe.clients.formats.avro.Source;
import com.aliyun.dts.subscribe.clients.formats.avro.SourceType;
import com.aliyun.dts.subscribe.clients.record.DefaultUserRecord;
import com.aliyun.dts.subscribe.clients.record.RowImage;
import com.taobao.drc.togo.client.consumer.SchemafulConsumerRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.record.TimestampType;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.zip.CRC32;

// Use the same compiled benchmark and separate JVMs for the two SDKs.
public final class SubscriptionDecodeBenchmark {
    private static final int COLUMNS = 32;
    private static final int SAMPLES = 128;
    private static final int WARMUP = 5;
    private static final int ROUNDS = 7;
    private static final String CHARSET = System.getProperty("dts.benchmark.charset", "utf8mb4");
    private static final TopicPartition TP = new TopicPartition("fixture", 0);
    private static volatile Object sink;
    private long checksum;
    private final byte[][] data = new byte[SAMPLES][];

    private static String text(int row, int col, int side) {
        return "\u8ba2\u5355-" + row + "-column-" + col + "-revision-" + side;
    }

    private static Object cell(int row, int col, int side) {
        if ((col & 1) == 0) {
            int n = 10000000 + row * 1000 + col + (col == 0 ? 0 : side);
            return new com.aliyun.dts.subscribe.clients.formats.avro.Integer(10, String.valueOf(n));
        }
        return new Character(CHARSET, ByteBuffer.wrap(text(row, col, side).getBytes(StandardCharsets.UTF_8)));
    }

    private SubscriptionDecodeBenchmark() throws Exception {
        AvroDeserializer decoder = new AvroDeserializer();
        SpecificDatumWriter<Record> writer = new SpecificDatumWriter<>(Record.getClassSchema());
        Map<String, String> tags = new LinkedHashMap<>();
        tags.put("pk_uk_info", "{\"PRIMARY\":[\"f0\"]}");
        tags.put("metaVersion", "7");
        List<Field> fields = new ArrayList<>();
        for (int c = 0; c < COLUMNS; c++) {
            fields.add(new Field("f" + c, (c & 1) == 0 ? 3 : 253));
        }
        CRC32 crc = new CRC32();
        long total = 0;
        for (int row = 0; row < SAMPLES; row++) {
            List<Object> before = new ArrayList<>(), after = new ArrayList<>();
            for (int c = 0; c < COLUMNS; c++) {
                before.add(cell(row, c, 0));
                after.add(cell(row, c, 1));
            }
            Record r = new Record(1, 1000L + row, 1712345678L + row, "binlog.001:" + row,
                "safe", "tx" + row, new Source(SourceType.MySQL, "8.0"), Operation.UPDATE,
                "shop.orders", null, tags, fields, before, after);
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            BinaryEncoder enc = EncoderFactory.get().binaryEncoder(out, null);
            writer.write(r, enc);
            enc.flush();
            data[row] = out.toByteArray();
            crc.update(data[row]);
            total += data[row].length;
            Record raw = decoder.deserialize(data[row]);
            DefaultUserRecord user = new DefaultUserRecord(TP, row, raw, null);
            if (raw.getOperation() != Operation.UPDATE || raw.getId() != 1000L + row
                || ((List<?>) raw.getFields()).size() != COLUMNS
                || ((List<?>) raw.getBeforeImages()).size() != COLUMNS
                || ((List<?>) raw.getAfterImages()).size() != COLUMNS
                || !user.getBeforeImage().getValue(31).toString().equals(text(row, 31, 0))
                || !user.getAfterImage().getValue(31).toString().equals(text(row, 31, 1))
                || !user.getAfterImage().getValue(2).toString().equals(String.valueOf(10000003 + row * 1000))) {
                throw new AssertionError("Invalid record " + row);
            }
        }
        System.out.printf(Locale.ROOT, "charset=%s samples=%d columns=%d avgBytes=%.1f CRC32=%08x%n",
            CHARSET, SAMPLES, COLUMNS, total / (double) SAMPLES, crc.getValue());
    }

    private static long business(RowImage image) {
        return 31L * image.getValue(2).getData().hashCode() + image.getValue(31).toString().hashCode();
    }

    private enum Access { HEADER, FULL_AVRO, BOTH_IMAGES }

    // Only the generator and the requested record access are timed. The in-memory
    // source and inline listener exclude the broker, network and thread scheduling.
    private long run(int n, Access access) {
        LinkedBlockingQueue<SchemafulConsumerRecord> input = new LinkedBlockingQueue<>();
        for (int i = 0; i < n; i++) {
            byte[] bytes = data[i % SAMPLES];
            input.add(new SchemafulConsumerRecord(TP.topic(), TP.partition(), i, 0L, TimestampType.CREATE_TIME,
                    0L, bytes.length, null, bytes));
        }
        ConsumerContext context = new ConsumerContext("localhost", TP.topic(), "bench", "user", "", "0",
                ConsumerContext.ConsumerSubscribeMode.ASSIGN) {
            @Override
            public boolean isExited() {
                return input.isEmpty() || super.isExited();
            }
        };
        checksum = 0;
        UserRecordGenerator generator = new UserRecordGenerator(context, input, new LinkedBlockingQueue<>(), null) {
            @Override
            protected boolean offerRecord(int timeout, TimeUnit unit, DefaultUserRecord record) {
                checksum += record.getId();
                switch (access) {
                    case HEADER:
                        checksum += record.getOperationType().ordinal()
                                + record.getSchema().getFullQualifiedName().get().hashCode();
                        break;
                    case FULL_AVRO:
                        Record avro = record.getAvroRecord();
                        checksum += ((List<?>) avro.getBeforeImages()).size() + ((List<?>) avro.getAfterImages()).size();
                        break;
                    case BOTH_IMAGES:
                        checksum += 37L * business(record.getBeforeImage()) + business(record.getAfterImage());
                        break;
                }
                sink = record;
                return true;
            }
        };
        try {
            long start = System.nanoTime();
            generator.run();
            long elapsed = System.nanoTime() - start;
            if (!input.isEmpty()) throw new AssertionError("Incomplete run");
            return elapsed;
        } finally {
            context.exit();
        }
    }

    public static void main(String[] args) throws Exception {
        int n = args.length == 0 ? 10000 : Integer.parseInt(args[0]);
        if (n < SAMPLES) throw new IllegalArgumentException("Need at least " + SAMPLES + " operations");
        System.out.println("SDK " + UserRecordGenerator.class.getProtectionDomain().getCodeSource().getLocation());
        System.out.printf("java=%s warmup=%d rounds=%d opsPerRound=%d%n",
                System.getProperty("java.version"), WARMUP, ROUNDS, n);
        SubscriptionDecodeBenchmark bench = new SubscriptionDecodeBenchmark();
        Access[] modes = Access.values();
        long[][] nanos = new long[modes.length][ROUNDS];
        long[] expected = new long[modes.length];
        for (int round = 0; round < WARMUP + ROUNDS; round++) {
            for (int j = 0; j < modes.length; j++) {
                int mode = (round + j) % modes.length;
                long elapsed = bench.run(n, modes[mode]);
                if (round == 0) expected[mode] = bench.checksum;
                if (bench.checksum != expected[mode]) throw new AssertionError("Unstable checksum");
                if (round >= WARMUP) nanos[mode][round - WARMUP] = elapsed;
            }
        }
        for (int m = 0; m < modes.length; m++) {
            Arrays.sort(nanos[m]);
            double median = (double) nanos[m][ROUNDS / 2] / n;
            System.out.printf(Locale.ROOT, "%s median=%.1f ns/op checksum=%d%n", modes[m], median, expected[m]);
        }
    }
}
