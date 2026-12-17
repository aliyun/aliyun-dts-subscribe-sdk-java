package com.aliyun.dts.subscribe.clients.recordgenerator;

import com.aliyun.dts.subscribe.clients.ConsumerContext;
import com.aliyun.dts.subscribe.clients.common.RecordListener;
import com.aliyun.dts.subscribe.clients.filter.DataFilterImpl;
import com.aliyun.dts.subscribe.clients.formats.avro.Field;
import com.aliyun.dts.subscribe.clients.formats.avro.Operation;
import com.aliyun.dts.subscribe.clients.formats.avro.Record;
import com.aliyun.dts.subscribe.clients.formats.avro.Source;
import com.aliyun.dts.subscribe.clients.formats.avro.SourceType;
import com.aliyun.dts.subscribe.clients.record.DefaultUserRecord;
import com.aliyun.dts.subscribe.clients.record.OperationType;
import com.taobao.drc.togo.client.consumer.SchemafulConsumerRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.record.TimestampType;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.*;

public class LazySubscriptionTest {
    private final List<String> checkpoints = new ArrayList<>();

    @Test
    public void filteringByHeaderAndCommittingDoNotRequireFieldsOrImages() throws Exception {
        // Omit the three trailing null union tags. Reading even the field list would hit EOF.
        byte[] bytes = encode(null, null, null);
        DefaultUserRecord record = consume(Arrays.copyOf(bytes, bytes.length - 3));
        RecordListener listener = (DefaultUserRecord event) -> {
            assertEquals(7L, event.getId());
            assertEquals(OperationType.UPDATE, event.getOperationType());
            assertEquals("shop", event.getSchema().getDatabaseName().get());
            assertEquals("orders", event.getSchema().getTableName().get());
            assertEquals("MySQL", event.getSchema().getDatabaseInfo().getDatabaseType());
            assertTrue(checkpoints.isEmpty());
            event.commit("skip");
        };
        listener.consume(record);
        assertEquals(Collections.singletonList("topic-0:1234:42:skip"), checkpoints);
        assertThrows(RuntimeException.class, () -> record.getSchema().getFields());
        assertThrows(RuntimeException.class, record::getAvroRecord);
    }

    @Test
    public void fieldsAndBeforeImageDoNotRequireTheAfterImage() throws Exception {
        byte[] bytes = encode(Collections.singletonList(new Field("id", 3)), number("41"), null);
        DefaultUserRecord record = consume(Arrays.copyOf(bytes, bytes.length - 1));
        assertEquals(Collections.singletonList("id"), record.getSchema().getFieldNames());
        assertEquals("41", record.getBeforeImage().getValue("id").toString());
        assertThrows(RuntimeException.class, record::getAfterImage);
        assertThrows(RuntimeException.class, record::getAfterImage);
        assertTrue(checkpoints.isEmpty());
    }

    @Test
    public void beanReadersCanAccessThePublicAvroGetter() throws Throwable {
        DefaultUserRecord record = consume(encode(Collections.singletonList(new Field("id", 3)), null, number("42")));
        Record raw = (Record) MethodHandles.publicLookup()
                .unreflect(record.getClass().getMethod("getAvroRecord")).invoke(record);
        assertEquals(number("42"), raw.getAfterImages());
    }

    @Test
    public void legacyListenerCanReadImagesAndGetTheSameCompleteAvroObject() throws Exception {
        byte[] bytes = encode(Collections.singletonList(new Field("id", 3)), number("41"), number("42"));
        DefaultUserRecord record = consume(bytes);
        assertEquals(new TopicPartition("topic", 0), record.getTopicPartition());
        assertEquals(42L, record.getOffset());
        assertEquals("42", record.getAfterImage().getValue("id").toString());
        assertEquals("41", record.getBeforeImage().getValue(0).toString());
        assertTrue(record.getSchema().getField("id").get().isPrimary());
        assertEquals(Collections.singletonList(3), record.getSchema().getRawDataTypes());
        assertSame(record.getAfterImage(), record.getAfterImage());
        Record avro = record.getAvroRecord();
        assertSame(avro, record.getAvroRecord());
        assertEquals(number("41"), avro.getBeforeImages());
        assertEquals(number("42"), avro.getAfterImages());
        assertTrue(checkpoints.isEmpty());
    }

    private static List<?> number(String value) {
        return Collections.singletonList(new com.aliyun.dts.subscribe.clients.formats.avro.Integer(10, value));
    }

    private static byte[] encode(Object fields, Object before, Object after) throws IOException {
        Record record = new Record(1, 7L, 1234L, "pos", "safe", "tx", new Source(SourceType.MySQL, "8.0"),
                Operation.UPDATE, "shop.orders", null, Collections.singletonMap("pk_uk_info", "{\"PRIMARY\":[\"id\"]}"),
                fields, before, after);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
        new SpecificDatumWriter<Record>(Record.getClassSchema()).write(record, encoder);
        encoder.flush();
        return out.toByteArray();
    }

    private DefaultUserRecord consume(byte[] bytes) {
        ConsumerContext context = new ConsumerContext("localhost", "topic", "sid", "user", "", "1234",
                ConsumerContext.ConsumerSubscribeMode.ASSIGN);
        context.setDataFilter(DataFilterImpl.create().addFilterTuple("*", "shop", "orders", "*"));
        LinkedBlockingQueue<SchemafulConsumerRecord> input = new LinkedBlockingQueue<>();
        input.add(new SchemafulConsumerRecord("topic", 0, 42L, 9999L, TimestampType.CREATE_TIME,
                0L, bytes.length, null, bytes));
        LinkedBlockingQueue<DefaultUserRecord> output = new LinkedBlockingQueue<>();
        UserRecordGenerator generator = new UserRecordGenerator(context, input, output,
                (tp, ts, offset, metadata) -> checkpoints.add(tp + ":" + ts + ":" + offset + ":" + metadata)) {
            @Override
            protected boolean offerRecord(int timeout, TimeUnit unit, DefaultUserRecord record) {
                boolean offered = super.offerRecord(timeout, unit, record);
                context.exit();
                return offered;
            }
        };
        generator.run();
        assertEquals("The generator must deliver the header before reading the payload", 1, output.size());
        return output.remove();
    }
}
