package com.aliyun.dts.subscribe.clients.recordgenerator;

import com.aliyun.dts.subscribe.clients.formats.avro.BinaryGeometry;
import com.aliyun.dts.subscribe.clients.formats.avro.BinaryObject;
import com.aliyun.dts.subscribe.clients.formats.avro.Character;
import com.aliyun.dts.subscribe.clients.formats.avro.DateTime;
import com.aliyun.dts.subscribe.clients.formats.avro.Decimal;
import com.aliyun.dts.subscribe.clients.formats.avro.EmptyObject;
import com.aliyun.dts.subscribe.clients.formats.avro.Field;
import com.aliyun.dts.subscribe.clients.formats.avro.Float;
import com.aliyun.dts.subscribe.clients.formats.avro.Integer;
import com.aliyun.dts.subscribe.clients.formats.avro.Operation;
import com.aliyun.dts.subscribe.clients.formats.avro.Record;
import com.aliyun.dts.subscribe.clients.formats.avro.Source;
import com.aliyun.dts.subscribe.clients.formats.avro.SourceType;
import com.aliyun.dts.subscribe.clients.formats.avro.TextGeometry;
import com.aliyun.dts.subscribe.clients.formats.avro.TextObject;
import com.aliyun.dts.subscribe.clients.formats.avro.Timestamp;
import com.aliyun.dts.subscribe.clients.formats.avro.TimestampWithTimeZone;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericArray;
import org.apache.avro.generic.GenericData;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.avro.specific.SpecificDatumWriter;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class AvroCompatibilityTest {
    @Test
    public void readsEveryValueUnionAcrossMultipleArrayAndMapBlocks() throws IOException {
        List<Object> before = Arrays.asList(null, new Integer(20, "18446744073709551615"),
                new Character("utf8mb4", StandardCharsets.UTF_8.encode("中文🌊")),
                new Decimal("-123456789.01230", 14, 5), new Float(-0.0, 12, 3),
                new Timestamp(-123456789L, 987654), new DateTime(2024, 2, 29, null, null, null, null),
                new TimestampWithTimeZone(new DateTime(2025, 1, 2, 3, 4, 5, 123456), "+05:30"),
                new BinaryGeometry("POINT", ByteBuffer.wrap(new byte[]{0, 1, -1})),
                new TextGeometry("POINT", "POINT (3 4)"), new BinaryObject("BLOB", ByteBuffer.allocate(0)),
                new TextObject("JSON", "{\"名称\":\"海\"}"),
                // Keep the wire namespace from the generated schema when resolving this enum union.
                new GenericData.EnumSymbol(EmptyObject.getClassSchema(), "NULL"),
                new GenericData.EnumSymbol(EmptyObject.getClassSchema(), "NONE"),
                new Float(Double.NaN, 0, 0), new Float(Double.NEGATIVE_INFINITY, 0, 0),
                new DateTime(null, null, null, 23, 59, 58, null));
        List<Object> after = new ArrayList<>(before);
        Collections.reverse(after);
        List<Field> fields = new ArrayList<>();
        Map<String, String> tags = new LinkedHashMap<>();
        for (int i = 0; i < before.size(); i++) {
            fields.add(new Field("列" + i, i));
            tags.put("标签" + i, "内容" + i);
        }
        Record update = new Record(1, Long.MAX_VALUE, 1700000000123L, "位置", "安全位置", "事务",
                new Source(SourceType.MySQL, "8.0"), Operation.UPDATE, "业务.订单",
                Arrays.asList(Long.MIN_VALUE, 0L, Long.MAX_VALUE), tags, fields, before, after);
        // The fields, tags and images each exceed 64 bytes, forcing continuation blocks.
        assertMatchesAvro(update, new EncoderFactory().configureBlockSize(64));
    }

    @Test
    public void preservesStringBranchesForDdl() throws IOException {
        assertMatchesAvro(new Record(1, 2L, 3L, "", "", "", new Source(SourceType.Oracle, "19c"),
                Operation.DDL, "业务.订单", Collections.emptyList(), Collections.emptyMap(),
                "ddl", "旧定义", "ALTER TABLE 订单 ADD 备注 VARCHAR(64)"), null);
    }

    @Test
    public void preservesAbsentNamesAndPayloadsOnControlEvents() throws IOException {
        for (Operation op : Arrays.asList(Operation.BEGIN, Operation.COMMIT, Operation.HEARTBEAT, Operation.INIT)) {
            assertMatchesAvro(new Record(1, 2L, 3L, "", "", "", new Source(SourceType.OTHER, ""),
                    op, null, null, Collections.emptyMap(), null, null, null), null);
        }
    }

    private static void assertMatchesAvro(Record input, EncoderFactory blocking) throws IOException {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        BinaryEncoder encoder = blocking == null ? EncoderFactory.get().binaryEncoder(output, null)
                : blocking.blockingBinaryEncoder(output, null);
        new SpecificDatumWriter<Record>(Record.getClassSchema()).write(input, encoder);
        encoder.flush();
        byte[] data = output.toByteArray();
        Record expected = new SpecificDatumReader<Record>(Record.class)
                .read(null, DecoderFactory.get().binaryDecoder(data, null));
        Record actual = new AvroDeserializer().deserialize(data);
        for (Schema.Field field : Record.getClassSchema().getFields()) {
            assertEquals(input.getOperation() + "." + field.name(), expected.get(field.pos()), actual.get(field.pos()));
            if (expected.get(field.pos()) instanceof GenericArray) {
                assertTrue(field.name(), actual.get(field.pos()) instanceof GenericArray);
                assertEquals(((GenericArray<?>) expected.get(field.pos())).getSchema(),
                        ((GenericArray<?>) actual.get(field.pos())).getSchema());
            }
        }
    }
}
