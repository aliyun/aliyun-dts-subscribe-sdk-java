package com.aliyun.dts.subscribe.clients.record.value;

import com.aliyun.dts.subscribe.clients.common.BytesUtil;
import com.aliyun.dts.subscribe.clients.formats.avro.Character;
import com.aliyun.dts.subscribe.clients.formats.avro.DefaultValueDeserializer;
import com.aliyun.dts.subscribe.clients.recordprocessor.FieldValue;
import org.junit.Test;

import java.io.UnsupportedEncodingException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import static org.junit.Assert.*;

public class StringValueTest {
    @Test
    public void avroCharacterPreservesMysqlCharsetAndBytes() {
        for (String alias : new String[]{"utf8mb4", "UTF8MB4", "utf8mb3", "Utf8Mb3"}) {
            String text = alias.endsWith("4") ? "订单🌊" : "订单";
            ByteBuffer bytes = ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8));
            StringValue value = (StringValue) DefaultValueDeserializer.deserialize(new Character(alias, bytes));
            assertEquals(alias, text, value.toString());
            assertEquals(text, value.toString());
            assertEquals(alias, value.getCharset());
            assertSame(bytes, value.getData());
            assertEquals(0, bytes.position());
            assertEquals(bytes.capacity(), value.size());
        }
    }

    @Test
    public void byteConversionsHandleMysqlAliasesWithoutChangingTheEncoding() throws Exception {
        for (String alias : new String[]{"UTF8MB4", "utf8mb4", "UTF8MB3", "utf8mb3"}) {
            String text = alias.endsWith("4") ? "商品🎁" : "商品";
            byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
            assertArrayEquals(bytes, BytesUtil.toBytes(text, alias));
            assertEquals(text, BytesUtil.toString(bytes, alias));
        }
        assertThrows(UnsupportedEncodingException.class, () -> BytesUtil.toString(new byte[]{1}, "unknown-charset"));
    }

    @Test
    public void fieldValueUsesTheSameMysqlAliases() {
        FieldValue field = new FieldValue();
        field.setValue("中文".getBytes(StandardCharsets.UTF_8));
        for (String alias : new String[]{"utf8mb3", "UTF8MB4", "utf8mb4"}) {
            field.setEncoding(alias);
            assertEquals("中文", field.toString());
        }
    }

    @Test
    public void preservesJdkEncodingPrecedenceAndFallbacks() {
        ByteBuffer data = ByteBuffer.wrap(new byte[]{(byte) 0x80, 65});
        // JDK latin1 means ISO-8859-1, while the MySQL fallback table maps it to Cp1252.
        assertEquals("\u0080A", new StringValue(data, "latin1").toString());
        assertEquals("\u0080A", new StringValue(data, "binary").toString());
        assertEquals("8041", new StringValue(data, null).toString());
        assertEquals("8041", new StringValue(data, "").toString());
        assertEquals("unknown-charset_'8041'", new StringValue(data, "unknown-charset").toString());
        StringValue direct = new StringValue("中文🌊");
        assertEquals("中文🌊", direct.toString());
        assertArrayEquals("中文🌊".getBytes(StandardCharsets.UTF_8), direct.getData().array());
    }
}
