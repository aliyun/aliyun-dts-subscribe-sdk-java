package com.aliyun.dts.subscribe.clients.recordgenerator;

import com.aliyun.dts.subscribe.clients.exception.DTSBaseException;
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
import org.apache.avro.generic.GenericData;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.specific.SpecificData;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Reads the fixed wire schema in formats.avro.Record without resolving it for each value.
 * Each queued record owns its decoder. The Avro object stays private until both images
 * have been decoded, since callers can also access its generated public fields.
 */
final class DtsAvroDecoder {
    private static final SourceType[] SOURCES = SourceType.values();
    private static final Operation[] OPERATIONS = Operation.values();
    private static final EmptyObject[] EMPTY_OBJECTS = EmptyObject.values();

    // Match SpecificDatumReader's array type and its schema with the Java package namespace.
    private static final Schema SCHEMA = SpecificData.get().getSchema(Record.class);
    private static final Schema TIMESTAMPS = SCHEMA.getField("processTimestamps").schema().getTypes().get(1);
    private static final Schema FIELDS = SCHEMA.getField("fields").schema().getTypes().get(2);
    private static final Schema BEFORE = SCHEMA.getField("beforeImages").schema().getTypes().get(2);
    private static final Schema AFTER = SCHEMA.getField("afterImages").schema().getTypes().get(2);

    private enum Part { HEADER, FIELDS, BEFORE, AFTER }

    private final Record record;
    private BinaryDecoder in;
    private Part decoded = Part.HEADER;
    private DTSBaseException failure;

    DtsAvroDecoder(byte[] data) {
        in = DecoderFactory.get().binaryDecoder(data, null);
        try {
            record = new Record(in.readInt(), in.readLong(), in.readLong(),
                    in.readString(), in.readString(), in.readString(),
                    new Source(readEnum(SOURCES), in.readString()), readEnum(OPERATIONS),
                    present() ? in.readString() : null, readTimestamps(), readTags(), null, null, null);
        } catch (IOException | RuntimeException e) {
            throw new DTSBaseException("Invalid DTS Avro header", e);
        }
    }

    Record header() {
        return record;
    }

    void readFields() {
        readThrough(Part.FIELDS);
    }

    void readBefore() {
        readThrough(Part.BEFORE);
    }

    Record readAll() {
        readThrough(Part.AFTER);
        return record;
    }

    private synchronized void readThrough(Part requested) {
        if (decoded.compareTo(requested) >= 0) {
            return;
        }
        if (failure != null) {
            throw failure;
        }
        try {
            if (decoded == Part.HEADER) {
                record.setFields(readUnion(FIELDS));
                decoded = Part.FIELDS;
            }
            if (decoded == Part.FIELDS && requested != Part.FIELDS) {
                record.setBeforeImages(readUnion(BEFORE));
                decoded = Part.BEFORE;
            }
            if (requested == Part.AFTER) {
                record.setAfterImages(readUnion(AFTER));
                decoded = Part.AFTER;
                in = null;
            }
        } catch (IOException | RuntimeException e) {
            // A partial read moved the cursor. Never reinterpret later bytes on retry.
            in = null;
            failure = new DTSBaseException("Invalid DTS Avro payload after " + decoded, e);
            throw failure;
        }
    }

    private <T> T readEnum(T[] values) throws IOException {
        int ordinal = in.readEnum();
        if (ordinal < 0 || ordinal >= values.length) {
            throw new IOException("Invalid enum ordinal " + ordinal);
        }
        return values[ordinal];
    }

    private boolean present() throws IOException {
        int index = in.readIndex();
        if (index == 0 || index == 1) {
            return index == 1;
        }
        throw new IOException("Invalid nullable union branch " + index);
    }

    private List<Long> readTimestamps() throws IOException {
        if (!present()) {
            return null;
        }
        long count = in.readArrayStart();
        List<Long> timestamps = new GenericData.Array<>((int) Math.min(count, 1024), TIMESTAMPS);
        for (; count != 0; count = in.arrayNext()) {
            for (long i = 0; i < count; i++) {
                timestamps.add(in.readLong());
            }
        }
        return timestamps;
    }

    private Map<String, String> readTags() throws IOException {
        Map<String, String> tags = new HashMap<>();
        for (long count = in.readMapStart(); count != 0; count = in.mapNext()) {
            for (long i = 0; i < count; i++) {
                tags.put(in.readString(), in.readString());
            }
        }
        return tags;
    }

    // fields, beforeImages and afterImages are each a union of null, string and array.
    private Object readUnion(Schema arraySchema) throws IOException {
        int branch = in.readIndex();
        switch (branch) {
            case 0: return null;
            case 1: return in.readString();
            case 2:
                long count = in.readArrayStart();
                // Limit the initial allocation even if a corrupt block advertises a huge count.
                List<Object> values = new GenericData.Array<>((int) Math.min(count, 1024), arraySchema);
                for (; count != 0; count = in.arrayNext()) {
                    for (long i = 0; i < count; i++) {
                        values.add(arraySchema == FIELDS ? new Field(in.readString(), in.readInt()) : readValue());
                    }
                }
                return values;
            default: throw new IOException("Invalid field or image union branch " + branch);
        }
    }

    private Object readValue() throws IOException {
        int branch = in.readIndex();
        switch (branch) {
            case 0: return null;
            case 1: return new Integer(in.readInt(), in.readString());
            case 2: return new Character(in.readString(), in.readBytes(null));
            case 3: return new Decimal(in.readString(), in.readInt(), in.readInt());
            case 4: return new Float(in.readDouble(), in.readInt(), in.readInt());
            case 5: return new Timestamp(in.readLong(), in.readInt());
            case 6: return readDateTime();
            case 7: return new TimestampWithTimeZone(readDateTime(), in.readString());
            case 8: return new BinaryGeometry(in.readString(), in.readBytes(null));
            case 9: return new TextGeometry(in.readString(), in.readString());
            case 10: return new BinaryObject(in.readString(), in.readBytes(null));
            case 11: return new TextObject(in.readString(), in.readString());
            case 12: return readEnum(EMPTY_OBJECTS);
            default: throw new IOException("Invalid row value union branch " + branch);
        }
    }

    private DateTime readDateTime() throws IOException {
        return new DateTime(nullableInt(), nullableInt(), nullableInt(), nullableInt(),
                nullableInt(), nullableInt(), nullableInt());
    }

    private java.lang.Integer nullableInt() throws IOException {
        return present() ? in.readInt() : null;
    }
}
