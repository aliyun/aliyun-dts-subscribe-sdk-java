package com.aliyun.dts.subscribe.clients.recordgenerator;

import com.aliyun.dts.subscribe.clients.formats.avro.Record;
import com.aliyun.dts.subscribe.clients.record.AvroRecordParser;
import com.aliyun.dts.subscribe.clients.record.DefaultUserRecord;
import com.aliyun.dts.subscribe.clients.record.RecordSchema;
import com.aliyun.dts.subscribe.clients.record.RowImage;
import com.aliyun.dts.subscribe.clients.recordfetcher.OffsetCommitCallBack;
import org.apache.kafka.common.TopicPartition;

/** Keeps the original listener API while deferring the variable-size parts of a record. */
public final class LazyUserRecord extends DefaultUserRecord {
    private final DtsAvroDecoder decoder;
    private RecordSchema schema;

    LazyUserRecord(TopicPartition partition, long offset, DtsAvroDecoder decoder, OffsetCommitCallBack callback) {
        super(partition, offset, decoder.header(), (tp, header, position, metadata) ->
                callback.commit(tp, header.getSourceTimestamp(), position, metadata));
        this.decoder = decoder;
    }

    @Override
    public synchronized RecordSchema getSchema() {
        if (schema == null) {
            schema = AvroRecordParser.getRecordSchema(decoder.header(), decoder::readFields);
        }
        return schema;
    }

    @Override
    public synchronized RowImage getBeforeImage() {
        decoder.readBefore();
        return super.getBeforeImage();
    }

    @Override
    public synchronized RowImage getAfterImage() {
        decoder.readAll();
        return super.getAfterImage();
    }

    @Override
    public Record getAvroRecord() {
        return decoder.readAll();
    }
}
