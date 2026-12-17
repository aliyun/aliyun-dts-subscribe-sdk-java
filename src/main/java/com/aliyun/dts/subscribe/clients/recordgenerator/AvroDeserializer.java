package com.aliyun.dts.subscribe.clients.recordgenerator;

import com.aliyun.dts.subscribe.clients.formats.avro.Record;

public class AvroDeserializer {
    public Record deserialize(byte[] data) {
        return new DtsAvroDecoder(data).readAll();
    }
}
