package com.aliyun.dts.subscribe.clients.recordprocessor;

import com.aliyun.dts.subscribe.clients.common.JDKCharsetMapper;

import java.io.UnsupportedEncodingException;
import java.nio.charset.StandardCharsets;

public class FieldValue  {
    private String encoding;
    private byte[] bytes;
    public String getEncoding() {
        return encoding;
    }
    public byte[] getValue() {
        return bytes;
    }

    public void setEncoding(String encoding) {
        this.encoding = encoding;
    }
    public void setValue(byte[] bytes) {
        this.bytes = bytes;
    }
    @Override
    public String toString() {
        if (null == getValue()) {
            return "null [binary]";
        }
        if (encoding==null) {
            return super.toString();
        }
        if (JDKCharsetMapper.isMySqlUtf8Alias(encoding)) {
            return new String(getValue(), StandardCharsets.UTF_8);
        }
        try {
            return new String(getValue(), encoding);
        } catch (UnsupportedEncodingException e) {
            throw new RuntimeException("Unsupported encoding: " +  encoding);
        }
    }
}
