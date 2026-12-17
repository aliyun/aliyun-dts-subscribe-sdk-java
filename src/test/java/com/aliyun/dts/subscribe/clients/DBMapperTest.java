package com.aliyun.dts.subscribe.clients;

import com.aliyun.dms.subscribe.clients.DBMapper;
import com.aliyun.dts.subscribe.clients.formats.avro.Operation;
import com.aliyun.dts.subscribe.clients.formats.avro.Record;
import org.junit.Assert;
import org.junit.Test;


public class DBMapperTest {

    @Test
    public void dbMapperTest() {
        DBMapper dbMapper = new DBMapper();
        dbMapper.init("{\"dts_h02\":{\"all\":false,\"name\":\"dts_h\",\"Table\":{\"dtsh27_02\":{\"all\":true,\"name\":\"dtsh\"},\"dts28_01\":{\"all\":true,\"name\":\"dts\"},\"dts28_02\":{\"all\":true,\"name\":\"dts\"}}},\"dts_h01\":{\"all\":false,\"name\":\"dts_h\",\"Table\":{\"dtsh27_01\":{\"all\":true,\"name\":\"dtsh\"},\"dts29_02\":{\"all\":true,\"name\":\"dts\"},\"dts29_01\":{\"all\":true,\"name\":\"dts\"}}}}");
        Record record = new Record();
        record.setOperation(Operation.UPDATE);
        String physicTable = "dts_h02.dtsh27_02";
        String logicTable = "dts_h.dtsh";

        record.setObjectName(physicTable);
        record = dbMapper.transform(record);
        Assert.assertEquals(logicTable, record.getObjectName());

        // The filter SDK maps DML table names only. DDL keeps its physical object name.
        String physicDb = "dts_h01";
        record.setOperation(Operation.DDL);
        record.setObjectName(physicDb);
        record =  dbMapper.transform(record);
        Assert.assertEquals(physicDb, record.getObjectName());

    }
}
