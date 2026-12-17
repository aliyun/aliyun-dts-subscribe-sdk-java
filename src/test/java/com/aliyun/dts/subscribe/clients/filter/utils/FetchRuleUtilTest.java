package com.aliyun.dts.subscribe.clients.filter.utils;

import com.aliyun.dts.subscribe.clients.filter.DataFilterImpl;
import org.apache.kafka.common.requests.SetFetchTagsRequest.FieldKeyValueEntry;
import org.apache.kafka.common.requests.SetFetchTagsRequest.TagEntry;
import org.junit.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;

public class FetchRuleUtilTest {

    @Test
    public void pushesDownOnlyDatabaseAndTablePatternsForIncludesAndExcludes() {
        DataFilterImpl filter = DataFilterImpl.create()
                .addFilterTuple("tenant", "sales_*", "order_*", "id", "amount");
        filter.setBlackList("sales_test.order_tmp*");

        List<TagEntry> entries = FetchRuleUtil.generateFetchRule(filter).createFetchEntry();

        assertEquals(2, entries.size());
        assertTag(entries, true, "sales_*", "order_*");
        assertTag(entries, false, "sales_test", "order_tmp*");
    }

    @Test
    public void preservesAllBlacklistEntriesWithoutAnIncludeRule() {
        DataFilterImpl filter = DataFilterImpl.create();
        filter.setBlackList("sales.history|sales;backup_*|archive,*");

        List<TagEntry> entries = FetchRuleUtil.generateFetchRule(filter).createFetchEntry();

        assertEquals(3, entries.size());
        assertTag(entries, false, "sales", "history");
        assertTag(entries, false, "sales", "backup_*");
        assertTag(entries, false, "archive", "*");
    }

    private static void assertTag(List<TagEntry> entries, boolean include, String database, String table) {
        for (TagEntry entry : entries) {
            if (entry.include != include) {
                continue;
            }
            assertEquals(2, entry.fieldKeyValues.size());
            Map<String, String> fields = new HashMap<>();
            for (FieldKeyValueEntry field : entry.fieldKeyValues) {
                assertEquals("default", field.schemaName);
                fields.put(field.fieldName, field.fieldValue);
            }
            if (database.equals(fields.get("dbName")) && table.equals(fields.get("tbName"))) {
                return;
            }
        }
        fail("Missing " + (include ? "include " : "exclude ") + database + "." + table + " in " + entries);
    }
}
