package com.aliyun.dts.subscribe.clients.recordfetcher;

import com.aliyun.dts.subscribe.clients.ConsumerContext;
import com.aliyun.dts.subscribe.clients.common.Checkpoint;
import com.aliyun.dts.subscribe.clients.filter.DataFilterImpl;
import org.apache.kafka.common.TopicPartition;
import org.junit.Test;

import java.util.Collections;

import static org.junit.Assert.*;

public class FilteredConsumerTest {
    @Test(timeout = 10000)
    public void createsTheTogoClientAndSeeksWithTheConfiguredRuleAfterRecreation() {
        ConsumerContext context = new ConsumerContext("127.0.0.1:1", "orders", "test", "user", "test",
                "1234", ConsumerContext.ConsumerSubscribeMode.ASSIGN);
        context.setDataFilter(DataFilterImpl.create().addFilterTuple("*", "shop", "orders_*", "*"));
        TopicPartition partition = new TopicPartition("orders", 0);
        try {
            for (long offset : new long[] {42L, 84L}) {
                // Assign and seek directly to an offset so the test never needs broker metadata.
                try (ConsumerWrap.DefaultConsumerWrap wrapper =
                             new ConsumerWrap.DefaultConsumerWrap(context.getKafkaProperties(), context)) {
                    assertEquals(1, wrapper.fetchRule.createFetchEntry().size());
                    wrapper.getRawConsumer().assign(Collections.singleton(partition));
                    wrapper.setFetchOffsetByOffset(partition, new Checkpoint(partition, 1234, offset, ""));
                    assertEquals(offset, wrapper.getRawConsumer().position(partition));
                }
            }
        } finally {
            context.exit();
        }
    }
}
