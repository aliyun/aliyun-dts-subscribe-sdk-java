# DTS 订阅客户端 1.5.1-filter

本版本沿用 1.5.0-filter 的 `ConsumerContext.setDataFilter`、`RecordListener.consume(DefaultUserRecord)` 和 `record.commit(String)`。JDK 8 下使用 `mvn clean package` 构建，生成的普通 JAR、源码包及带依赖的 JAR 位于 `target/`。本地构建的版本需先安装到 Maven 本地仓库或团队仓库，才能用下方坐标引用。

```xml
<dependency>
    <groupId>com.aliyun.dts</groupId>
    <artifactId>dts-new-subscribe-sdk</artifactId>
    <version>1.5.1-filter</version>
</dependency>
```

底层依赖已从 `com.taobao.togo:clients:1.0.0.40-SNAPSHOT` 切换到 `com.alibaba.dts.client:togo-clients:1.0.0.45`。Togo 自带 Kafka 类。升级时移除旧 SDK 和旧 Togo，检查依赖树中是否还有独立的 `kafka-clients`。带依赖的 JAR 适合独立试跑，避免与普通 JAR 同时加载。

## 过滤和解码

在启动消费前配置库表规则。SDK 通过 Togo 的 `setFetchRule` 将规则下发给支持过滤的服务端。租户和列参数保留原接口，实际下发的是库名、表名的包含与排除规则。列参数使用 `"*"`，不做列裁剪。

```java
DataFilterImpl filter = DataFilterImpl.create()
        .addFilterTuple("*", "shop", "orders_*", "*");
filter.setBlackList("shop.orders_history");
consumerContext.setDataFilter(filter);
```

`DefaultDTSConsumer` 自动按需解码。普通记录的操作类型、时间戳及库表名只需消息头。查询列或索引会读取字段表，读取前镜像无需解析后镜像。Avro 按顺序编码，读取后镜像需要先经过前镜像。`getAvroRecord()` 会补全并缓存整个原生对象。DMS 库表映射路径仍先读取完整记录，使用相同的快速解码器。

只需筛选库表时，先判断 `record.getOperationType()` 和 `record.getSchema().getTableName()`，避免提前打印整个对象或获取行镜像。未读取部分的格式错误会在首次访问时抛出。按消费顺序确认处理完成或明确跳过后才调用 `record.commit("")`，解码或业务处理失败时不要提交该条记录。

`StringValue.toString()` 直接按 UTF-8 解码 MySQL 的 `utf8mb4`、`utf8mb3`，识别时忽略大小写。`getCharset()` 保留消息中的原始名称。`BytesUtil` 的字节转换和 `FieldValue` 的字符串转换也支持这两个别名。其他字符集仍按原顺序解析。

## 本地验证

`mvn test` 覆盖过滤规则、Avro 数据兼容性、按需读取、字符集转换和位点回调。构建后可在两个独立 JVM 中运行同一份 [SubscriptionDecodeBenchmark](src/test/java/com/aliyun/dts/subscribe/clients/recordgenerator/SubscriptionDecodeBenchmark.java)，对比只取头部、读取完整 Avro 和读取前后镜像三种场景。基准使用 128 条 32 列的模拟 MySQL UPDATE，每项预热 5 轮后取 7 轮中位耗时，默认每轮 1 万条。检查两版输入 CRC32 和各项 checksum 一致。它只测内存中的记录生成和访问，不覆盖网络、Togo 拉取及下游写入。

字符串列默认标记为 `utf8mb4`。读取前后镜像时各调用一次字符串列的 `toString()`。如需对照 JDK 原生名称，在两条 `java` 命令的 `-cp` 前加 `-Ddts.benchmark.charset=UTF-8`。

```sh
main=com.aliyun.dts.subscribe.clients.recordgenerator.SubscriptionDecodeBenchmark
fat=target/dts-new-subscribe-sdk-1.5.1-filter-jar-with-dependencies.jar
old="$HOME/.m2/repository/com/aliyun/dts/dts-new-subscribe-sdk/1.5.0-filter/dts-new-subscribe-sdk-1.5.0-filter.jar"
old_togo="$HOME/.m2/repository/com/taobao/togo/clients/1.0.0.40-SNAPSHOT/clients-1.0.0.40-SNAPSHOT.jar"
# 旧版对照需预先具备两个旧 JAR，避免缺少文件时回退到新版。
test -f "$old" && test -f "$old_togo" && java -Xms512m -Xmx512m -XX:+UseParallelGC -cp "target/test-classes:$old:$old_togo:$fat" "$main"
java -Xms512m -Xmx512m -XX:+UseParallelGC -cp "target/test-classes:$fat" "$main"
```

公开发布的版本可在 [Maven Central](https://central.sonatype.com/artifact/com.aliyun.dts/dts-new-subscribe-sdk) 查看。

## 配置说明

    基本用法如下，示例代码位于 src/test 目录。

        ConsumerContext consumerContext = new ConsumerContext(brokerUrl, topic, sid, userName, password, initCheckpoint, subscribeMode);
        
        //if this parameter is set, force to use the initCheckpoint to initial
        consumerContext.setForceUseCheckpoint(isForceUseInitCheckpoint);

        //add user store
        consumerContext.setUserRegisteredStore(new UserMetaStore());

        DTSConsumer dtsConsumer = new DefaultDTSConsumer(consumerContext);

        dtsConsumer.addRecordListeners(buildRecordListener());
        
        dtsConsumer.start();
        
    其中的brokerUrl, topic, sid, userName, password在使用的时候进行替换，对应的信息都是在DTS订阅控制台进行配置。
    initCheckpoint是第一次启动DTS新版订阅client使用的起始位点，该位点只对assign和第一次启动的subscribe模式的client有效。
    
    subscribeMode代表了DTS新版订阅client的两种使用方式：
        1、ConsumerContext.ConsumerSubscribeMode.ASSIGN：
        
            对应Kafka client的assign模式，因为DTS为了保证消息的全局有序，每个topic只有一个partition，这种模式直接分配固定的partition 0，建议只启动一个client。
        
        2、ConsumerContext.ConsumerSubscribeMode.SUBSCRIBE:
            对应Kafka client的subscribe模式，因为DTS为了保证消息的全局有序，每个topic只有一个partition，所以对于配置了同一个sid的不同SDK客户端只会有一个客户端能够分配到partition 0并         接收到消息。启动多个SDK client可以起到容灾的效果，也就是一个SDK client失败了，另外一个SDK client可以自动的分配到partition 0并继续消费。

消息位点的管理：
    
    SDK的client需要知道在第一次启动、内部重试、重启SDK client等不同的场景下如何管理消费位点来确保数据不丢失，并且尽量的不重复。
    
    a.位点的保存： 订阅SDK默认5s会保存一次位点到本地本地localCheckpointStore文件，并提交一次位点到DTS server端，如果用户在模式配置了 
    consumerContext.setUserRegisteredStore(new UserMetaStore())使用自己外部的持久化共享存储介质（比如数据库）来保存位点的话，也会5s保存一次该位点到用户配置的存储方式。
    
    b.位点的使用,找到即返回，具体分为如下场景讨论：
    
    1、第一次启动SDK client：
        这种场景无论ASSIGN还是SUBSCRIBE模式都会使用传入的checkpoint去DTS server端查找对应的位点，并开始消费
   
    2、SDK内部对于比如DTS server端的DStore发生容灾切换或者其他可重试的一些错误去重新连接DTS server端：
        1）ASSIGN：
            对于该模式，不管有没有配置consumerContext.setForceUseCheckpoint(true | false)
            client使用的位点查找顺序如下：用户配置的外部存储的位点--->本地localCheckpointStore文件--->使用传入的intinal timestamp
            
        2）SUBSCRIBE：
            对于该模式，client使用的位点查找顺序如下：
            用户配置的外部存储的位点--->DTS server(DStore)保存的位点--->使用传入的intinal timestamp--->使用DTS server(新建DStore)的起始位点
    
    3、SDK client进程重启：
        1）ASSIGN：
           如果配置了consumerContext.setForceUseCheckpoint(true)的话，每次重启都会强制使用传入的initCheckpoint作为位点
           
           如果consumerContext.setForceUseCheckpoint(false)或者没设置的话使用的位点查找顺序如下：
           本地localCheckpointStore文件--->DTS server(DStore)保存的位点--->用户配置的外部存储的位点
        2）SUBSCRIBE：
           该模式consumerContext.setForceUseCheckpoint无效，位点的查找顺序为：
           用户配置的外部存储的位点--->DTS server(DStore)保存的位点--->使用传入的intinal timestamp--->使用DTS server(新建DStore)的起始位点
        
统计信息：
     
    SDK内部对从 DTS server(DStore)接收到的数据总数、接收rps、用户消费的数据量、消费rps，SDK内部缓存的数据量都有一个统计，例如：
          {"outCounts":6073728.0,"outBytes":2473651076,"outRps":18125.37,"outBps":7379638.54,"count":11.0,"inBytes":2.4751382E+9,"DStoreRecordQueue":0.0,"inCounts":6082097.0,"inRps":18112.68,"inBps":7371325.86,"__dt":1611808055414,"DefaultUserRecordQueue":0.0}
    
    说明如下：
    DStoreRecordQueue：从 DTS server(DStore)接收到的数的缓存队列目前的大小
    DefaultUserRecordQueue：序列化之后的数据的缓存队列目前的大小
    inCounts：从 DTS server(DStore)接收到的数据总数
    inRps：从 DTS server(DStore)接收到的数据Rps      
    inBps：从 DTS server(DStore)接收到的数据Bps   
    outCounts：client消费的数据总数
    outRps：client消费的Rps
    outBps：client消费的Bps
    
问题排查：
       
     1、连接不上---DProxy地址填写错误
        比如brokerUrl填写错误，写成了"dts-cn-hangzhou.aliyuncs.com:18009"
        
        client报错信息如下:
        ERROR CheckResult{isOk=false, errMsg='telnet dts-cn-hangzhou.aliyuncs.com:18009 failed, please check the network and if the brokerUrl is correct'} (com.aliyun.dts.subscribe.clients.DefaultDTSConsumer)
        
     2、连接不上---和真实的broker地址不通
     
       client报错信息如下:
       telnet real node xxx failed, please check the network
 
     3、连接不上---用户名密码填写错误
        
        client报错信息如下:
        ERROR CheckResult{isOk=false, errMsg='build kafka consumer failed, error: org.apache.kafka.common.errors.TimeoutException: Timeout expired while fetching topic metadata, probably the user name or password is wrong'} (com.aliyun.dts.subscribe.clients.DefaultDTSConsumer)
        
      4、连接不上---用户的位点不在范围
        比如配置了强制使用传入的位点：
        consumerContext.setUseCheckpoint(true);
        并且：
        把checkpoint = "1609725891"(2020-12-01 10:04:51，比dstore范围早)
        或者比如把checkpoint = "1610249501"2021-01-10 11:31:41，比dstore范围晚)
        
        client报错信息如下:
        com.aliyun.dts.subscribe.clients.exception.TimestampSeekException: RecordGenerator:seek timestamp for topic [cn_hangzhou_rm_bp11tv2923n87081s_rdsdt_dtsacct-0] with timestamp [1610249501] failed
        
        
        5、判断是从DTS server(DStore)拉取数据慢了，还是client消费数据慢了：
        
        查看输出的统计信息，主要关注DStoreRecordQueue和DefaultUserRecordQueue队列的大小，
        如果队列的大小一直是0，那么说明DTS server(DStore)拉取数据慢了，如果队列的大小一直是默认大小512说明是消费慢了
        
