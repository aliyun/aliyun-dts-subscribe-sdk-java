package com.aliyun.dts.subscribe.clients.record;

import com.aliyun.dts.subscribe.clients.common.NullableOptional;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.stream.Collectors;

public class DefaultRecordSchema implements RecordSchema {
    private static final Logger LOGGER = LoggerFactory.getLogger(DefaultRecordSchema.class);

    protected final List<RecordField> recordFields;
    protected final Map<String, RecordField> nameIndex;
    private final String schemaId;
    private final String databaseName;
    private final String tableName;
    private String fullQualifiedName;
    private String charset;

    protected RecordIndexInfo primaryIndexInfo;
    protected List<RecordIndexInfo> uniqueIndexInfo;
    private List<ForeignKeyIndexInfo> foreignIndexInfo;
    protected List<RecordIndexInfo> normalIndexInfo;

    private DatabaseInfo databaseInfo;

    private long totalRows;

    private String condition;

    private List<RecordField> partitionFields;
    private volatile Runnable fieldLoader;

    public DefaultRecordSchema(String schemaId, String databaseName, String tableName, List<RecordField> recordFields) {
        if (null == recordFields) {
            recordFields = Collections.emptyList();
        }

        this.schemaId = schemaId;
        this.databaseName = databaseName;
        this.tableName = tableName;

        this.recordFields = new ArrayList<>(recordFields.size());
        this.nameIndex = new TreeMap<>();
        addFields(recordFields);

        this.primaryIndexInfo = null;
        this.uniqueIndexInfo = new ArrayList<>(2);
        this.foreignIndexInfo = new ArrayList<>(1);
        this.normalIndexInfo = new ArrayList<>(2);
    }

    void addFields(List<RecordField> fields) {
        recordFields.addAll(fields);
        fields.forEach(field -> nameIndex.put(field.getFieldName(), field));
    }

    void deferFields(Runnable loader) {
        fieldLoader = loader;
    }

    private void ensureFields() {
        if (fieldLoader == null) {
            return;
        }
        synchronized (this) {
            if (fieldLoader != null) {
                try {
                    fieldLoader.run();
                    fieldLoader = null;
                } catch (RuntimeException e) {
                    // Do not append a partial set of fields a second time on retry.
                    fieldLoader = () -> { throw e; };
                    throw e;
                }
            }
        }
    }

    @Override
    public DatabaseInfo getDatabaseInfo() {
        return databaseInfo;
    }

    public void setDatabaseInfo(DatabaseInfo databaseInfo) {
        this.databaseInfo = databaseInfo;
    }

    @Override
    public List<RecordField> getFields() {
        ensureFields();
        return recordFields;
    }

    @Override
    public int getFieldCount() {
        ensureFields();
        return recordFields.size();
    }

    @Override
    public RecordField getField(int index) {
        ensureFields();
        return recordFields.get(index);
    }

    @Override
    public NullableOptional<RecordField> getField(String fieldName) {
        ensureFields();
        RecordField recordField = nameIndex.getOrDefault(fieldName, null);

        if (null != recordField) {
            return NullableOptional.of(recordField);
        }

        return NullableOptional.empty();
    }

    protected List<RecordIndexInfo> removeFiledFromIndexInfoList(List<RecordIndexInfo> indexInfoList, RecordField field) {
        List<RecordIndexInfo> rs = new ArrayList<>();

        for (RecordIndexInfo indexInfo : indexInfoList) {
            if (null == indexInfo) {
                continue;
            }

            indexInfo.removeField(field);

            if (indexInfo.getIndexFields().isEmpty()) {
                continue;
            }

            rs.add(indexInfo);
        }

        return rs;
    }

    @Override
    public void ignoreField(RecordField field) {
        ensureFields();
        String fieldName = field.getFieldName();
        LOGGER.info("The field {} is ignored.", fieldName);
        if (null != nameIndex.remove(fieldName)) {
            recordFields.remove(field);
        }

        // check primary key
        if (field.isPrimary()) {
            List<RecordIndexInfo> newIndexInfo = removeFiledFromIndexInfoList(Arrays.asList(primaryIndexInfo), field);
            if (null != newIndexInfo && !newIndexInfo.isEmpty()) {
                primaryIndexInfo = newIndexInfo.get(0);
            } else {
                primaryIndexInfo = null;
            }
        }

        // check unique key
        if (field.isUnique()) {
            uniqueIndexInfo = removeFiledFromIndexInfoList(uniqueIndexInfo, field);
        }

        // check normal index
        if (field.isIndexed()) {
            normalIndexInfo = removeFiledFromIndexInfoList(normalIndexInfo, field);
        }
    }

    @Override
    public List<Integer> getRawDataTypes() {
        ensureFields();
        return recordFields.stream()
                .map(RecordField::getRawDataTypeNum)
                .collect(Collectors.toList());
    }

    @Override
    public List<String> getFieldNames() {
        ensureFields();
        return recordFields.stream()
                .map(RecordField::getFieldName)
                .collect(Collectors.toList());
    }

    @Override
    public NullableOptional<Integer> getRawDataType(String fieldName) {
        return getField(fieldName)
                .map(RecordField::getRawDataTypeNum);
    }

    @Override
    public NullableOptional<String> getDatabaseName() {
        if (StringUtils.isEmpty(databaseName)) {
            return NullableOptional.empty();
        }

        return NullableOptional.of(databaseName);
    }

    @Override
    public NullableOptional<String> getTableName() {
        if (StringUtils.isEmpty(tableName)) {
            return NullableOptional.empty();
        }

        return NullableOptional.of(tableName);
    }

    public void setFullQualifiedName(String fullQualifiedName) {
        this.fullQualifiedName = fullQualifiedName;
    }

    @Override
    public NullableOptional<String> getFullQualifiedName() {
        if (StringUtils.isEmpty(fullQualifiedName)) {
            if (!StringUtils.isEmpty(databaseName) && !StringUtils.isEmpty(tableName)) {
                return NullableOptional.of(databaseName + "." + tableName);
            }

            return NullableOptional.empty();
        }

        return NullableOptional.of(fullQualifiedName);
    }

    public String getSchemaIdentifier() {
        return schemaId;
    }

    public void setPrimaryIndexInfo(RecordIndexInfo indexInfo) {
        this.primaryIndexInfo = indexInfo;
    }

    public void addUniqueIndexInfo(RecordIndexInfo indexInfo) {
        this.uniqueIndexInfo.add(indexInfo);
    }

    public void addNormalIndexInfo(RecordIndexInfo indexInfo) {
        this.normalIndexInfo.add(indexInfo);
    }

    public void addForeignIndexInfo(ForeignKeyIndexInfo indexInfo) {
        this.foreignIndexInfo.add(indexInfo);
    }

    @Override
    public RecordIndexInfo getPrimaryIndexInfo() {
        ensureFields();
        return primaryIndexInfo;
    }

    @Override
    public List<RecordIndexInfo> getUniqueIndexInfo() {
        ensureFields();
        return uniqueIndexInfo;
    }

    @Override
    public List<RecordIndexInfo> getNormalIndexInfo() {
        return normalIndexInfo;
    }

    @Override
    public List<ForeignKeyIndexInfo> getForeignIndexInfo() {
        return foreignIndexInfo;
    }

    @Override
    public NullableOptional<String> getSchemaName() {
        return getDatabaseName();
    }

    @Override
    public long getTotalRows() {
        return totalRows;
    }

    public void setTotalRows(long totalRows) {
        this.totalRows = totalRows;
    }

    @Override
    public String getFilterCondition() {
        return this.condition;
    }

    @Override
    public void initFilterCondition(String condition) {
        this.condition = condition;
    }

    public List<RecordField> getPartitionFields() {
        return partitionFields;
    }

    public void setPartitionFields(List<RecordField> partitionFields) {
        this.partitionFields = partitionFields;
    }

    @Override
    public String getCharset() {
        return this.charset;
    }

    public void setCharset(String charset) {
        this.charset = charset;
    }

    @Override
    public String toString() {
        ensureFields();
        return "{"
                + ", \nrecordFields= " + recordFields + ""
                + ", \ndatabaseName='" + databaseName + '\''
                + ", \ntableName='" + tableName + '\''
                + ", \nprimaryIndexInfo [" + primaryIndexInfo + "]"
                + ", \nuniqueIndexInfo [" + uniqueIndexInfo + "]"
                + ", \npartitionFields = " + partitionFields
                + '}';
    }
}
