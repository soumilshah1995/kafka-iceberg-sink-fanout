package com.example.kafka.transforms;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.ConnectRecord;
import org.apache.kafka.connect.transforms.Transformation;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.DataException;
import java.util.Map;
import java.util.HashMap;

public class PrependNamespace<R extends ConnectRecord<R>> implements Transformation<R> {

    private static final String FIELD_CONFIG = "field";
    private static final String PREFIX_CONFIG = "prefix";
    private String fieldName;
    private String prefix;

    @Override
    public void configure(Map<String, ?> configs) {
        fieldName = (String) configs.get(FIELD_CONFIG);
        prefix = (String) configs.get(PREFIX_CONFIG);
        if (fieldName == null || prefix == null) {
            throw new DataException("PrependNamespace SMT requires 'field' and 'prefix' configs");
        }
    }

    @Override
    public R apply(R record) {
        if (record.value() == null) {
            return record;
        }

        Object value = record.value();
        if (value instanceof Map) {
            return handleMap(record, (Map<String, Object>) value);
        }

        throw new DataException("Expected Map value but got " + value.getClass());
    }

    private R handleMap(R record, Map<String, Object> value) {
        Object fieldValue = value.get(fieldName);
        if (fieldValue != null) {
            Map<String, Object> updatedMap = new HashMap<>(value);
            // Add new field table_name with the prefixed value
            updatedMap.put("table_name", prefix + fieldValue.toString());

            return record.newRecord(
                record.topic(),
                record.kafkaPartition(),
                record.keySchema(),
                record.key(),
                null, // Schema is null for Map
                updatedMap,
                record.timestamp()
            );
        }
        return record;
    }

    @Override
    public ConfigDef config() {
        return new ConfigDef()
            .define(FIELD_CONFIG, ConfigDef.Type.STRING, ConfigDef.NO_DEFAULT_VALUE,
                    ConfigDef.Importance.HIGH, "Field to use for table name")
            .define(PREFIX_CONFIG, ConfigDef.Type.STRING, ConfigDef.NO_DEFAULT_VALUE,
                    ConfigDef.Importance.HIGH, "Prefix to prepend to table name");
    }

    @Override
    public void close() {

    }
}
