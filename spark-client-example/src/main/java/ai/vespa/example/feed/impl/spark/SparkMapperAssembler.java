package ai.vespa.example.feed.impl.spark;

import ai.vespa.example.feed.core.api.FeedOperation;
import ai.vespa.example.feed.core.api.FeedOperationMapper;
import ai.vespa.example.feed.core.errors.ConfigurationException;
import org.apache.spark.sql.Row;

import java.util.Properties;

public final class SparkMapperAssembler {
    private SparkMapperAssembler() {}

    public static FeedOperationMapper<Row> buildRowMapper(Properties properties)
            throws ConfigurationException {
        if (properties == null) throw new ConfigurationException("properties must not be null");

        String idPrefix = properties.getProperty(SparkFeedConnectorConfigKeys.MAPPER_ID_PREFIX);
        String namespace = properties.getProperty(SparkFeedConnectorConfigKeys.MAPPER_NAMESPACE);
        String documentType = properties.getProperty(SparkFeedConnectorConfigKeys.MAPPER_DOCUMENT_TYPE);
        String idColumn = required(properties, SparkFeedConnectorConfigKeys.MAPPER_ID_COLUMN);
        String jsonColumn = required(properties, SparkFeedConnectorConfigKeys.MAPPER_JSON_COLUMN);
        String typeColumn = properties.getProperty(SparkFeedConnectorConfigKeys.MAPPER_TYPE_COLUMN);
        FeedOperation.Type defaultType = typeProperty(properties, SparkFeedConnectorConfigKeys.MAPPER_DEFAULT_TYPE);

        if ((typeColumn == null || typeColumn.isBlank()) && defaultType == null) {
            defaultType = FeedOperation.Type.PUT;
        }

        if (typeColumn != null && typeColumn.isBlank()) {
            typeColumn = null;
        }

        if (!isBlank(namespace) || !isBlank(documentType)) {
            if (isBlank(namespace) || isBlank(documentType)) {
                throw new ConfigurationException("Both namespace and documentType must be set");
            }
            return new RowVespaIdFeedOperationMapper(
                    namespace,
                    documentType,
                    idColumn,
                    jsonColumn,
                    typeColumn,
                    defaultType
            );
        }

        if (!isBlank(idPrefix)) {
            return new RowIdPrefixFeedOperationMapper(idPrefix, idColumn, jsonColumn, typeColumn, defaultType);
        }

        return new RowFeedOperationMapper(idColumn, jsonColumn, typeColumn, defaultType);
    }

    private static String required(Properties properties, String key) throws ConfigurationException {
        String value = properties.getProperty(key);
        if (value == null || value.isBlank()) {
            throw new ConfigurationException("Missing required property: " + key);
        }
        return value;
    }

    private static FeedOperation.Type typeProperty(Properties properties, String key)
            throws ConfigurationException {
        String raw = properties.getProperty(key);
        if (raw == null || raw.isBlank()) return null;
        switch (raw.trim().toUpperCase()) {
            case "PUT":
                return FeedOperation.Type.PUT;
            case "UPDATE":
                return FeedOperation.Type.UPDATE;
            case "REMOVE":
            case "DELETE":
                return FeedOperation.Type.REMOVE;
            default:
                throw new ConfigurationException("Unknown operation type for " + key + ": " + raw);
        }
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
