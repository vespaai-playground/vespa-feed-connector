package ai.vespa.example.feed.impl.spark;

import ai.vespa.example.feed.core.api.FeedOperation;
import ai.vespa.example.feed.core.api.FeedOperationMapper;
import ai.vespa.example.feed.core.errors.MappingException;
import org.apache.spark.sql.Row;

import java.io.Serializable;

public class RowVespaIdFeedOperationMapper implements FeedOperationMapper<Row>, Serializable {
    private final String namespace;
    private final String documentType;
    private final String idColumn;
    private final String jsonColumn;
    private final String typeColumn;
    private final FeedOperation.Type defaultType;

    public RowVespaIdFeedOperationMapper(String namespace,
                                         String documentType,
                                         String idColumn,
                                         String jsonColumn) {
        this(namespace, documentType, idColumn, jsonColumn, null, FeedOperation.Type.PUT);
    }

    public RowVespaIdFeedOperationMapper(String namespace,
                                         String documentType,
                                         String idColumn,
                                         String jsonColumn,
                                         String typeColumn,
                                         FeedOperation.Type defaultType) {
        this.namespace = namespace;
        this.documentType = documentType;
        this.idColumn = idColumn;
        this.jsonColumn = jsonColumn;
        this.typeColumn = typeColumn;
        this.defaultType = defaultType;
    }

    @Override
    public FeedOperation map(Row row) throws MappingException {
        try {
            if (isBlank(namespace)) {
                throw new MappingException("Missing namespace");
            }
            if (isBlank(documentType)) {
                throw new MappingException("Missing document type");
            }

            FeedOperation.Type type = resolveType(row);
            String rawId = row.getAs(idColumn);
            if (rawId == null || rawId.isBlank()) {
                throw new MappingException("Missing document id in column '" + idColumn + "'");
            }

            String id = "id:" + namespace + ":" + documentType + "::" + rawId;
            if (type == FeedOperation.Type.REMOVE) {
                return new FeedOperation(type, id, null);
            }

            String json = row.getAs(jsonColumn);
            if (json == null || json.isBlank()) {
                throw new MappingException("Missing payload JSON in column '" + jsonColumn + "'");
            }
            return new FeedOperation(type, id, json);
        } catch (MappingException e) {
            throw e;
        } catch (Exception e) {
            throw new MappingException("Failed to map Row: " + e.getMessage(), e);
        }
    }

    private FeedOperation.Type resolveType(Row row) throws MappingException {
        if (typeColumn == null) {
            if (defaultType == null) {
                throw new MappingException("Missing operation type; no type column or default type configured");
            }
            return defaultType;
        }

        String raw = row.getAs(typeColumn);
        if (raw == null || raw.isBlank()) {
            if (defaultType != null) return defaultType;
            throw new MappingException("Missing operation type in column '" + typeColumn + "'");
        }

        return switch (raw.trim().toUpperCase()) {
            case "PUT" -> FeedOperation.Type.PUT;
            case "UPDATE" -> FeedOperation.Type.UPDATE;
            case "REMOVE", "DELETE" -> FeedOperation.Type.REMOVE;
            default -> throw new MappingException("Unknown operation type '" + raw + "'");
        };
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
