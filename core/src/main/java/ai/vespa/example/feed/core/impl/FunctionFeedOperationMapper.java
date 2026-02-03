package ai.vespa.example.feed.core.impl;

import ai.vespa.example.feed.core.api.FeedOperation;
import ai.vespa.example.feed.core.api.FeedOperationMapper;
import ai.vespa.example.feed.core.errors.MappingException;

import java.util.Objects;
import java.util.function.Function;

public class FunctionFeedOperationMapper<T> implements FeedOperationMapper<T> {
    private final Function<T, FeedOperation.Type> typeFn;
    private final Function<T, String> idFn;
    private final Function<T, String> jsonFn;

    public FunctionFeedOperationMapper(
            Function<T, FeedOperation.Type> typeFn,
            Function<T, String> idFn,
            Function<T, String> jsonFn
    ) {
        this.typeFn = Objects.requireNonNull(typeFn, "typeFn");
        this.idFn = Objects.requireNonNull(idFn, "idFn");
        this.jsonFn = Objects.requireNonNull(jsonFn, "jsonFn");
    }

    @Override
    public FeedOperation map(T message) throws MappingException {
        try {
            FeedOperation.Type type = typeFn.apply(message);
            String id = idFn.apply(message);
            String json = jsonFn.apply(message);
            if (type == null) throw new MappingException("Missing operation type");
            if (id == null || id.isBlank()) throw new MappingException("Missing document id");
            if (type == FeedOperation.Type.REMOVE) {
                return new FeedOperation(type, id, null);
            }
            if (json == null || json.isBlank()) throw new MappingException("Missing payload JSON");
            return new FeedOperation(type, id, json);
        } catch (MappingException e) {
            throw e;
        } catch (Exception e) {
            throw new MappingException("Failed to map message: " + e.getMessage(), e);
        }
    }
}
