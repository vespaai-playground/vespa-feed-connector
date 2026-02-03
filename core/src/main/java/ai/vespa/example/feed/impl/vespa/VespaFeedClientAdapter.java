package ai.vespa.example.feed.impl.vespa;

import ai.vespa.example.feed.core.api.FeedOperation;
import ai.vespa.example.feed.core.api.OperationSink;
import ai.vespa.example.feed.core.errors.ConfigurationException;
import ai.vespa.example.feed.core.errors.FeedException;
import ai.vespa.example.feed.core.errors.NonRetryableFeedException;
import ai.vespa.example.feed.core.errors.RetryableFeedException;
import ai.vespa.feed.client.DocumentId;
import ai.vespa.feed.client.FeedClient;
import ai.vespa.feed.client.FeedClientBuilder;
import ai.vespa.feed.client.OperationParameters;
import ai.vespa.feed.client.Result;

import java.net.URI;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;

public class VespaFeedClientAdapter implements OperationSink {
    private final FeedClient client;
    private final ResultClassifier resultClassifier;
    private final OperationParameters operationParameters;

    public VespaFeedClientAdapter(URI endpoint, VespaAuth auth) throws ConfigurationException {
        this(endpoint, auth, ResultClassifier.defaultClassifier(), OperationParameters.empty());
    }

    public VespaFeedClientAdapter(URI endpoint, VespaAuth auth, ResultClassifier resultClassifier) throws ConfigurationException {
        this(endpoint, auth, resultClassifier, OperationParameters.empty());
    }

    public VespaFeedClientAdapter(URI endpoint, VespaAuth auth, ResultClassifier resultClassifier,
                                  OperationParameters operationParameters) throws ConfigurationException {
        this(endpoint, auth, resultClassifier, operationParameters, null);
    }

    VespaFeedClientAdapter(URI endpoint, VespaAuth auth, ResultClassifier resultClassifier,
                           OperationParameters operationParameters, FeedClientBuilderFacade builderFacade)
            throws ConfigurationException {
        VespaAuth resolvedAuth = auth == null ? VespaAuth.none() : auth;
        this.resultClassifier = resultClassifier == null ? ResultClassifier.defaultClassifier() : resultClassifier;
        this.operationParameters = operationParameters == null ? OperationParameters.empty() : operationParameters;
        FeedClientBuilderFacade builder = builderFacade == null
                ? new DefaultFeedClientBuilderFacade(FeedClientBuilder.create(endpoint))
                : builderFacade;

        if (resolvedAuth.hasMTLS()) {
            String cert = resolvedAuth.getCertificatePath();
            String key = resolvedAuth.getPrivateKeyPath();
            if (isBlank(cert) || isBlank(key)) {
                throw new ConfigurationException("mTLS requires non-empty certificate and private key paths");
            }
            builder.setCertificate(Paths.get(cert), Paths.get(key));
        }
        if (resolvedAuth.hasToken()) {
            if (resolvedAuth.getTokenSupplier() != null) {
                builder.addRequestHeader("Authorization", () -> {
                    String token = resolvedAuth.getToken();
                    if (isBlank(token)) {
                        throw new IllegalArgumentException("Bearer token must be non-empty");
                    }
                    return "Bearer " + token;
                });
            } else {
                String token = resolvedAuth.getToken();
                if (isBlank(token)) {
                    throw new ConfigurationException("Bearer token must be non-empty");
                }
                builder.addRequestHeader("Authorization", "Bearer " + token);
            }
        }
        this.client = builder.build();
    }

    VespaFeedClientAdapter(FeedClient client, ResultClassifier resultClassifier,
                           OperationParameters operationParameters) {
        this.client = Objects.requireNonNull(client, "client");
        this.resultClassifier = resultClassifier == null ? ResultClassifier.defaultClassifier() : resultClassifier;
        this.operationParameters = operationParameters == null ? OperationParameters.empty() : operationParameters;
    }

    @Override
    public CompletableFuture<Void> submit(FeedOperation op) throws FeedException {
        try {
            DocumentId id = DocumentId.of(op.documentId());
            CompletableFuture<Result> f = switch (op.type()) {
                case PUT -> client.put(id, op.payloadJson(), operationParameters);
                case UPDATE -> client.update(id, op.payloadJson(), operationParameters);
                case REMOVE -> client.remove(id, operationParameters);
            };

            CompletableFuture<Result> classified = f.handle((result, throwable) -> {
                if (throwable != null) {
                    throw new CompletionException(classifyException(throwable, "Async submit failed"));
                }
                return result;
            });

            return classified.thenCompose(this::toVoid);

        } catch (IllegalArgumentException e) {
            throw new NonRetryableFeedException("Bad document id or operation: " + e.getMessage(), e);
        } catch (Exception e) {
            throw classifyException(e, "Submit failed");
        }
    }

    @Override
    public String stats() {
        return client.stats().toString();
    }

    @Override
    public void close() {
        client.close();
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }

    private CompletableFuture<Void> toVoid(Result result) {
        FeedException exception = resultClassifier.toException(result);
        if (exception == null) {
            return CompletableFuture.completedFuture(null);
        }
        return CompletableFuture.failedFuture(exception);
    }

    private FeedException classifyException(Throwable throwable, String context) {
        Throwable root = unwrapCompletionException(throwable);
        if (root instanceof FeedException feedException) {
            return feedException;
        }
        if (hasCause(root, IllegalArgumentException.class) || hasCause(root, IllegalStateException.class)) {
            return new NonRetryableFeedException(context + ": " + root.getMessage(), root);
        }
        if (hasCause(root, java.util.concurrent.TimeoutException.class)
                || hasCause(root, java.net.ConnectException.class)
                || hasCause(root, java.net.SocketTimeoutException.class)
                || hasCause(root, java.io.IOException.class)
                || hasCause(root, RejectedExecutionException.class)) {
            return new RetryableFeedException(context + ": " + root.getMessage(), root);
        }
        // Default to retryable for unknown transport/runtime errors.
        return new RetryableFeedException(context + ": " + root.getMessage(), root);
    }

    private static Throwable unwrapCompletionException(Throwable throwable) {
        if (throwable instanceof CompletionException && throwable.getCause() != null) {
            return throwable.getCause();
        }
        if (throwable instanceof ExecutionException && throwable.getCause() != null) {
            return throwable.getCause();
        }
        return throwable;
    }

    private static boolean hasCause(Throwable throwable, Class<? extends Throwable> type) {
        Throwable current = throwable;
        while (current != null) {
            if (type.isInstance(current)) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private static final class DefaultFeedClientBuilderFacade implements FeedClientBuilderFacade {
        private final FeedClientBuilder builder;

        private DefaultFeedClientBuilderFacade(FeedClientBuilder builder) {
            this.builder = builder;
        }

        @Override
        public void setCertificate(Path certificate, Path key) {
            builder.setCertificate(certificate, key);
        }

        @Override
        public void addRequestHeader(String name, String value) {
            builder.addRequestHeader(name, value);
        }

        @Override
        public void addRequestHeader(String name, java.util.function.Supplier<String> valueSupplier) {
            builder.addRequestHeader(name, valueSupplier);
        }

        @Override
        public FeedClient build() {
            return builder.build();
        }
    }
}
