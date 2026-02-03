package ai.vespa.example.feed.impl.vespa;

import ai.vespa.example.feed.core.api.FeedOperation;
import ai.vespa.example.feed.core.errors.ConfigurationException;
import ai.vespa.example.feed.core.errors.NonRetryableFeedException;
import ai.vespa.example.feed.core.errors.RetryableFeedException;
import ai.vespa.feed.client.DocumentId;
import ai.vespa.feed.client.FeedClient;
import ai.vespa.feed.client.OperationStats;
import ai.vespa.feed.client.OperationParameters;
import ai.vespa.feed.client.Result;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.net.URI;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class VespaFeedClientAdapterTest {
    @Test
    void rejectsBlankToken() {
        assertThrows(ConfigurationException.class, () ->
                new VespaFeedClientAdapter(URI.create("http://localhost:8080"), VespaAuth.token(" "))
        );
    }

    @Test
    void rejectsBlankMtlsPaths() {
        assertThrows(ConfigurationException.class, () ->
                new VespaFeedClientAdapter(URI.create("http://localhost:8080"), VespaAuth.mTLS("", ""))
        );
    }

    @Test
    void tokenAuthAddsAuthorizationHeader() throws Exception {
        RecordingBuilder builder = new RecordingBuilder();
        VespaAuth auth = VespaAuth.token("token123");

        new VespaFeedClientAdapter(URI.create("http://localhost:8080"), auth,
                ResultClassifier.defaultClassifier(), OperationParameters.empty(), builder);

        assertEquals(1, builder.addRequestHeaderCalls);
        assertEquals("Authorization", builder.headerName);
        assertEquals("Bearer token123", builder.headerValue);
        assertEquals(0, builder.setCertificateCalls);
        assertEquals(1, builder.buildCalls);
    }

    @Test
    void tokenSupplierAddsAuthorizationHeaderSupplier() throws Exception {
        RecordingBuilder builder = new RecordingBuilder();
        VespaAuth auth = VespaAuth.token(() -> "dynamic-token");

        new VespaFeedClientAdapter(URI.create("http://localhost:8080"), auth,
                ResultClassifier.defaultClassifier(), OperationParameters.empty(), builder);

        assertEquals(1, builder.addRequestHeaderSupplierCalls);
        assertEquals("Authorization", builder.headerSupplierName);
        assertEquals("Bearer dynamic-token", builder.headerValueSupplier.get());
        assertEquals(0, builder.setCertificateCalls);
        assertEquals(1, builder.buildCalls);
    }

    @Test
    void mtlsAuthConfiguresCertificateAndKey() throws Exception {
        RecordingBuilder builder = new RecordingBuilder();
        VespaAuth auth = VespaAuth.mTLS("/tmp/cert.pem", "/tmp/key.pem");

        new VespaFeedClientAdapter(URI.create("http://localhost:8080"), auth,
                ResultClassifier.defaultClassifier(), OperationParameters.empty(), builder);

        assertEquals(1, builder.setCertificateCalls);
        assertEquals(Paths.get("/tmp/cert.pem"), builder.certPath);
        assertEquals(Paths.get("/tmp/key.pem"), builder.keyPath);
        assertEquals(0, builder.addRequestHeaderCalls);
        assertEquals(1, builder.buildCalls);
    }

    @Test
    void noAuthDoesNotConfigureHeadersOrCerts() throws Exception {
        RecordingBuilder builder = new RecordingBuilder();

        new VespaFeedClientAdapter(URI.create("http://localhost:8080"), VespaAuth.none(),
                ResultClassifier.defaultClassifier(), OperationParameters.empty(), builder);

        assertEquals(0, builder.setCertificateCalls);
        assertEquals(0, builder.addRequestHeaderCalls);
        assertEquals(1, builder.buildCalls);
    }

    @Test
    void submitUsesEmptyParametersWhenNullProvided() throws Exception {
        FeedClient client = Mockito.mock(FeedClient.class);
        Result result = Mockito.mock(Result.class);
        when(result.type()).thenReturn(Result.Type.success);
        when(client.put(any(DocumentId.class), eq("{\"a\":1}"), same(OperationParameters.empty())))
                .thenReturn(CompletableFuture.completedFuture(result));

        VespaFeedClientAdapter adapter = new VespaFeedClientAdapter(client, ResultClassifier.defaultClassifier(), null);
        FeedOperation op = new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::6", "{\"a\":1}");
        adapter.submit(op).join();

        verify(client).put(any(DocumentId.class), eq("{\"a\":1}"), same(OperationParameters.empty()));
    }

    @Test
    void submitPutUsesClientAndReturnsCompletedFuture() throws Exception {
        FeedClient client = Mockito.mock(FeedClient.class);
        Result result = Mockito.mock(Result.class);
        when(result.type()).thenReturn(Result.Type.success);
        OperationParameters params = OperationParameters.empty();
        when(client.put(any(DocumentId.class), eq("{\"a\":1}"), same(params)))
                .thenReturn(CompletableFuture.completedFuture(result));

        VespaFeedClientAdapter adapter = new VespaFeedClientAdapter(client, ResultClassifier.defaultClassifier(), params);
        FeedOperation op = new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::1", "{\"a\":1}");
        adapter.submit(op).join();

        ArgumentCaptor<DocumentId> idCaptor = ArgumentCaptor.forClass(DocumentId.class);
        verify(client).put(idCaptor.capture(), eq("{\"a\":1}"), same(params));
        assertTrue("id:ns:doc::1".equals(idCaptor.getValue().toString()));
    }

    @Test
    void submitUpdateUsesClientUpdate() throws Exception {
        FeedClient client = Mockito.mock(FeedClient.class);
        Result result = Mockito.mock(Result.class);
        when(result.type()).thenReturn(Result.Type.success);
        OperationParameters params = OperationParameters.empty();
        when(client.update(any(DocumentId.class), eq("{\"b\":2}"), same(params)))
                .thenReturn(CompletableFuture.completedFuture(result));

        VespaFeedClientAdapter adapter = new VespaFeedClientAdapter(client, ResultClassifier.defaultClassifier(), params);
        FeedOperation op = new FeedOperation(FeedOperation.Type.UPDATE, "id:ns:doc::2", "{\"b\":2}");
        adapter.submit(op).join();

        verify(client).update(any(DocumentId.class), eq("{\"b\":2}"), same(params));
    }

    @Test
    void submitRemoveUsesClientRemove() throws Exception {
        FeedClient client = Mockito.mock(FeedClient.class);
        Result result = Mockito.mock(Result.class);
        when(result.type()).thenReturn(Result.Type.success);
        OperationParameters params = OperationParameters.empty();
        when(client.remove(any(DocumentId.class), same(params)))
                .thenReturn(CompletableFuture.completedFuture(result));

        VespaFeedClientAdapter adapter = new VespaFeedClientAdapter(client, ResultClassifier.defaultClassifier(), params);
        FeedOperation op = new FeedOperation(FeedOperation.Type.REMOVE, "id:ns:doc::3", null);
        adapter.submit(op).join();

        verify(client).remove(any(DocumentId.class), same(params));
    }

    @Test
    void submitFailsOnBadDocumentId() {
        FeedClient client = Mockito.mock(FeedClient.class);
        VespaFeedClientAdapter adapter = new VespaFeedClientAdapter(client, ResultClassifier.defaultClassifier(),
                OperationParameters.empty());

        FeedOperation op = new FeedOperation(FeedOperation.Type.PUT, "bad", "{\"a\":1}");
        assertThrows(NonRetryableFeedException.class, () -> adapter.submit(op));
        verifyNoInteractions(client);
    }

    @Test
    void submitWrapsClientExceptionsAsRetryable() {
        FeedClient client = Mockito.mock(FeedClient.class);
        OperationParameters params = OperationParameters.empty();
        when(client.put(any(DocumentId.class), eq("{\"a\":1}"), same(params)))
                .thenThrow(new RuntimeException("boom"));

        VespaFeedClientAdapter adapter = new VespaFeedClientAdapter(client, ResultClassifier.defaultClassifier(), params);
        FeedOperation op = new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::4", "{\"a\":1}");
        assertThrows(RetryableFeedException.class, () -> adapter.submit(op));
    }

    @Test
    void submitClassifiesIllegalArgumentAsNonRetryable() {
        FeedClient client = Mockito.mock(FeedClient.class);
        OperationParameters params = OperationParameters.empty();
        when(client.put(any(DocumentId.class), eq("{\"a\":1}"), same(params)))
                .thenThrow(new IllegalArgumentException("bad request"));

        VespaFeedClientAdapter adapter = new VespaFeedClientAdapter(client, ResultClassifier.defaultClassifier(), params);
        FeedOperation op = new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::10", "{\"a\":1}");
        assertThrows(NonRetryableFeedException.class, () -> adapter.submit(op));
    }

    @Test
    void submitClassifiesIOExceptionAsRetryable() throws Exception {
        FeedClient client = Mockito.mock(FeedClient.class);
        OperationParameters params = OperationParameters.empty();
        when(client.put(any(DocumentId.class), eq("{\"a\":1}"), same(params)))
                .thenThrow(new RuntimeException(new java.io.IOException("io")));

        VespaFeedClientAdapter adapter = new VespaFeedClientAdapter(client, ResultClassifier.defaultClassifier(), params);
        FeedOperation op = new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::11", "{\"a\":1}");
        assertThrows(RetryableFeedException.class, () -> adapter.submit(op));
    }

    @Test
    void submitFailsFutureWhenClassifierReturnsException() {
        FeedClient client = Mockito.mock(FeedClient.class);
        Result result = Mockito.mock(Result.class);
        when(result.type()).thenReturn(Result.Type.success);
        OperationParameters params = OperationParameters.empty();
        when(client.put(any(DocumentId.class), eq("{\"a\":1}"), same(params)))
                .thenReturn(CompletableFuture.completedFuture(result));

        ResultClassifier classifier = r -> new NonRetryableFeedException("nope");
        VespaFeedClientAdapter adapter = new VespaFeedClientAdapter(client, classifier, params);
        FeedOperation op = new FeedOperation(FeedOperation.Type.PUT, "id:ns:doc::5", "{\"a\":1}");

        CompletionException thrown = assertThrows(CompletionException.class, () -> adapter.submit(op).join());
        assertTrue(thrown.getCause() instanceof NonRetryableFeedException);
    }

    @Test
    void closeDelegatesToClient() {
        FeedClient client = Mockito.mock(FeedClient.class);
        VespaFeedClientAdapter adapter = new VespaFeedClientAdapter(client, ResultClassifier.defaultClassifier(),
                OperationParameters.empty());

        adapter.close();

        verify(client).close();
    }

    @Test
    void statsDelegatesToClient() {
        FeedClient client = Mockito.mock(FeedClient.class);
        OperationStats stats = Mockito.mock(OperationStats.class);
        when(client.stats()).thenReturn(stats);
        VespaFeedClientAdapter adapter = new VespaFeedClientAdapter(client, ResultClassifier.defaultClassifier(),
                OperationParameters.empty());

        assertEquals(stats.toString(), adapter.stats());
    }

    private static final class RecordingBuilder implements FeedClientBuilderFacade {
        private int setCertificateCalls;
        private int addRequestHeaderCalls;
        private int addRequestHeaderSupplierCalls;
        private int buildCalls;
        private Path certPath;
        private Path keyPath;
        private String headerName;
        private String headerValue;
        private String headerSupplierName;
        private java.util.function.Supplier<String> headerValueSupplier;
        private final FeedClient client = Mockito.mock(FeedClient.class);

        @Override
        public void setCertificate(Path certificate, Path key) {
            setCertificateCalls++;
            certPath = certificate;
            keyPath = key;
        }

        @Override
        public void addRequestHeader(String name, String value) {
            addRequestHeaderCalls++;
            headerName = name;
            headerValue = value;
        }

        @Override
        public void addRequestHeader(String name, java.util.function.Supplier<String> valueSupplier) {
            addRequestHeaderSupplierCalls++;
            headerSupplierName = name;
            headerValueSupplier = valueSupplier;
        }

        @Override
        public FeedClient build() {
            buildCalls++;
            return client;
        }
    }
}
