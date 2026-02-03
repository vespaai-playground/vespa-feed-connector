package ai.vespa.example.feed.impl.spark;

import ai.vespa.example.feed.core.api.FeedOperation;
import ai.vespa.example.feed.core.api.Feeder;
import ai.vespa.example.feed.core.impl.DefaultFailureClassifier;
import ai.vespa.example.feed.core.impl.DefaultRetryPolicy;
import ai.vespa.example.feed.core.impl.NoopDeadLetterQueue;
import ai.vespa.example.feed.core.impl.NoopMetrics;
import ai.vespa.example.feed.core.impl.QueueingFeederFactory;
import ai.vespa.example.feed.core.impl.SystemClock;
import ai.vespa.example.feed.impl.vespa.VespaAuth;
import ai.vespa.example.feed.impl.vespa.VespaFeedClientAdapter;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class VespaE2EIT {
    private static final String ENV_ENDPOINT = "VESPA_ENDPOINT";
    private static final String ENV_NAMESPACE = "VESPA_NAMESPACE";
    private static final String ENV_DOCUMENT_TYPE = "VESPA_DOCUMENT_TYPE";
    private static final String ENV_DOC_ID = "VESPA_DOC_ID";
    private static final String ENV_BEARER_TOKEN = "VESPA_BEARER_TOKEN";
    private static final String ENV_MTLS_CERT = "VESPA_MTLS_CERT";
    private static final String ENV_MTLS_KEY = "VESPA_MTLS_KEY";
    private static final String ENV_TIMEOUT_MS = "VESPA_E2E_TIMEOUT_MS";

    @Test
    void feedsAndGetsDocument() throws Exception {
        String endpoint = readEnvOrProp(ENV_ENDPOINT);
        if (isBlank(endpoint)) {
            System.out.println("Skipping VespaE2EIT: VESPA_ENDPOINT not set.");
        }
        Assumptions.assumeTrue(!isBlank(endpoint), "VESPA_ENDPOINT not set");

        URI baseUri = URI.create(endpoint);
        String namespace = defaultIfBlank(readEnvOrProp(ENV_NAMESPACE), "example");
        String documentType = defaultIfBlank(readEnvOrProp(ENV_DOCUMENT_TYPE), "example_doc");
        String docId = defaultIfBlank(readEnvOrProp(ENV_DOC_ID), "doc-1");
        String bearer = readEnvOrProp(ENV_BEARER_TOKEN);
        String mtlsCert = readEnvOrProp(ENV_MTLS_CERT);
        String mtlsKey = readEnvOrProp(ENV_MTLS_KEY);
        long timeoutMs = parseLong(defaultIfBlank(readEnvOrProp(ENV_TIMEOUT_MS), "20000"), 20000);

        boolean https = "https".equalsIgnoreCase(baseUri.getScheme());
        if (https && isBlank(bearer) && (isBlank(mtlsCert) || isBlank(mtlsKey))) {
            System.out.println("Skipping VespaE2EIT: HTTPS endpoint requires VESPA_BEARER_TOKEN or "
                    + "VESPA_MTLS_CERT + VESPA_MTLS_KEY.");
            Assumptions.assumeTrue(false, "HTTPS endpoint requires VESPA_BEARER_TOKEN or VESPA_MTLS_CERT + VESPA_MTLS_KEY");
        }

        VespaAuth auth = resolveAuth(bearer, mtlsCert, mtlsKey);
        QueueingFeederFactory feederFactory = new QueueingFeederFactory(
                1000,
                () -> new VespaFeedClientAdapter(baseUri, auth),
                new DefaultFailureClassifier(),
                new DefaultRetryPolicy(3, 200, 2000),
                () -> new NoopDeadLetterQueue(),
                new NoopMetrics(),
                new SystemClock()
        );

        String fullId = "id:" + namespace + ":" + documentType + "::" + docId;
        String payload = "{\"fields\":{\"title\":\"hello\",\"body\":\"world\"}}";
        FeedOperation op = new FeedOperation(FeedOperation.Type.PUT, fullId, payload);

        Feeder feeder = createFeederWithRetry(feederFactory, timeoutMs);
        feeder.enqueue(op);
        feeder.close();

        HttpClient httpClient = buildHttpClient(baseUri, mtlsCert, mtlsKey);
        URI getUri = documentGetUri(baseUri, namespace, documentType, docId);
        HttpRequest.Builder requestBuilder = HttpRequest.newBuilder(getUri)
                .GET()
                .timeout(Duration.ofMillis(timeoutMs));
        if (!isBlank(bearer)) {
            requestBuilder.header("Authorization", "Bearer " + bearer);
        }

        HttpResponse<String> response = pollForDocument(httpClient, requestBuilder.build(), timeoutMs);
        assertEquals(200, response.statusCode());
        assertTrue(response.body().contains("\"title\":\"hello\""));

        URI yqlUri = yqlQueryUri(baseUri, "select * from sources * where title contains \"hello\";", 1);
        HttpRequest.Builder yqlBuilder = HttpRequest.newBuilder(yqlUri)
                .GET()
                .timeout(Duration.ofMillis(timeoutMs));
        if (!isBlank(bearer)) {
            yqlBuilder.header("Authorization", "Bearer " + bearer);
        }
        HttpResponse<String> yqlResponse = pollForSuccess(httpClient, yqlBuilder.build(), timeoutMs);
        assertEquals(200, yqlResponse.statusCode());
        assertTrue(yqlResponse.body().contains("\"title\":\"hello\""));

        Feeder deleteFeeder = createFeederWithRetry(feederFactory, timeoutMs);
        deleteFeeder.enqueue(new FeedOperation(FeedOperation.Type.REMOVE, fullId, null));
        deleteFeeder.close();

        HttpResponse<String> deleteCheck = pollForNotFound(httpClient, requestBuilder.build(), timeoutMs);
        assertEquals(404, deleteCheck.statusCode());
    }

    private static HttpResponse<String> pollForDocument(HttpClient client, HttpRequest request, long timeoutMs)
            throws Exception {
        return pollForStatus(client, request, timeoutMs, 200);
    }

    private static HttpResponse<String> pollForSuccess(HttpClient client, HttpRequest request, long timeoutMs)
            throws Exception {
        return pollForStatus(client, request, timeoutMs, 200);
    }

    private static HttpResponse<String> pollForNotFound(HttpClient client, HttpRequest request, long timeoutMs)
            throws Exception {
        return pollForStatus(client, request, timeoutMs, 404);
    }

    private static HttpResponse<String> pollForStatus(HttpClient client, HttpRequest request, long timeoutMs, int status)
            throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        HttpResponse<String> last = null;
        while (System.currentTimeMillis() < deadline) {
            last = client.send(request, HttpResponse.BodyHandlers.ofString());
            if (last.statusCode() == status) {
                return last;
            }
            TimeUnit.MILLISECONDS.sleep(500);
        }
        return last;
    }

    private static Feeder createFeederWithRetry(QueueingFeederFactory factory, long timeoutMs) throws Exception {
        long deadline = System.currentTimeMillis() + Math.max(5000, Math.min(timeoutMs, 60000));
        RuntimeException last = null;
        while (System.currentTimeMillis() < deadline) {
            try {
                return factory.create();
            } catch (RuntimeException e) {
                last = e;
                TimeUnit.MILLISECONDS.sleep(500);
            }
        }
        if (last != null) {
            throw last;
        }
        throw new IllegalStateException("Timed out waiting to create feeder.");
    }

    private static HttpClient buildHttpClient(URI baseUri, String mtlsCert, String mtlsKey) throws Exception {
        HttpClient.Builder builder = HttpClient.newBuilder();
        if ("https".equalsIgnoreCase(baseUri.getScheme()) && !isBlank(mtlsCert) && !isBlank(mtlsKey)) {
            KeyStore ks = KeyStore.getInstance("PKCS12");
            ks.load(null, null);
            ks.setKeyEntry("client", loadPrivateKey(Path.of(mtlsKey)), new char[0],
                    new java.security.cert.Certificate[]{loadCertificate(Path.of(mtlsCert))});
            KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(ks, new char[0]);

            SSLContext sslContext = SSLContext.getInstance("TLS");
            sslContext.init(kmf.getKeyManagers(), null, new SecureRandom());
            builder.sslContext(sslContext);
        }
        return builder.build();
    }

    private static java.security.cert.Certificate loadCertificate(Path path) throws Exception {
        try (var input = Files.newInputStream(path)) {
            return java.security.cert.CertificateFactory.getInstance("X.509").generateCertificate(input);
        }
    }

    private static java.security.PrivateKey loadPrivateKey(Path path) throws Exception {
        String pem = Files.readString(path, StandardCharsets.UTF_8);
        String normalized = pem
                .replace("-----BEGIN PRIVATE KEY-----", "")
                .replace("-----END PRIVATE KEY-----", "")
                .replaceAll("\\s", "");
        byte[] der = java.util.Base64.getDecoder().decode(normalized);
        var spec = new java.security.spec.PKCS8EncodedKeySpec(der);
        for (String algorithm : new String[]{"RSA", "EC"}) {
            try {
                return java.security.KeyFactory.getInstance(algorithm).generatePrivate(spec);
            } catch (Exception ignored) {
                // try next algorithm
            }
        }
        throw new IllegalArgumentException("Unsupported private key format; expected PKCS8 PEM.");
    }

    private static URI documentGetUri(URI base, String namespace, String documentType, String docId) {
        String raw = normalizeBase(base) + "/document/v1/" + namespace + "/" + documentType + "/docid/"
                + URLEncoder.encode(docId, StandardCharsets.UTF_8);
        return URI.create(raw);
    }

    private static URI yqlQueryUri(URI base, String yql, int hits) {
        String encoded = URLEncoder.encode(yql, StandardCharsets.UTF_8);
        String raw = normalizeBase(base) + "/search/?yql=" + encoded + "&hits=" + hits;
        return URI.create(raw);
    }

    private static String normalizeBase(URI base) {
        String value = base.toString();
        if (value.endsWith("/")) return value.substring(0, value.length() - 1);
        return value;
    }

    private static VespaAuth resolveAuth(String bearer, String mtlsCert, String mtlsKey) {
        if (!isBlank(bearer)) {
            return VespaAuth.token(bearer);
        }
        if (!isBlank(mtlsCert) && !isBlank(mtlsKey)) {
            return VespaAuth.mTLS(mtlsCert, mtlsKey);
        }
        return VespaAuth.none();
    }

    private static String readEnvOrProp(String key) {
        String value = System.getProperty(key);
        if (!isBlank(value)) return value;
        return System.getenv(key);
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }

    private static String defaultIfBlank(String value, String defaultValue) {
        return isBlank(value) ? defaultValue : value;
    }

    private static long parseLong(String value, long fallback) {
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            return fallback;
        }
    }
}
