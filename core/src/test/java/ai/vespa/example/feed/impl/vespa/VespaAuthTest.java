package ai.vespa.example.feed.impl.vespa;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class VespaAuthTest {
    @Test
    void mtlsAuthSetsPaths() {
        VespaAuth auth = VespaAuth.mTLS("/tmp/cert", "/tmp/key");
        assertTrue(auth.hasMTLS());
        assertFalse(auth.hasToken());
        assertEquals("/tmp/cert", auth.getCertificatePath());
        assertEquals("/tmp/key", auth.getPrivateKeyPath());
    }

    @Test
    void tokenAuthSetsToken() {
        VespaAuth auth = VespaAuth.token("token");
        assertTrue(auth.hasToken());
        assertFalse(auth.hasMTLS());
        assertEquals("token", auth.getToken());
    }

    @Test
    void tokenSupplierProvidesToken() {
        VespaAuth auth = VespaAuth.token(() -> "rotating-token");
        assertTrue(auth.hasToken());
        assertFalse(auth.hasMTLS());
        assertEquals("rotating-token", auth.getToken());
    }

    @Test
    void noneAuthIsEmpty() {
        VespaAuth auth = VespaAuth.none();
        assertFalse(auth.hasMTLS());
        assertFalse(auth.hasToken());
        assertNull(auth.getCertificatePath());
        assertNull(auth.getPrivateKeyPath());
        assertNull(auth.getToken());
    }
}
