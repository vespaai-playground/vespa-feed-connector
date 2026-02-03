package ai.vespa.example.feed.impl.vespa;

import java.io.Serializable;
import java.util.Objects;
import java.util.function.Supplier;

public class VespaAuth implements Serializable {
    private final String certificatePath;
    private final String privateKeyPath;
    private final String token;
    private final Supplier<String> tokenSupplier;

    private VespaAuth(String certificatePath, String privateKeyPath, String token, Supplier<String> tokenSupplier) {
        this.certificatePath = certificatePath;
        this.privateKeyPath = privateKeyPath;
        this.token = token;
        this.tokenSupplier = tokenSupplier;
    }

    public static VespaAuth mTLS (String certificatePath, String privateKeyPath) {
        return new VespaAuth(certificatePath, privateKeyPath, null, null);
    }

    public static VespaAuth token (String token) {
        return new VespaAuth(null, null, token, null);
    }

    public static VespaAuth token (Supplier<String> tokenSupplier) {
        return new VespaAuth(null, null, null, Objects.requireNonNull(tokenSupplier, "tokenSupplier"));
    }

    public static VespaAuth none () {
        return new VespaAuth(null, null, null, null);
    }

    public String getCertificatePath() {
        return certificatePath;
    }

    public String getPrivateKeyPath() {
        return privateKeyPath;
    }

    public String getToken() {
        if (token != null) {
            return token;
        }
        return tokenSupplier == null ? null : tokenSupplier.get();
    }

    public Supplier<String> getTokenSupplier() {
        return tokenSupplier;
    }

    public boolean hasMTLS() {
        return certificatePath != null && privateKeyPath != null;
    }

    public boolean hasToken() {
        return token != null || tokenSupplier != null;
    }
}
