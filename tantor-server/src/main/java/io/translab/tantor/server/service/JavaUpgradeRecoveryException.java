package io.translab.tantor.server.service;

/** The upgrade failed even when its compensation succeeded. Never report SUCCESS. */
public class JavaUpgradeRecoveryException extends RuntimeException {
    private final boolean restored;
    public JavaUpgradeRecoveryException(boolean restored, String message, Throwable cause) {
        super(message, cause); this.restored = restored;
    }
    public boolean restored() { return restored; }
}
