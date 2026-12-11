package io.translab.tantor.artifact.domain;

import java.util.Locale;
import java.util.Optional;

/**
 * Canonical artifact package formats supported across repository validation,
 * manifest metadata, server distribution, and agent staging.
 */
public enum PackageFormat {
    TAR_GZ("application/gzip"),
    RPM("application/x-rpm"),
    JAR("application/java-archive");

    private final String defaultContentType;

    PackageFormat(String defaultContentType) {
        this.defaultContentType = defaultContentType;
    }

    public String defaultContentType() {
        return defaultContentType;
    }

    public static Optional<PackageFormat> fromFileName(String fileName) {
        if (fileName == null || fileName.isBlank()) {
            return Optional.empty();
        }
        String normalized = fileName.trim().toLowerCase(Locale.ROOT);
        if (normalized.endsWith(".rpm")) {
            return Optional.of(RPM);
        }
        if (normalized.endsWith(".tar.gz") || normalized.endsWith(".tgz")) {
            return Optional.of(TAR_GZ);
        }
        if (normalized.endsWith(".jar")) {
            return Optional.of(JAR);
        }
        return Optional.empty();
    }

    public static Optional<PackageFormat> parse(String value) {
        if (value == null || value.isBlank()) {
            return Optional.empty();
        }
        String normalized = value.trim().toUpperCase(Locale.ROOT).replace('-', '_').replace('.', '_');
        return switch (normalized) {
            case "RPM" -> Optional.of(RPM);
            case "TAR_GZ", "TGZ", "TARGZ" -> Optional.of(TAR_GZ);
            case "JAR" -> Optional.of(JAR);
            default -> Optional.empty();
        };
    }

    public static String inferName(ServiceType serviceType, String fileName) {
        Optional<PackageFormat> inferred = fromFileName(fileName);
        if (inferred.isPresent()) {
            return inferred.get().name();
        }
        if (serviceType == ServiceType.JMX_EXPORTER) {
            return JAR.name();
        }
        return null;
    }
}
