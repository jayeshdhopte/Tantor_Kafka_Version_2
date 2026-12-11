package io.translab.tantor.server.service;

import java.nio.file.Path;
import java.util.Locale;
import java.util.Objects;

/**
 * Normalizes and validates Java artifact package formats and filenames across
 * catalog lookup, parcel distribution, and upgrade task creation.
 */
public final class JavaPackageFormat {
    public static final String RPM = "RPM";
    public static final String TAR_GZ = "TAR_GZ";

    private JavaPackageFormat() {}

    public record ResolvedJavaPackage(String fileName, String packageFormat) {}

    public static String parse(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        String normalized = raw.trim().toUpperCase(Locale.ROOT).replace('-', '_').replace('.', '_');
        return switch (normalized) {
            case "RPM" -> RPM;
            case "TAR_GZ", "TGZ", "TARGZ" -> TAR_GZ;
            default -> throw new IllegalArgumentException("Unsupported Java package format: " + raw);
        };
    }

    public static String inferFromFileName(String fileName) {
        if (fileName == null || fileName.isBlank()) {
            return null;
        }
        String normalized = fileName.trim().toLowerCase(Locale.ROOT);
        if (normalized.endsWith(".rpm")) {
            return RPM;
        }
        if (normalized.endsWith(".tar.gz") || normalized.endsWith(".tgz")) {
            return TAR_GZ;
        }
        return null;
    }

    public static String validateSafeFileName(String fileName) {
        if (fileName == null || fileName.isBlank()) {
            return null;
        }
        String trimmed = fileName.trim();
        if (trimmed.contains("/") || trimmed.contains("\\") || trimmed.equals(".") || trimmed.equals("..")
                || !trimmed.equals(Path.of(trimmed).getFileName().toString())) {
            throw new IllegalArgumentException("Artifact filename must be a single safe filename: " + fileName);
        }
        return trimmed;
    }

    public static ResolvedJavaPackage resolveForJava(
            String catalogFormat, String requestFormat, String catalogFileName, String requestFileName) {
        String parsedCatalogFmt = parse(catalogFormat);
        String parsedRequestFmt = parse(requestFormat);
        if (parsedCatalogFmt != null && parsedRequestFmt != null && !Objects.equals(parsedCatalogFmt, parsedRequestFmt)) {
            throw new IllegalArgumentException(
                    "Requested Java package format " + parsedRequestFmt + " differs from catalog format " + parsedCatalogFmt);
        }

        String safeCatalogFile = validateSafeFileName(catalogFileName);
        String safeRequestFile = validateSafeFileName(requestFileName);
        String effectiveFileName = safeCatalogFile != null ? safeCatalogFile : safeRequestFile;

        if (safeCatalogFile != null && safeRequestFile != null) {
            String catalogInferred = inferFromFileName(safeCatalogFile);
            String requestInferred = inferFromFileName(safeRequestFile);
            if (catalogInferred != null && requestInferred != null && !Objects.equals(catalogInferred, requestInferred)) {
                throw new IllegalArgumentException(
                        "Requested Java filename " + safeRequestFile + " conflicts with approved artifact filename " + safeCatalogFile);
            }
        }

        String inferredFromFile = inferFromFileName(effectiveFileName);
        if (effectiveFileName != null && inferredFromFile == null) {
            throw new IllegalArgumentException("Unsupported Java package filename: " + effectiveFileName);
        }

        String explicitFormat = parsedCatalogFmt != null ? parsedCatalogFmt : parsedRequestFmt;
        if (explicitFormat != null && inferredFromFile != null && !Objects.equals(explicitFormat, inferredFromFile)) {
            throw new IllegalArgumentException(
                    "Java package format " + explicitFormat + " does not match filename " + effectiveFileName);
        }

        String resolvedFormat = explicitFormat != null ? explicitFormat : inferredFromFile;
        return new ResolvedJavaPackage(effectiveFileName, resolvedFormat);
    }
}
