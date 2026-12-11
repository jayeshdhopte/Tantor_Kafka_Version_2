package io.translab.tantor.artifact.dto;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import io.translab.tantor.artifact.domain.PackageFormat;
import io.translab.tantor.artifact.domain.ServiceType;

import java.time.OffsetDateTime;
import java.util.Map;

/**
 * The manifest is the contract an agent reads before installing an artifact.
 * It is stored as JSONB on the {@code artifact} row and also written next to
 * the binary on disk as {@code manifest.json}, so an air-gapped bundle is
 * self-describing without a database.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record ManifestDto(
        int schemaVersion,
        ServiceType serviceType,
        String name,
        String version,
        String classifier,
        String fileName,
        String packageFormat,
        long sizeBytes,
        String sha256,
        String md5,
        String contentType,
        OffsetDateTime createdAt,
        Map<String, String> attributes
) {
    public static final int CURRENT_SCHEMA_VERSION = 1;

    public ManifestDto(
            int schemaVersion,
            ServiceType serviceType,
            String name,
            String version,
            String classifier,
            String fileName,
            long sizeBytes,
            String sha256,
            String md5,
            String contentType,
            OffsetDateTime createdAt,
            Map<String, String> attributes
    ) {
        this(
                schemaVersion,
                serviceType,
                name,
                version,
                classifier,
                fileName,
                PackageFormat.inferName(serviceType, fileName),
                sizeBytes,
                sha256,
                md5,
                contentType,
                createdAt,
                attributes
        );
    }

    public String effectivePackageFormat() {
        if (packageFormat != null && !packageFormat.isBlank()) {
            return PackageFormat.parse(packageFormat)
                    .map(PackageFormat::name)
                    .orElse(packageFormat);
        }
        String attr = attributes == null ? null : attributes.get("package_format");
        if (attr != null && !attr.isBlank()) {
            return PackageFormat.parse(attr)
                    .map(PackageFormat::name)
                    .orElse(attr);
        }
        return PackageFormat.inferName(serviceType, fileName);
    }
}
