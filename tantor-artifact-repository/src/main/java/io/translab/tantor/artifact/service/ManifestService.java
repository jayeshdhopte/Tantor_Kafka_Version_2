package io.translab.tantor.artifact.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.translab.tantor.artifact.domain.Artifact;
import io.translab.tantor.artifact.dto.ManifestDto;
import io.translab.tantor.artifact.exception.StorageException;
import org.springframework.stereotype.Service;

import java.util.Map;

/** Builds and (de)serializes artifact manifests. */
@Service
public class ManifestService {

    private final ObjectMapper objectMapper;

    public ManifestService(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public ManifestDto build(Artifact a, Map<String, String> attributes) {
        String format = a.getPackageFormat();
        Map<String, String> merged = new java.util.LinkedHashMap<>();
        if (attributes != null) {
            merged.putAll(attributes);
        }
        if (format != null && !format.isBlank()) {
            merged.putIfAbsent("package_format", format);
        }
        return new ManifestDto(
                ManifestDto.CURRENT_SCHEMA_VERSION,
                a.getServiceType(),
                a.getFileName(),
                a.getVersion(),
                null,
                a.getFileName(),
                format,
                a.getFileSizeBytes(),
                a.getChecksumSha256(),
                a.getChecksumMd5(),
                a.getContentType(),
                a.getCreatedAt(),
                java.util.Collections.unmodifiableMap(merged)
        );
    }

    public String toJson(ManifestDto manifest) {
        try {
            return objectMapper.writeValueAsString(manifest);
        } catch (JsonProcessingException e) {
            throw new StorageException("Failed to serialize manifest", e);
        }
    }

    public ManifestDto fromJson(String json) {
        try {
            ManifestDto parsed = objectMapper.readValue(json, ManifestDto.class);
            if ((parsed.packageFormat() == null || parsed.packageFormat().isBlank())
                    && parsed.effectivePackageFormat() != null) {
                return new ManifestDto(
                        parsed.schemaVersion(),
                        parsed.serviceType(),
                        parsed.name(),
                        parsed.version(),
                        parsed.classifier(),
                        parsed.fileName(),
                        parsed.effectivePackageFormat(),
                        parsed.sizeBytes(),
                        parsed.sha256(),
                        parsed.md5(),
                        parsed.contentType(),
                        parsed.createdAt(),
                        parsed.attributes()
                );
            }
            return parsed;
        } catch (JsonProcessingException e) {
            throw new StorageException("Failed to parse manifest", e);
        }
    }
}
