package io.translab.tantor.server.service;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import io.translab.tantor.server.dto.AddNodeReadiness.Check;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

public final class AddNodePackageStaging {
    static final String INTERNAL_COMMAND = "STAGE_ADD_NODE_PACKAGE";
    static final String EXTERNAL_COMMAND = "STAGE_PACKAGE";
    static final String DEFAULT_PARCEL_DIR = "/srv/apps/tantor/parcels";
    static final Duration TTL = Duration.ofMinutes(12);

    private AddNodePackageStaging() {}

    record Request(String hostId, String artifactId, String checksum, String kafkaVersion, String parcelDir, Instant expiresAt) {}
    public record Status(UUID id, String status, String message) {}

    static void requireCandidate(String status, List<Check> checks) {
        if (!"BLOCKED".equals(status)
                || !Set.of("C09", "C12", "C13").stream().allMatch(code -> passed(checks, code))
                || checks.stream().noneMatch(c -> Set.of("C14", "B10").contains(c.code()) && "FAIL".equals(c.status())))
            throw conflict("Run a fresh precheck. Package staging requires a verified fresh host and a missing or unprepared approved package.");
    }

    static Request request(String hostId, AddNodeArtifactCatalog.Artifact artifact, String directory, AddNodeDeploymentSettings settings) {
        AddNodeDeploymentSettings.approvedPath(directory);
        if (settings != null) {
            var cache = Path.of(directory);
            var paths = new java.util.ArrayList<>(settings.brokerDataPaths());
            paths.addAll(settings.controllerDataPaths());
            paths.addAll(List.of(settings.installPath(), settings.brokerLogPath(), settings.controllerLogPath(),
                    settings.controllerMetadataPath()));
            if (!settings.brokerMetadataPath().isBlank()) paths.add(settings.brokerMetadataPath());
            if (paths.stream().map(Path::of).anyMatch(path -> path.startsWith(cache) || cache.startsWith(path)))
                throw conflict("The artifacts directory must be separate from the Kafka installation, storage and logs.");
        }
        return new Request(hostId, artifact.id(), artifact.checksum(), artifact.version(), directory, Instant.now().plus(TTL));
    }

    static Status status(UUID id, String taskStatus, Instant deadline, String error) {
        if ("SUCCESS".equals(taskStatus)) return new Status(id, "SUCCESS", "Verified Kafka package staged.");
        if ("FAILED".equals(taskStatus)) return new Status(id, "FAILED", error == null || error.isBlank()
                ? "Kafka package staging failed. Check the agent logs." : error);
        return deadline.isAfter(Instant.now()) ? new Status(id, taskStatus, "Staging the approved Kafka package.")
                : new Status(id, "EXPIRED", "Kafka package staging timed out.");
    }

    private static boolean passed(List<Check> checks, String code) {
        return checks.stream().anyMatch(c -> code.equals(c.code()) && "PASS".equals(c.status()));
    }

    static ResponseStatusException conflict(String message) {
        return new ResponseStatusException(HttpStatus.CONFLICT, message);
    }
}
