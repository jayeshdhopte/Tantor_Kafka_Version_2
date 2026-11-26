package io.translab.tantor.server.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.translab.tantor.server.domain.ClusterServiceAssignment;
import io.translab.tantor.server.repository.ClusterRepository;
import io.translab.tantor.server.repository.ClusterServiceAssignmentRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

import java.net.InetAddress;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

@Service
@RequiredArgsConstructor
public class AgentProducerObservations {
    private final ClusterRepository clusters;
    private final ClusterServiceAssignmentRepository assignments;
    private final KafkaAdminService kafka;
    private final ObjectMapper mapper;
    private final Map<UUID, Stored> reports = new ConcurrentHashMap<>();
    private static final Set<String> BROKERS = Set.of("broker", "broker_controller", "broker_zookeeper");

    public record Source(UUID id, UUID clusterId, String kafkaClusterId, String unit) {}
    public record Observation(String topic, String topicId, String clientIp, String clientId, Instant lastSeen) {}
    public record Report(UUID sourceId, String kafkaClusterId, Instant capturedAt, boolean available,
                         boolean truncated, List<Observation> producers) {}
    private record Stored(String host, Report report) {}

    public List<Source> sources(String host) {
        return clusters.findAll().stream()
                .filter(c -> !"DELETED".equalsIgnoreCase(c.getStatus()) && !"EXTERNAL".equalsIgnoreCase(c.getMode()))
                .flatMap(c -> assignments.findByClusterId(c.getId()).stream()
                        .filter(a -> host.equals(a.getHostId()) && active(a))
                        .map(a -> new Source(a.getId(), c.getId(), c.getKafkaClusterId(), unit(a))))
                .filter(s -> s.kafkaClusterId() != null && !s.kafkaClusterId().isBlank()).toList();
    }

    public void accept(String host, Report report) {
        Source source = sources(host).stream().filter(s -> s.id().equals(report.sourceId())).findFirst()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Broker assignment not found"));
        Instant now = Instant.now();
        if (!Objects.equals(source.kafkaClusterId(), report.kafkaClusterId()) || report.capturedAt() == null
                || report.capturedAt().isBefore(now.minusSeconds(120)) || report.capturedAt().isAfter(now.plusSeconds(30))
                || report.producers() == null || report.producers().size() > 2000) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid producer observation report");
        }
        List<Observation> validated = report.producers().stream().map(row -> validate(row, now)).toList();
        reports.put(source.id(), new Stored(host, new Report(report.sourceId(), report.kafkaClusterId(),
                report.capturedAt(), report.available(), report.truncated(), validated)));
        // Expire retired assignments and abandoned agents without growing memory indefinitely.
        reports.entrySet().removeIf(entry -> entry.getValue().report().capturedAt().isBefore(now.minusSeconds(1800)));
    }

    public Optional<TopicProducerDiscoveryService.Snapshot> snapshot(UUID clusterId, String topic) {
        var cluster = clusters.findById(clusterId);
        if (cluster.isEmpty() || "DELETED".equalsIgnoreCase(cluster.get().getStatus())) return Optional.empty();
        var brokers = assignments.findByClusterId(clusterId).stream().filter(this::active).toList();
        List<Report> current = brokers.stream().map(a -> reports.get(a.getId()))
                .filter(Objects::nonNull).map(Stored::report)
                .filter(r -> Objects.equals(r.kafkaClusterId(), cluster.get().getKafkaClusterId())).toList();
        if (current.isEmpty()) return Optional.empty();
        Instant now = Instant.now();
        List<Report> fresh = current.stream().filter(r -> r.capturedAt().isAfter(now.minusSeconds(90))).toList();
        boolean usesIds = fresh.stream().flatMap(r -> r.producers().stream())
                .anyMatch(row -> row.topicId() != null && !row.topicId().isBlank());
        String topicId = "";
        if (usesIds) {
            try {
                topicId = kafka.getAdminClient(clusterId).describeTopics(List.of(topic)).allTopicNames()
                        .get(3, TimeUnit.SECONDS).get(topic).topicId().toString();
            } catch (Exception exception) {
                // Named observations remain usable while topic-ID resolution is unavailable.
            }
        }
        Map<List<String>, TopicProducerDiscoveryService.Producer> unique = new HashMap<>();
        for (Report report : fresh) {
            for (Observation row : report.producers()) {
                if (!row.lastSeen().isAfter(now.minusSeconds(900))) continue;
                if (!topic.equals(row.topic()) && (topicId.isBlank() || !topicId.equals(row.topicId()))) continue;
                var producer = new TopicProducerDiscoveryService.Producer(row.clientIp(), row.clientId(), row.lastSeen());
                unique.merge(List.of(row.clientIp(), row.clientId()), producer,
                        (left, right) -> left.lastSeen().isAfter(right.lastSeen()) ? left : right);
            }
        }
        boolean unresolvedTopics = usesIds && topicId.isBlank();
        int available = (int) fresh.stream().filter(r -> r.available() && !r.truncated()).count();
        String status = fresh.isEmpty() ? "STALE" : available == brokers.size() && !unresolvedTopics ? "AVAILABLE" : "PARTIAL";
        var rows = unique.values().stream().sorted(Comparator.comparing(
                TopicProducerDiscoveryService.Producer::lastSeen).reversed()).limit(500).toList();
        return Optional.of(new TopicProducerDiscoveryService.Snapshot(status,
                current.stream().map(Report::capturedAt).max(Instant::compareTo).orElse(now),
                available, brokers.size(), rows, unique.size() > 500 || fresh.stream().anyMatch(Report::truncated)));
    }

    private Observation validate(Observation row, Instant now) {
        if (row == null || row.lastSeen() == null || row.lastSeen().isBefore(now.minusSeconds(960))
                || row.lastSeen().isAfter(now.plusSeconds(30)) || row.clientId() == null
                || row.clientId().isBlank() || row.clientId().length() > 255
                || row.clientIp() == null || !validIp(row.clientIp())
                || !(row.topic() != null && row.topic().matches("[A-Za-z0-9._-]{1,249}")
                    || row.topicId() != null && row.topicId().matches("[A-Za-z0-9_-]{22}"))) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid producer identity");
        }
        return row;
    }

    private boolean validIp(String ip) {
        if (ip.length() > 45 || !ip.matches("[0-9a-fA-F:.]+")) return false;
        if (!ip.contains(":") && !ip.matches("[0-9]{1,3}(\\.[0-9]{1,3}){3}")) return false;
        try { return InetAddress.getByName(ip) != null; } catch (Exception invalid) { return false; }
    }

    private boolean active(ClusterServiceAssignment a) {
        return a.getRole() != null && BROKERS.contains(a.getRole()) && !"DELETED".equalsIgnoreCase(a.getStatus());
    }

    private String unit(ClusterServiceAssignment a) {
        try {
            var config = mapper.readTree(Objects.toString(a.getConfigJson(), "{}"));
            if (config != null) {
                String value = config.path("systemd_service").asText(config.path("service_name").asText(""));
                if (value.matches("[A-Za-z0-9][A-Za-z0-9_-]{0,79}(\\.service)?")) {
                    return value.endsWith(".service") ? value : value + ".service";
                }
            }
        } catch (Exception invalidLegacyConfig) {
            // Original assignments use role-based service names.
        }
        return "broker".equals(a.getRole()) ? "broker.service" : "kafka.service";
    }
}
