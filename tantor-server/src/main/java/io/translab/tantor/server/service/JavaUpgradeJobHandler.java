package io.translab.tantor.server.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.translab.tantor.server.domain.*;
import io.translab.tantor.server.repository.*;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.*;

@Service
@RequiredArgsConstructor
public class JavaUpgradeJobHandler implements JobHandler {
    private final JobService jobs;
    private final ClusterRepository clusters;
    private final HostRepository hosts;
    private final ClusterServiceAssignmentRepository assignments;
    private final TaskRepository tasks;
    private final HostParcelRepository parcels;
    private final AddNodeArtifactCatalog catalog;
    private final HostStatusService hostStatus;
    private final ObjectMapper json;
    private final TransactionTemplate transaction;
    private final AgentTaskAwaiter taskAwaiter;
    private final ExternalJavaUpgradeService externalJava;
    private final JavaUpgradeRollingPolicy rollingPolicy;
    private final JavaUpgradeRecoveryService recovery;

    private record StepRequest(UUID clusterId, UUID artifactId, String hostId, String version, String kafkaVersion) {}

    @Transactional
    public UUID schedule(UUID clusterId, UUID artifactId, List<String> hostIds, String version) {
        if (artifactId == null || version == null || !version.matches("[0-9]+[.][0-9]+[.][0-9]+(?:[.][0-9]+)?")
                || hostIds == null || hostIds.isEmpty() || hostIds.stream().anyMatch(id -> id == null || id.isBlank())) {
            throw new IllegalArgumentException("Select a staged JDK and at least one Kafka host.");
        }
        jobs.assertClusterMutable(clusterId);
        Cluster cluster = cluster(clusterId);
        if (externalJava.external(clusterId)) externalJava.validateTargets(clusterId, hostIds);
        if(new LinkedHashSet<>(hostIds).size()>1)recovery.requireCapabilities(clusterId,new ArrayList<>(new LinkedHashSet<>(hostIds)));
        var steps = new ArrayList<JobStep>();
        for (String hostId : new LinkedHashSet<>(hostIds)) {
            var input = new StepRequest(clusterId, artifactId, hostId, version, cluster.getKafkaVersion());
            prepareTask(input);
            JobStep step = new JobStep();
            step.setName("Upgrade Java to " + version + " on " + hostId);
            step.setTargetId(hostId);
            step.setStepOrder(steps.size() + 1);
            step.setPayload(write(input));
            steps.add(step);
        }
        Job job = new Job();
        job.setType(JobType.JAVA_UPGRADE);
        job.setResourceKey("cluster:" + clusterId);
        job.setPayload(write(Map.of("clusterId", clusterId, "version", version, "artifactId", artifactId)));
        return jobs.createJob(job, steps).getId();
    }

    @Override
    public boolean supports(JobType type) {
        return type == JobType.JAVA_UPGRADE;
    }

    @Override
    public void execute(Job job) {
        var allSteps = new ArrayList<>(jobs.getSteps(job.getId()));
        if (recovery.recovering(job)) {
            StepRequest input=read(allSteps.getFirst().getPayload(),StepRequest.class);
            recovery.compensate(job,input.clusterId(),allSteps,new IllegalStateException("Resuming checkpointed Java recovery"));
            throw new IllegalStateException("Java recovery did not terminate");
        }
        var pending = new ArrayList<>(allSteps.stream().filter(s -> s.getStatus() != JobStepStatus.SUCCESS).toList());
        if (pending.isEmpty()) return;
        StepRequest first = read(pending.getFirst().getPayload(), StepRequest.class);
        if(allSteps.stream().anyMatch(s -> !first.clusterId().equals(read(s.getPayload(),StepRequest.class).clusterId())))
            throw new IllegalStateException("Java upgrade steps must belong to one cluster.");
        if(allSteps.stream().anyMatch(s -> !Objects.equals(s.getTargetId(),read(s.getPayload(),StepRequest.class).hostId())))
            throw new IllegalStateException("Java upgrade step target differs from its recorded host.");
        var selectedHosts = allSteps.stream().map(s -> read(s.getPayload(),StepRequest.class).hostId()).distinct().toList();
        if(selectedHosts.size()>1)recovery.requireCapabilities(first.clusterId(),selectedHosts);
        JavaUpgradeRollingPolicy.Plan rolling = null;
        try {
        while (!pending.isEmpty()) {
            // Resume an already dispatched task before considering another host.
            var inFlight = pending.stream().filter(s -> s.getAgentTaskId()!=null).toList();
            if(inFlight.size()>1)throw new IllegalStateException("Multiple unfinished Java tasks require recovery review.");
            JobStep step;
            if (!inFlight.isEmpty()) step = inFlight.getFirst();
            else if (selectedHosts.size()>1) {
                if (rolling==null) {
                    rolling=rollingPolicy.begin(first.clusterId(),selectedHosts);
                    jobs.checkpointJavaPlan(job.getId(),rolling);
                }
                step=rollingPolicy.next(rolling,pending);
                jobs.appendLog(job.getId(),"Live quorum verified; selecting "+step.getTargetId()+" with controller leader hosts deferred behind pending followers.");
            } else step=pending.getFirst();
            try {
                UUID taskId = transaction.execute(status -> {
                    if (step.getExternalKafkaTaskId() != null) return step.getExternalKafkaTaskId();
                    if (step.getAgentTaskId() != null) return step.getAgentTaskId();
                    Task task = prepareTask(read(step.getPayload(), StepRequest.class));
                    if(selectedHosts.size()>1) {
                        var parameters=(com.fasterxml.jackson.databind.node.ObjectNode)read(task.getParameters(),JsonNode.class);
                        parameters.put("cross_host_rollback","true");task.setParameters(write(parameters));
                    }
                    jobs.startStep(step.getId());
                    StepRequest input = read(step.getPayload(), StepRequest.class);
                    UUID id = externalJava.external(input.clusterId())
                            ? selectedHosts.size()>1
                                ? externalJava.enqueue(input.clusterId(), input.hostId(), input.artifactId(), input.version(),true)
                                : externalJava.enqueue(input.clusterId(), input.hostId(), input.artifactId(), input.version())
                            : tasks.saveAndFlush(task).getId();
                    jobs.attachAgentTask(step.getId(), id);
                    return id;
                });
                jobs.appendLog(job.getId(), step.getName() + ": awaiting agent execution and system/Kafka Java validation.");
                Task result = taskAwaiter.awaitJavaUpgrade(Objects.requireNonNull(taskId),
                        output -> jobs.appendLog(job.getId(), step.getName() + ":\n" + output));
                if (selectedHosts.size()>1) {
                    if (rolling==null) {
                        rolling=rollingPolicy.begin(first.clusterId(),selectedHosts);
                        jobs.checkpointJavaPlan(job.getId(),rolling);
                    }
                    jobs.appendLog(job.getId(),step.getName()+": verifying controller voter membership and catch-up before the next host.");
                    rollingPolicy.awaitRecovery(rolling);
                    jobs.appendLog(job.getId(),step.getName()+": controller quorum recovery verified.");
                }
                jobs.completeStep(step.getId(), result.getLogOutput());
                pending.remove(step);
            } catch (RuntimeException ex) {
                jobs.appendLog(job.getId(), step.getName() + " failed: " + ex.getMessage());
                jobs.failStep(step.getId(), ex.getMessage());
                throw ex;
            }
        }
        } catch(RuntimeException failure) {
            if(selectedHosts.size()>1)recovery.compensate(job,first.clusterId(),jobs.getSteps(job.getId()),failure);
            throw failure;
        }
    }

    private Task prepareTask(StepRequest input) {
        Cluster cluster = cluster(input.clusterId());
        if (!Objects.equals(input.kafkaVersion(), cluster.getKafkaVersion())) {
            throw new IllegalArgumentException("Kafka version changed. Review Java compatibility and submit a new job.");
        }
        if (externalJava.external(input.clusterId())) {
            var params = externalJava.prepare(input.clusterId(), input.hostId(), input.artifactId(), input.version());
            Task task = new Task(); task.setCommand("JAVA_UPGRADE"); task.setClusterId(input.clusterId());task.setHostId(input.hostId());task.setParameters(write(params));
            return task;
        }
        Host host = hosts.findById(input.hostId()).orElseThrow(() -> new IllegalArgumentException("Host not found."));
        if (!cluster.getId().equals(host.getClusterId()) || !"ONLINE".equalsIgnoreCase(hostStatus.agentConnectivityStatus(host))
                || !Objects.toString(host.getAgentVersion(), "").contains(".java-system.1")) {
            throw new IllegalArgumentException("Host must belong to this cluster and report an online system-Java Upgrade agent (.java-system.1).");
        }
        var matching = assignments.findLiveAssignmentsForHost(input.hostId());
        if (matching.isEmpty() || matching.size() > 2 || matching.stream().anyMatch(a -> a.getCluster() == null || !cluster.getId().equals(a.getCluster().getId()))) throw new IllegalArgumentException("Java upgrade requires Kafka services from this cluster only.");
        boolean separate = matching.size() == 2;
        if (separate && (!matching.stream().map(a -> Objects.toString(a.getRole(), "").toLowerCase(Locale.ROOT)).collect(java.util.stream.Collectors.toSet()).equals(Set.of("broker", "controller")))) throw new IllegalArgumentException("Separate Java upgrade requires one broker and one controller on this host.");
        if (separate && !host.getAgentVersion().contains(".java-separate.1")) throw new IllegalArgumentException("Install the separate-service Java upgrade agent first.");
        var service = matching.getFirst();
        String role = Objects.toString(service.getRole(), "").toLowerCase(Locale.ROOT);
        String defaultUnit = switch (role) {
            case "broker" -> "broker";
            case "controller" -> "controller";
            case "broker_controller" -> "kafka";
            default -> throw new IllegalArgumentException("Unsupported Kafka service role.");
        };
        HostParcel parcel = parcels.findFirstByHostIdAndArtifactIdOrderByCreatedAtDescIdDesc(input.hostId(), input.artifactId())
                .filter(item -> "JAVA".equalsIgnoreCase(item.getServiceType()) && "DISTRIBUTED".equals(item.getStatus())
                        && input.version().equals(item.getVersion()))
                .orElseThrow(() -> new IllegalArgumentException("Distribute the selected JDK to " + input.hostId() + " first."));
        var artifact = catalog.resolveType("JAVA", input.version(), input.artifactId().toString());
        if (!artifact.checksum().equalsIgnoreCase(parcel.getChecksum())) {
            throw new IllegalArgumentException("The staged JDK checksum differs from the approved artifact.");
        }
        JsonNode config = configuration(service.getConfigJson());
        JsonNode clusterConfig = configuration(cluster.getConfigJson());
        String unit = config.path("service_name").asText(config.path("systemd_service").asText(defaultUnit));
        String endpoint = role.equals("controller")
                ? controllerEndpoint(host, config, clusterConfig)
                : Objects.toString(cluster.getBootstrapServers(), "").split(",", -1)[0].trim();
        String protocol = config.path("security_protocol").asText(clusterConfig.path("security_protocol").asText("PLAINTEXT"));
        if (!"PLAINTEXT".equalsIgnoreCase(protocol) || endpoint.isBlank() || endpoint.contains("://")) {
            throw new IllegalArgumentException("A PLAINTEXT Kafka endpoint is required.");
        }
        if (cluster.getConfigPath() == null || !cluster.getConfigPath().startsWith("/")) {
            throw new IllegalArgumentException("The Kafka installation path is missing.");
        }
        String path = cluster.getConfigPath();
        int configAt = path.lastIndexOf("/config/");
        if (configAt < 1) throw new IllegalArgumentException("The Kafka installation path cannot be resolved.");
        Task task = new Task();
        task.setClusterId(cluster.getId());
        task.setHostId(input.hostId());
        task.setCommand("JAVA_UPGRADE");
        task.setStatus("PENDING");
        task.setChecksum(artifact.checksum());
        var parameters = new LinkedHashMap<String, String>(Map.of(
                "artifact_id", input.artifactId().toString(), "target_version", input.version(),
                "parcel_dir", parcel.getParcelDir(), "service_name", unit, "service_role", role,
                "kafka_home", path.substring(0, configAt), "health_endpoint", endpoint));
        if (separate) {
            var serviceTargets = new ArrayList<Map<String,String>>();
            var units = new HashSet<String>();
            for (var assignment : matching) {
                String targetRole = assignment.getRole().toLowerCase(Locale.ROOT);
                JsonNode targetConfig = configuration(assignment.getConfigJson());
                String targetUnit = targetConfig.path("service_name").asText(targetConfig.path("systemd_service").asText(targetRole));
                if (targetUnit.endsWith(".service")) targetUnit = targetUnit.substring(0, targetUnit.length()-8);
                if (!targetUnit.matches("[A-Za-z0-9_][A-Za-z0-9_.@:-]{0,191}") || !units.add(targetUnit)) throw new IllegalArgumentException("Separate Kafka services must have distinct valid systemd units.");
                if (!"PLAINTEXT".equalsIgnoreCase(targetConfig.path("security_protocol").asText(clusterConfig.path("security_protocol").asText("PLAINTEXT")))) throw new IllegalArgumentException("A PLAINTEXT Kafka endpoint is required for both services.");
                String targetEndpoint = targetRole.equals("controller") ? controllerEndpoint(host, targetConfig, clusterConfig) : Objects.toString(cluster.getBootstrapServers(), "").split(",", -1)[0].trim();
                serviceTargets.add(Map.of("name",targetUnit+".service","role",targetRole,"kafka_home",path.substring(0,configAt),"health_endpoint",targetEndpoint));
            }
            parameters.put("service_name", unit.endsWith(".service") ? unit.substring(0,unit.length()-8) : unit);
            parameters.put("separate_services",write(serviceTargets));
        }
        task.setParameters(write(parameters));
        return task;
    }

    static String controllerEndpoint(Host host, JsonNode config, JsonNode clusterConfig) {
        String names = config.path("controller.listener.names").asText(clusterConfig.path("controller.listener.names").asText("CONTROLLER"));
        var controllerNames = new HashSet<>(Arrays.asList(names.toUpperCase(Locale.ROOT).split("\\s*,\\s*")));
        String listeners = config.path("listeners").asText(clusterConfig.path("listeners").asText(""));
        for (String listener : listeners.split(",")) {
            String[] parts = listener.trim().split("://", 2);
            if (parts.length != 2 || !controllerNames.contains(parts[0].toUpperCase(Locale.ROOT))) continue;
            String address = parts[1];
            int colon = address.lastIndexOf(':');
            if (colon < 0) throw new IllegalArgumentException("Invalid controller listener endpoint.");
            String bind = address.substring(0, colon);
            String port = address.substring(colon + 1);
            if (!port.matches("[0-9]{1,5}") || Integer.parseInt(port) < 1 || Integer.parseInt(port) > 65535)
                throw new IllegalArgumentException("Invalid controller listener port.");
            if (bind.isBlank() || bind.equals("0.0.0.0")) bind = "127.0.0.1";
            if (bind.equals("[::]")) bind = "[::1]";
            return bind + ":" + port;
        }
        // The deployment binds listeners to the enrolled node address, not
        // necessarily loopback. Retain this address when no listener is stored.
        String bind = Objects.toString(host.getHostIp(), "").trim();
        if (bind.isEmpty()) bind = Objects.toString(host.getHostname(), "").trim();
        if (bind.isEmpty()) throw new IllegalArgumentException("Controller host address is missing.");
        if (bind.contains(":") && !bind.startsWith("[")) bind = "[" + bind + "]";
        int port = config.path("controller_port").asInt(clusterConfig.path("controller_port").asInt(9093));
        if (port < 1 || port > 65535) throw new IllegalArgumentException("Invalid controller port.");
        return bind + ":" + port;
    }

    private Cluster cluster(UUID id) {
        if (externalJava.external(id)) return externalJava.cluster(id);
        return clusters.findById(id).filter(c -> "INTERNAL".equalsIgnoreCase(c.getOriginType())
                        && "kraft".equalsIgnoreCase(c.getMode()) && "SUCCESS".equalsIgnoreCase(c.getStatus())
                        && c.getServices() != null && !c.getServices().isEmpty())
                .orElseThrow(() -> new IllegalArgumentException("Java upgrade requires a ready, managed KRaft cluster."));
    }

    private JsonNode configuration(String value) {
        return value == null || value.isBlank() ? json.createObjectNode() : read(value, JsonNode.class);
    }

    private <T> T read(String value, Class<T> type) {
        try { return json.readValue(value, type); }
        catch (JsonProcessingException e) { throw new IllegalArgumentException("Cannot read Java upgrade configuration.", e); }
    }

    private String write(Object value) {
        try { return json.writeValueAsString(value); }
        catch (JsonProcessingException e) { throw new IllegalStateException("Cannot save Java upgrade configuration.", e); }
    }
}
