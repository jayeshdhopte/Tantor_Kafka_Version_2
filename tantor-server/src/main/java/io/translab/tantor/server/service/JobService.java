package io.translab.tantor.server.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.translab.tantor.server.domain.*;
import io.translab.tantor.server.repository.JobRepository;
import io.translab.tantor.server.repository.JobStepRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Objects;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class JobService {
    @org.springframework.beans.factory.annotation.Autowired private ExternalBrokerAdditionGuard externalBrokerGuard;
    @org.springframework.beans.factory.annotation.Autowired private ExternalKafkaManagement externalKafka;
    @org.springframework.beans.factory.annotation.Autowired private RestartNodeDisplayService nodeDisplay;
    @org.springframework.beans.factory.annotation.Autowired private io.translab.tantor.server.repository.BrokerAdditionOperationRepository brokerAdditions;
    @org.springframework.beans.factory.annotation.Autowired private io.translab.tantor.server.repository.KafkaExpansionOperationRepository quorumExpansions;

    private final JobRepository jobRepository;
    private final JobStepRepository jobStepRepository;
    private final ObjectMapper objectMapper;
    private final io.translab.tantor.server.repository.ClusterRepository clusterRepository;
    private final io.translab.tantor.server.repository.ExternalClusterRepository externalClusterRepository;
    private final RollingRestartMappingService restartMapping;
    private final ConfigChangeMappingService configMapping;

    @Transactional
    public Job createJob(Job job, List<JobStep> steps) {
        lockAndCheck(job.getResourceKey(), job.getType(), null);
        if (job.getRequestedBy() == null || job.getRequestedBy().isBlank()) {
            job.setRequestedBy(currentRequester());
        }
        Job saved = jobRepository.saveAndFlush(job);
        for (JobStep step : steps) {
            if(nodeDisplay!=null) {
                JobStep display=nodeDisplay.externalTaskView(step);
                step.setName(display.getName());step.setPayload(display.getPayload());
            }
            step.setJob(saved);
        }
        jobStepRepository.saveAll(steps);
        if (ConfigChangeMappingService.supports(saved)) configMapping.record(saved, steps);
        refreshProgress(saved.getId());
        return saved;
    }

    @Transactional
    public Job createJob(Job job) {
        return createJob(job, List.of());
    }

    @Transactional
    public void assertClusterMutable(UUID clusterId) {
        lockAndCheck("cluster:" + clusterId, null, null);
    }

    @Transactional
    public void assertBrokerAdditionOwnsCluster(UUID clusterId, UUID jobId) {
        Job owner=getJob(jobId);
        if(owner.getType()!=JobType.BROKER_ADDITION || !Objects.equals(owner.getResourceKey(),"cluster:"+clusterId)
                || owner.getStatus()!=JobStatus.IN_PROGRESS) throw new ClusterOperationConflictException("Executing broker operation ownership is required.");
        lockAndCheck(owner.getResourceKey(),JobType.BROKER_ADDITION,jobId);
    }

    static boolean isExternalAddNode(JobType type){return type==JobType.EXTERNAL_BROKER_ADDITION||type==JobType.EXTERNAL_CONTROLLER_ADDITION;}

    @Transactional
    public void assertExternalBrokerAdditionOwnsCluster(UUID clusterId, UUID jobId) {
        Job owner=getJob(jobId);
        if(!isExternalAddNode(owner.getType()) || !Objects.equals(owner.getResourceKey(),"cluster:"+clusterId) || owner.getStatus()!=JobStatus.IN_PROGRESS)
            throw new IllegalStateException("Executing external broker operation ownership is required.");
        lockAndCheck(owner.getResourceKey(),owner.getType(),jobId);
    }

    @Transactional
    public void assertQuorumExpansionOwnsCluster(UUID clusterId,UUID jobId) {
        Job owner=getJob(jobId);
        if(owner.getType()!=JobType.QUORUM_EXPANSION||!Objects.equals(owner.getResourceKey(),"cluster:"+clusterId)||owner.getStatus()!=JobStatus.IN_PROGRESS)
            throw new ClusterOperationConflictException("Executing quorum expansion ownership is required.");
        lockAndCheck(owner.getResourceKey(),JobType.QUORUM_EXPANSION,jobId);
    }

    @Transactional
    public void assertClusterDeletionAllowed(UUID clusterId) {
        lockAndCheck("cluster:" + clusterId, JobType.CLUSTER_DELETION, null);
    }

    private void lockAndCheck(String resource, JobType incoming, UUID excluded) {
        if (resource == null || !resource.startsWith("cluster:")) return;
        UUID clusterId = UUID.fromString(resource.substring("cluster:".length()));
        if (clusterRepository.findForServiceUpdate(clusterId).isEmpty())
            externalClusterRepository.findForServiceUpdate(clusterId);
        if(externalBrokerGuard!=null)externalBrokerGuard.assertMutable(clusterId,excluded);
        if(brokerAdditions!=null) for(var operation:brokerAdditions.findReservedForCluster(clusterId))
            if(!Objects.equals(operation.getJobId(),excluded))
                throw new ClusterOperationConflictException("Broker addition "+operation.getJobId()+" retains this cluster reservation. Reconcile/resume it before another mutation.");
        if(quorumExpansions!=null) for(var operation:quorumExpansions.findReservedForCluster(clusterId))
            if(!Objects.equals(operation.getJobId(),excluded))
                throw new ClusterOperationConflictException("Quorum expansion "+operation.getJobId()+" retains this cluster reservation. Reconcile/resume the same operation before another mutation.");
        var active = new java.util.ArrayList<>(jobRepository.findByResourceKeyAndStatusIn(resource,
                List.of(JobStatus.PENDING, JobStatus.IN_PROGRESS, JobStatus.ROLLBACK_PENDING, JobStatus.ROLLING_BACK)));
        for (Job recovery : jobRepository.findByResourceKeyAndStatusIn(resource, List.of(JobStatus.ROLLBACK_FAILED))) {
            if (recovery.getType()==JobType.JAVA_UPGRADE && !Objects.equals(recovery.getId(),excluded))
                throw new ClusterOperationConflictException("Java rollback requires review for job "+recovery.getId()+". Reconcile the recovery before another cluster mutation.");
        }
        // Older external service jobs used a separate key; keep them in the same operation lock.
        active.addAll(jobRepository.findByResourceKeyAndStatusIn("external-services:" + clusterId,
                List.of(JobStatus.PENDING, JobStatus.IN_PROGRESS, JobStatus.ROLLBACK_PENDING, JobStatus.ROLLING_BACK)));
        var outstanding = jobRepository.findWithUnfinishedRestartTasks().stream()
                .filter(job -> resource.equals(job.getResourceKey()) && !Objects.equals(job.getId(), excluded)).findFirst();
        if (outstanding.isPresent()) throw new ClusterOperationConflictException("An agent task is still pending or running for job " + outstanding.get().getId() + ". Resume that job before another cluster operation.");
        for (Job other : active) {
            if (!other.getId().equals(excluded) && (incoming == JobType.JAVA_UPGRADE
                    || other.getType() == JobType.JAVA_UPGRADE || isExternalAddNode(incoming) || isExternalAddNode(other.getType()) || incoming == JobType.QUORUM_EXPANSION || other.getType()==JobType.QUORUM_EXPANSION || incoming == JobType.BROKER_ADDITION || other.getType()==JobType.BROKER_ADDITION || incoming == JobType.ROLLING_RESTART
                    || incoming == JobType.EXTERNAL_SERVICES || incoming == JobType.ROLLING_CONFIG_UPDATE
                    || incoming == JobType.CONFIG_CHANGE || incoming == JobType.TARGETED_CONFIG_CHANGE
                    || other.getType() == JobType.ROLLING_RESTART
                    || other.getType() == JobType.EXTERNAL_SERVICES || other.getType() == JobType.ROLLING_CONFIG_UPDATE
                    || other.getType() == JobType.CONFIG_CHANGE || other.getType() == JobType.TARGETED_CONFIG_CHANGE
                    || incoming == JobType.CLUSTER_DELETION || other.getType() == JobType.CLUSTER_DELETION
                    || other.getType() == JobType.DEPLOYMENT))
                throw new ClusterOperationConflictException("Another operation is active on this cluster. Wait for job " + other.getId() + " to finish.");
        }
    }

    public Job getJob(UUID id) {
        Job job = jobRepository.findById(id)
                .orElseThrow(() -> new RuntimeException("Job not found: " + id));
        job.setConfigRecoveryBlockedReason(List.of(JobStatus.FAILED, JobStatus.PARTIAL_SUCCESS, JobStatus.ROLLBACK_FAILED)
                .contains(job.getStatus()) ? configRecoveryBlockedReason(job) : null);
        return job;
    }

    private String configRecoveryBlockedReason(Job job) {
        if (job.getType() != JobType.TARGETED_CONFIG_CHANGE && job.getType() != JobType.CONFIG_CHANGE) return null;
        return jobRepository.findNewerAppliedConfiguration(job.getId())
                .map(newer -> "A newer configuration job " + newer.getId()
                        + " has applied changes on this cluster. Retry and rollback of this older change are disabled. "
                        + "Refresh the current configuration and submit a new reviewed change.")
                .orElse(null);
    }

    /** Rechecked when queued recovery executes, before any host or Kafka mutation. */
    public void assertConfigRecoveryCurrent(Job job) {
        String reason = configRecoveryBlockedReason(job);
        if (reason != null) throw new ClusterOperationConflictException(reason);
    }

    public List<Job> getAllJobs() {
        return jobRepository.findAllByOrderByCreatedAtDesc();
    }

    public Optional<Job> getClusterDeploymentJob(UUID clusterId) {
        var active = jobRepository.findByResourceKeyAndStatusIn("cluster:" + clusterId,
                List.of(JobStatus.PENDING, JobStatus.IN_PROGRESS, JobStatus.ROLLBACK_PENDING, JobStatus.ROLLING_BACK))
                .stream().filter(job -> job.getType() == JobType.DEPLOYMENT && !isServiceAddition(job)).findFirst();
        return active.isPresent() ? active : jobRepository
                .findFirstByResourceKeyAndTypeOrderByCreatedAtDesc("cluster:" + clusterId, JobType.DEPLOYMENT)
                .filter(job -> !isServiceAddition(job));
    }

    public boolean ownsDeploymentTask(Task task) {
        // Late callbacks must not undo the result of their parent deployment job.
        if (task.getId() != null && jobStepRepository.existsByAgentTaskIdAndJob_Type(task.getId(), JobType.DEPLOYMENT)) return true;
        // A fast agent can report before its task ID has been attached to the step.
        return task.getClusterId() != null && getClusterDeploymentJob(task.getClusterId())
                .map(job -> List.of(JobStatus.PENDING, JobStatus.IN_PROGRESS, JobStatus.ROLLBACK_PENDING, JobStatus.ROLLING_BACK)
                        .contains(job.getStatus())).orElse(false);
    }

    public List<Map<String, String>> getActiveClusterJobs() {
        Map<UUID, Job> active = new java.util.LinkedHashMap<>();
        java.util.stream.Stream.of(JobStatus.PENDING, JobStatus.IN_PROGRESS, JobStatus.ROLLBACK_PENDING, JobStatus.ROLLING_BACK)
                .flatMap(status -> jobRepository.findByStatus(status).stream()).forEach(job -> active.put(job.getId(), job));
        jobRepository.findWithUnfinishedRestartTasks().forEach(job -> active.putIfAbsent(job.getId(), job));
        if(brokerAdditions!=null) brokerAdditions.findAllReserved().forEach(op->jobRepository.findById(op.getJobId()).ifPresent(job->active.putIfAbsent(job.getId(),job)));
        if(quorumExpansions!=null) quorumExpansions.findAllReserved().forEach(op->jobRepository.findById(op.getJobId()).ifPresent(job->active.putIfAbsent(job.getId(),job)));
        if(externalBrokerGuard!=null)externalBrokerGuard.jobs().forEach(id->jobRepository.findById(id).ifPresent(job->active.putIfAbsent(id,job)));
        return active.values().stream().filter(job -> job.getResourceKey() != null &&
                        (job.getResourceKey().startsWith("cluster:") || job.getResourceKey().startsWith("external-services:")))
                .map(job -> Map.of("id", job.getId().toString(),
                        "clusterId", job.getResourceKey().substring(job.getResourceKey().indexOf(':') + 1),
                        "type", job.getType().name(), "status", isTerminal(job.getStatus()) ? retainsAddNodeOwnership(job)?"RECOVERY_REQUIRED":"WAITING_AGENT" : job.getStatus().name(),
                        "operation", job.getType() == JobType.DEPLOYMENT && isServiceAddition(job) ? "ADD_SERVICE" : job.getType().name(),
                        "progress", isTerminal(job.getStatus()) ? retainsAddNodeOwnership(job)?"{\"message\":\"Add Node reservation retained. Reconcile/resume the same operation or cancel before candidate changes.\"}":"{\"message\":\"Waiting for the previous agent task to finish.\"}"
                                : job.getProgress() == null ? "{}" : job.getProgress())).toList();
    }

    private boolean isServiceAddition(Job job) {
        try {
            return objectMapper.readTree(job.getPayload()).path("servicesOnly").asBoolean(false);
        } catch (Exception ignored) {
            return false;
        }
    }
    private boolean retainsAddNodeOwnership(Job job){return isExternalAddNode(job.getType())||job.getType()==JobType.BROKER_ADDITION||job.getType()==JobType.QUORUM_EXPANSION;}

    public List<JobStep> getSteps(UUID jobId) {
        return jobStepRepository.findByJobIdOrderByStepOrderAsc(jobId);
    }

    @Transactional
    public Optional<ClaimedJob> claimNextJob() {
        Optional<Job> normal = jobRepository.findByStatusOrderByCreatedAtAsc(JobStatus.PENDING).stream()
                .filter(job -> !resourceBusy(job)).findFirst();
        if (normal.isPresent()) {
            Job job = normal.get();
            job.setStatus(JobStatus.IN_PROGRESS);
            job.setStartTime(Instant.now());
            job.setEndTime(null);
            jobRepository.save(job);
            syncRollingRestart(job, null, "ROLLING_RESTART_STARTED");
            return Optional.of(new ClaimedJob(job.getId(), false));
        }

        Optional<Job> rollback = jobRepository.findByStatusOrderByCreatedAtAsc(JobStatus.ROLLBACK_PENDING).stream()
                .filter(job -> !resourceBusy(job)).findFirst();
        if (rollback.isPresent()) {
            Job job = rollback.get();
            job.setStatus(JobStatus.ROLLING_BACK);
            job.setEndTime(null);
            jobRepository.save(job);
            if (ConfigChangeMappingService.supports(job)) configMapping.status(job);
            return Optional.of(new ClaimedJob(job.getId(), true));
        }
        return Optional.empty();
    }

    private boolean resourceBusy(Job job) {
        return job.getResourceKey() != null && !job.getResourceKey().isBlank()
                && !jobRepository.findByResourceKeyAndStatusIn(job.getResourceKey(),
                List.of(JobStatus.IN_PROGRESS, JobStatus.ROLLING_BACK)).isEmpty();
    }

    @Transactional
    public Job updateJobStatus(UUID id, JobStatus status) {
        Job job = getJob(id);
        job.setStatus(status);
        if (status == JobStatus.IN_PROGRESS && job.getStartTime() == null) {
            job.setStartTime(Instant.now());
        }
        if (isTerminal(status)) {
            job.setEndTime(Instant.now());
        }
        Job saved = jobRepository.save(job);
        syncRollingRestart(job, null, status == JobStatus.SUCCESS ? "ROLLING_RESTART_COMPLETED" : "ROLLING_RESTART_" + status.name());
        return saved;
    }

    @Transactional
    public boolean finishExternalBrokerAttempt(UUID id, Integer attempt, JobStatus status, String message) {
        Job job = jobRepository.findForUpdateById(id).orElseThrow();
        if (!isExternalAddNode(job.getType()))
            throw new IllegalStateException("External broker attempt required.");
        if (job.getStatus() == JobStatus.SUCCESS || !java.util.Objects.equals(attempt, job.getRetryCount()))
            return false;
        if (status != JobStatus.FAILED && status != JobStatus.PARTIAL_SUCCESS)
            throw new IllegalStateException("Only verified publication may complete an external broker job.");
        job.setStatus(status);
        job.setEndTime(Instant.now());
        job.setLogs((job.getLogs() == null ? "" : job.getLogs()) + "[" + Instant.now() + "] " + message + "\n");
        jobRepository.save(job);
        return true;
    }

    @Transactional
    public void appendLog(UUID id, String logLine) {
        Job job = getJob(id);
        String currentLogs = job.getLogs() == null ? "" : job.getLogs();
        job.setLogs(currentLogs + "[" + Instant.now() + "] " + logLine + "\n");
        jobRepository.save(job);
    }

    @Transactional
    public void reportRollingRestartPhase(UUID stepId, String message) {
        JobStep step = getStep(stepId);
        if (step.getJob().getType() != JobType.ROLLING_RESTART || step.getStatus() != JobStepStatus.IN_PROGRESS)
            throw new IllegalStateException("Restart phase requires an active rolling restart step.");
        step.setLogs(message);
        jobStepRepository.save(step);
    }

    @Transactional
    public JobStep startStep(UUID stepId) {
        JobStep step = getStep(stepId);
        step.setStatus(JobStepStatus.IN_PROGRESS);
        step.setStartTime(Instant.now());
        step.setEndTime(null);
        JobStep saved = jobStepRepository.save(step);
        if (ConfigChangeMappingService.supports(step.getJob())) configMapping.step(step);
        refreshProgress(step.getJob().getId());
        return saved;
    }

    @Transactional
    public void attachAgentTask(UUID stepId, UUID taskId) {
        JobStep step = getStep(stepId);
        bindKafkaTask(step, taskId);
        jobStepRepository.save(step);
    }

    private void bindKafkaTask(JobStep step, UUID taskId) {
        if (externalKafka != null && externalKafka.task(taskId)) {
            step.setAgentTaskId(null);
            step.setExternalKafkaTaskId(taskId);
        } else {
            step.setExternalKafkaTaskId(null);
            step.setAgentTaskId(taskId);
        }
    }

    @Transactional
    public void recordExternalDiscoveryTask(UUID stepId, UUID taskId) {
        JobStep step = getStep(stepId);
        try {
            Map<String, Object> payload = step.getPayload() == null || step.getPayload().isBlank()
                    ? new java.util.LinkedHashMap<>()
                    : new java.util.LinkedHashMap<>(objectMapper.readValue(step.getPayload(), new com.fasterxml.jackson.core.type.TypeReference<Map<String, Object>>() {}));
            payload.put("externalDiscoveryTaskId", taskId.toString());
            step.setPayload(objectMapper.writeValueAsString(payload));
            jobStepRepository.save(step);
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new IllegalStateException("Cannot record external discovery task", e);
        }
    }

    @Transactional
    public void attachExternalServiceTask(UUID stepId, UUID taskId) {
        JobStep step = getStep(stepId);
        step.setExternalServiceTaskId(taskId);
        jobStepRepository.save(step);
    }

    /** Immutable per-job recovery state; never replace it on Retry / Resume. */
    @Transactional
    public void checkpointConfigChange(UUID stepId, Map<String, Object> checkpoint) {
        JobStep step = getStep(stepId);
        Map<String, Object> payload = configPayload(step);
        payload.putIfAbsent("recoveryCheckpoint", checkpoint);
        saveConfigPayload(step, payload);
    }

    @Transactional
    public UUID queueConfigMutation(UUID stepId, boolean rollback, java.util.function.Supplier<UUID> enqueue) {
        assertMutationOwner(stepId, rollback);
        JobStep step = getStep(stepId);
        Map<String, Object> payload = configPayload(step);
        if (!payload.containsKey("recoveryCheckpoint")) throw new IllegalStateException("Configuration recovery checkpoint is missing.");
        UUID task = enqueue.get(); // Task and its job binding commit together.
        payload.put(rollback ? "recoveryTaskId" : "configMutationTaskId", task.toString());
        if (!rollback) payload.put("configMutationStarted", true);
        bindKafkaTask(step, task);
        saveConfigPayload(step, payload);
        return task;
    }

    @Transactional
    public void markConfigMutation(UUID stepId) {
        assertMutationOwner(stepId, false);
        JobStep step = getStep(stepId);
        Map<String, Object> payload = configPayload(step);
        if (!payload.containsKey("recoveryCheckpoint")) throw new IllegalStateException("Configuration recovery checkpoint is missing.");
        payload.put("configMutationStarted", true);
        saveConfigPayload(step, payload);
    }

    /** Check the persisted owner at the mutation boundary, including superseded configuration recovery. */
    @Transactional
    public void assertMutationOwner(UUID stepId, boolean rollback) {
        JobStep step=getStep(stepId);
        Job owner=jobRepository.findForUpdateById(step.getJob().getId())
                .orElseThrow(()->new ClusterOperationConflictException("Operation owner no longer exists."));
        JobStatus expected=rollback?JobStatus.ROLLING_BACK:JobStatus.IN_PROGRESS;
        if(owner.getStatus()!=expected) throw new ClusterOperationConflictException("Operation no longer owns an executing cluster mutation; refresh its job status.");
        lockAndCheck(owner.getResourceKey(),owner.getType(),owner.getId());
        assertConfigRecoveryCurrent(owner);
    }

    private Map<String, Object> configPayload(JobStep step) {
        if (step.getJob().getType() != JobType.TARGETED_CONFIG_CHANGE && step.getJob().getType() != JobType.CONFIG_CHANGE) throw new IllegalArgumentException("Configuration job required.");
        try { return objectMapper.readValue(step.getPayload(), new com.fasterxml.jackson.core.type.TypeReference<java.util.LinkedHashMap<String, Object>>() {}); }
        catch (Exception e) { throw new IllegalStateException("Invalid configuration recovery payload", e); }
    }

    private void saveConfigPayload(JobStep step, Map<String, Object> payload) {
        try { step.setPayload(objectMapper.writeValueAsString(payload)); jobStepRepository.saveAndFlush(step); configMapping.step(step); }
        catch (com.fasterxml.jackson.core.JsonProcessingException e) { throw new IllegalStateException("Cannot persist configuration recovery state", e); }
    }

    @Transactional
    public void recordRollingRestartBaseline(UUID stepId, UUID taskId, Map<String, Object> baseline) {
        JobStep step = getStep(stepId);
        if (step.getJob().getType() != JobType.ROLLING_RESTART)
            throw new IllegalArgumentException("Service baseline is only valid for rolling restart jobs.");
        try {
            Map<String, Object> payload = objectMapper.readValue(step.getPayload(), new com.fasterxml.jackson.core.type.TypeReference<>() {});
            payload.put("baselineAgentTaskId", taskId.toString());
            payload.put("baselineServiceState", new java.util.LinkedHashMap<>(baseline));
            step.setPayload(objectMapper.writeValueAsString(payload));
            jobStepRepository.save(step);
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new IllegalArgumentException("Cannot persist Kafka service baseline", e);
        }
    }

    @Transactional
    public void recordJavaRestartBaseline(UUID stepId, List<Map<String,Object>> states) {
        JobStep step=getStep(stepId);
        if(step.getJob().getType()!=JobType.JAVA_UPGRADE || states.isEmpty())
            throw new IllegalArgumentException("Java restart baseline requires a Java upgrade step and verified service states.");
        try {
            Map<String,Object> payload=objectMapper.readValue(step.getPayload(),new com.fasterxml.jackson.core.type.TypeReference<>(){});
            payload.put("javaRestartBaseline",states);
            step.setPayload(objectMapper.writeValueAsString(payload));
            jobStepRepository.save(step);
        } catch(com.fasterxml.jackson.core.JsonProcessingException failure) {
            throw new IllegalArgumentException("Cannot persist Java restart baseline",failure);
        }
    }

    @Transactional
    public void completeStep(UUID stepId, String output) {
        finishStep(stepId, JobStepStatus.SUCCESS, output);
    }

    @Transactional
    public void failStep(UUID stepId, String output) {
        finishStep(stepId, JobStepStatus.FAILED, output);
    }

    @Transactional
    public void awaitJavaVerification(UUID stepId, String output) {
        if (getStep(stepId).getJob().getType() != JobType.JAVA_UPGRADE)
            throw new IllegalArgumentException("Pending Java verification requires a Java upgrade step.");
        finishStep(stepId, JobStepStatus.PENDING_VERIFICATION, output);
    }

    @Transactional
    public void rolledBackStep(UUID stepId, String output) {
        finishStep(stepId, JobStepStatus.ROLLED_BACK, output);
    }

    /** Java compensation is checkpointed before dispatch; backend recovery must
     * resume the same tasks, not start another upgrade or restore twice. */
    @Transactional
    public void beginJavaRecovery(UUID jobId, String reason) {
        Job job = jobRepository.findForUpdateById(jobId).orElseThrow();
        if (job.getType() != JobType.JAVA_UPGRADE || job.getStatus() != JobStatus.IN_PROGRESS)
            throw new IllegalStateException("Executing Java upgrade ownership is required.");
        try {
            var payload = (com.fasterxml.jackson.databind.node.ObjectNode) objectMapper.readTree(job.getPayload());
            payload.put("javaRecoveryStarted", true);
            if (!payload.has("javaRecoveryReason")) payload.put("javaRecoveryReason", reason);
            job.setPayload(objectMapper.writeValueAsString(payload));
            jobRepository.saveAndFlush(job);
        } catch (com.fasterxml.jackson.core.JsonProcessingException ex) { throw new IllegalStateException("Cannot persist Java recovery", ex); }
    }

    @Transactional
    public void checkpointJavaPlan(UUID jobId, JavaUpgradeRollingPolicy.Plan plan) {
        Job job=jobRepository.findForUpdateById(jobId).orElseThrow();
        if(job.getType()!=JobType.JAVA_UPGRADE || job.getStatus()!=JobStatus.IN_PROGRESS)
            throw new IllegalStateException("Executing Java upgrade ownership is required.");
        try {
            var payload=(com.fasterxml.jackson.databind.node.ObjectNode)objectMapper.readTree(job.getPayload());
            var value=objectMapper.valueToTree(plan);
            if(payload.has("javaRollingPlan") && !payload.get("javaRollingPlan").equals(value))
                throw new IllegalStateException("Java rolling cluster identity or controller mapping changed since checkpoint.");
            payload.set("javaRollingPlan",value);
            job.setPayload(objectMapper.writeValueAsString(payload));jobRepository.saveAndFlush(job);
        } catch(com.fasterxml.jackson.core.JsonProcessingException ex){throw new IllegalStateException("Cannot persist Java rolling plan",ex);}
    }

    @Transactional
    public UUID queueJavaRecovery(UUID jobId, UUID stepId, java.util.function.Supplier<UUID> enqueue) {
        Job job = jobRepository.findForUpdateById(jobId).orElseThrow();
        JobStep step = getStep(stepId);
        if (job.getType() != JobType.JAVA_UPGRADE || job.getStatus() != JobStatus.IN_PROGRESS
                || !jobId.equals(step.getJob().getId()))
            throw new IllegalStateException("Executing Java recovery ownership is required.");
        try {
            var payload = (com.fasterxml.jackson.databind.node.ObjectNode) objectMapper.readTree(job.getPayload());
            if (!payload.path("javaRecoveryStarted").asBoolean()) throw new IllegalStateException("Java recovery checkpoint missing.");
            var queued = payload.withObject("/javaRecoveryTasks");
            if (queued.has(stepId.toString())) return UUID.fromString(queued.get(stepId.toString()).asText());
            UUID taskId = enqueue.get();
            queued.put(stepId.toString(), taskId.toString());
            job.setPayload(objectMapper.writeValueAsString(payload));
            jobRepository.saveAndFlush(job);
            return taskId;
        } catch (com.fasterxml.jackson.core.JsonProcessingException ex) { throw new IllegalStateException("Cannot persist Java recovery task", ex); }
    }

    @Transactional
    public void rollbackFailedStep(UUID stepId, String output) {
        finishStep(stepId, JobStepStatus.ROLLBACK_FAILED, output);
    }

    @Transactional
    public void appendStepLog(UUID stepId, String output) {
        if (output == null || output.isBlank()) return;
        JobStep step = getStep(stepId);
        String current = step.getLogs() == null ? "" : step.getLogs();
        step.setLogs(current + "[" + Instant.now() + "] " + output + "\n");
        jobStepRepository.save(step);
        if (ConfigChangeMappingService.supports(step.getJob())) configMapping.step(step);
    }

    @Transactional
    public Job retryJob(UUID id) {return retryOwnedJob(id,false);}

    @Transactional
    public Job retryExternalBrokerJob(UUID id) {return retryOwnedJob(id,true);}

    private Job retryOwnedJob(UUID id,boolean externalOwner) {
        Job job = jobRepository.findForUpdateById(id).orElseThrow(() -> new IllegalArgumentException("Job not found: " + id));
        if(isExternalAddNode(job.getType())&&!externalOwner)throw new IllegalStateException("Resume the owned external Add Node operation so candidate state is reconciled first.");
        if(externalOwner&&!isExternalAddNode(job.getType()))throw new IllegalStateException("External broker job required.");
        if (job.getType() == JobType.QUORUM_EXPANSION) {
            var operation = quorumExpansions.findByJobId(id).orElseThrow(() -> new IllegalStateException("Expansion operation ownership is missing."));
            if (operation.getState() == KafkaExpansionState.CANCELLED_SAFE)
                throw new IllegalStateException("This expansion was safely cancelled. Run a new readiness review.");
        }
        if (job.getType() == JobType.JAVA_UPGRADE) {
            throw new IllegalStateException("Verify the host and Kafka state before submitting a new Java upgrade job.");
        }
        if (job.getStatus() != JobStatus.FAILED
                && job.getStatus() != JobStatus.PARTIAL_SUCCESS
                && job.getStatus() != JobStatus.ROLLBACK_FAILED) {
            throw new RuntimeException("Only failed or partially successful jobs can be retried.");
        }

        lockAndCheck(job.getResourceKey(), job.getType(), id);
        assertConfigRecoveryCurrent(job);
        boolean retryRollback = job.getStatus() == JobStatus.ROLLBACK_FAILED;
        if (!retryRollback) {
            for (JobStep step : getSteps(id)) {
                if (step.getStatus() != JobStepStatus.SUCCESS) {
                    step.setStatus(JobStepStatus.PENDING);
                    if (job.getType() != JobType.ROLLING_RESTART && job.getType() != JobType.CLUSTER_DELETION && !retainsAddNodeOwnership(job)) {step.setAgentTaskId(null);step.setExternalKafkaTaskId(null);}
                    if (job.getType() != JobType.CLUSTER_DELETION) step.setExternalServiceTaskId(null);
                    step.setStartTime(null);
                    step.setEndTime(null);
                    step.setRetryCount(step.getRetryCount() + 1);
                    jobStepRepository.save(step);
                    if (ConfigChangeMappingService.supports(job)) configMapping.step(step);
                }
            }
        }

        job.setStatus(retryRollback ? JobStatus.ROLLBACK_PENDING : JobStatus.PENDING);
        job.setRetryCount(job.getRetryCount() + 1);
        job.setEndTime(null);
        appendLog(id, retryRollback ? "Rollback retry requested." : "Retry requested; completed steps will be preserved.");
        refreshProgress(id);
        Job saved = jobRepository.save(job);
        syncRollingRestart(job, currentRequester(), "ROLLING_RESTART_RETRY_REQUESTED");
        return saved;
    }

    @Transactional
    public Job requestRollback(UUID id) {
        Job job = jobRepository.findForUpdateById(id).orElseThrow(() -> new IllegalArgumentException("Job not found: " + id));
        lockAndCheck(job.getResourceKey(), job.getType(), id);
        if (job.getType() == JobType.ROLLING_RESTART || !Boolean.TRUE.equals(job.getRollbackSupported())) {
            throw new RuntimeException("Rollback is not supported for this job type.");
        }
        if (job.getStatus() != JobStatus.SUCCESS
                && job.getStatus() != JobStatus.FAILED
                && job.getStatus() != JobStatus.PARTIAL_SUCCESS) {
            throw new RuntimeException("Rollback can only be requested for a completed or failed job.");
        }
        if ((job.getType() == JobType.TARGETED_CONFIG_CHANGE || job.getType() == JobType.CONFIG_CHANGE) && job.getStatus() == JobStatus.SUCCESS)
            throw new IllegalArgumentException("Use configuration version restore for a successful change.");
        assertConfigRecoveryCurrent(job);
        job.setStatus(JobStatus.ROLLBACK_PENDING);
        job.setEndTime(null);
        appendLog(id, "Rollback requested by " + currentRequester() + "; restoring this job's pre-change checkpoint.");
        if (ConfigChangeMappingService.supports(job)) configMapping.status(job);
        return jobRepository.save(job);
    }

    @Transactional
    public void refreshProgress(UUID jobId) {
        List<JobStep> steps = getSteps(jobId);
        long completed = steps.stream().filter(step -> step.getStatus() == JobStepStatus.SUCCESS
                || step.getStatus() == JobStepStatus.ROLLED_BACK
                || step.getStatus() == JobStepStatus.SKIPPED).count();
        String message = steps.stream()
                .filter(step -> step.getStatus() == JobStepStatus.IN_PROGRESS)
                .map(JobStep::getName)
                .findFirst()
                .orElse(steps.stream().anyMatch(step -> step.getStatus() == JobStepStatus.PENDING_VERIFICATION)
                        ? "Awaiting approved Kafka start and Java runtime/health verification."
                        : completed == steps.size() && !steps.isEmpty() ? "All steps completed." : "Waiting for execution.");
        try {
            Job job = getJob(jobId);
            Map<String,Object> progress = new java.util.LinkedHashMap<>(Map.of(
                    "currentStep", completed,
                    "totalSteps", steps.size(),
                    "message", message
            ));
            if(job.getType()==JobType.JAVA_UPGRADE)
                progress.put("verificationPending",steps.stream().anyMatch(step -> step.getStatus() == JobStepStatus.PENDING_VERIFICATION));
            job.setProgress(objectMapper.writeValueAsString(progress));
            jobRepository.save(job);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to update job progress", e);
        }
    }

    public boolean hasSuccessfulSteps(UUID jobId) {
        return getSteps(jobId).stream().anyMatch(step -> step.getStatus() == JobStepStatus.SUCCESS);
    }

    @Transactional
    public void recoverInterruptedJobs() {
        for (Job job : jobRepository.findByStatus(JobStatus.IN_PROGRESS)) {
            job.setStatus(JobStatus.PENDING);
            job.setEndTime(null);
            jobRepository.save(job);
            syncRollingRestart(job, null, "ROLLING_RESTART_RECOVERED");
            appendLog(job.getId(), "Backend restarted; job returned to the durable execution queue.");
        }
        for (Job job : jobRepository.findByStatus(JobStatus.ROLLING_BACK)) {
            job.setStatus(JobStatus.ROLLBACK_PENDING);
            job.setEndTime(null);
            jobRepository.save(job);
            if (ConfigChangeMappingService.supports(job)) configMapping.status(job);
            appendLog(job.getId(), "Backend restarted; rollback returned to the durable execution queue.");
        }
        for (JobStep step : jobStepRepository.findAll()) {
            if (step.getStatus() == JobStepStatus.IN_PROGRESS && step.getAgentTaskId() == null) {
                step.setStatus(JobStepStatus.PENDING);
                jobStepRepository.save(step);
                if (ConfigChangeMappingService.supports(step.getJob())) configMapping.step(step);
            }
        }
    }

    private void finishStep(UUID stepId, JobStepStatus status, String output) {
        JobStep step = getStep(stepId);
        step.setStatus(status);
        step.setEndTime(Instant.now());
        if (output != null && !output.isBlank()) {
            String current = step.getLogs() == null ? "" : step.getLogs();
            step.setLogs(current + output + (output.endsWith("\n") ? "" : "\n"));
        }
        jobStepRepository.save(step);
        if (ConfigChangeMappingService.supports(step.getJob())) configMapping.step(step);
        refreshProgress(step.getJob().getId());
    }

    private JobStep getStep(UUID stepId) {
        return jobStepRepository.findById(stepId)
                .orElseThrow(() -> new RuntimeException("Job step not found: " + stepId));
    }

    private void syncRollingRestart(Job job, String actor, String action) {
        if (job.getType() == JobType.ROLLING_RESTART) restartMapping.synchronizeStatus(job, actor, action);
        if (ConfigChangeMappingService.supports(job)) configMapping.status(job);
    }

    @Transactional
    public void recordConfigVerification(UUID stepId, String key, Object value, String source) {
        configMapping.verified(getStep(stepId), key, value, source);
    }

    @Transactional
    public void recordConfigHealth(UUID stepId, String phase, RollingRestartHealthService.HealthSnapshot snapshot) {
        recordConfigHealth(getStep(stepId), phase, snapshot);
    }

    @Transactional
    public void recordConfigExecutionHealth(UUID stepId, RollingRestartHealthService.HealthSnapshot snapshot) {
        // Worker steps are detached. Resolve their parent status while this transaction is open.
        JobStep step = getStep(stepId);
        String phase = step.getJob().getStatus() == JobStatus.ROLLING_BACK ? "ROLLBACK" : "EXECUTION";
        recordConfigHealth(step, phase, snapshot);
    }

    private void recordConfigHealth(JobStep step, String phase, RollingRestartHealthService.HealthSnapshot snapshot) {
        Map<String,Object> metrics = objectMapper.convertValue(snapshot, new com.fasterxml.jackson.core.type.TypeReference<Map<String,Object>>() {});
        configMapping.health(step.getJob(), step, phase, metrics, snapshot.healthy(), snapshot.healthy()?null:snapshot.failureReason());
    }

    @Transactional
    public void recordConfigPlanHealth(UUID jobId, Map<String,Object> plan) {
        Map<String,Object> metrics = new java.util.LinkedHashMap<>();metrics.put("healthy",plan.get("healthy"));metrics.put("failures",plan.get("healthFailures"));
        configMapping.health(getJob(jobId), null, "PREVIEW", metrics,
                Boolean.TRUE.equals(plan.get("healthy")), null);
    }

    @Transactional
    public void recordConfigBackup(UUID stepId, Map<String,Object> metadata, Map<String,Object> previous, String output) {
        configMapping.backup(getStep(stepId), metadata, previous, output);
    }

    @Transactional
    public void recordConfigTargetVerification(UUID stepId, Map<String,Object> target, String key, Object value, String source) {
        configMapping.verifiedTarget(getStep(stepId), target, key, value, source);
    }

    private String currentRequester() {
        return io.translab.tantor.server.security.SecurityUtils.getCurrentUsername();
    }

    private boolean isTerminal(JobStatus status) {
        return status == JobStatus.SUCCESS
                || status == JobStatus.FAILED
                || status == JobStatus.PARTIAL_SUCCESS
                || status == JobStatus.ROLLED_BACK
                || status == JobStatus.ROLLBACK_FAILED;
    }

    public record ClaimedJob(UUID jobId, boolean rollback) {}
}
