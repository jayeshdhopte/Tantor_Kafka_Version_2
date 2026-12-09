package io.translab.tantor.server.service;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.translab.tantor.server.domain.*;
import io.translab.tantor.server.repository.*;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import java.time.Instant;
import java.util.*;
import java.util.regex.Pattern;

/** Sequential compensation of completed hosts. No best-effort downgrade on
 * ambiguous/in-flight failures: quorum and agent recovery evidence are mandatory. */
@Service @RequiredArgsConstructor
public class JavaUpgradeRecoveryService {
    private final JobService jobs;
    private final TaskRepository tasks;
    private final HostRepository hosts;
    private final ExternalJavaUpgradeService external;
    private final JavaUpgradeRollingPolicy rolling;
    private final AgentTaskAwaiter awaiter;
    private final JdbcTemplate jdbc;
    private final ObjectMapper json;

    record Execution(JobStep step, UUID taskId, String status, String output, String parameters, String checksum, Instant created, boolean unclaimedFailure) {
        Execution(JobStep step,UUID taskId,String status,String output,String parameters,String checksum,Instant created) {
            this(step,taskId,status,output,parameters,checksum,created,false);
        }
    }

    public void requireCapabilities(UUID cluster, List<String> selected) {
        for (String host : selected) {
            if (external.external(cluster)) external.requireCrossHostRecovery(cluster, host);
            else if (!hosts.findById(host).map(Host::getAgentVersion).orElse("").contains(".java-crossrollback.1"))
                throw new IllegalStateException("Multi-host Java upgrade requires the recovery-capable agent (.java-crossrollback.1) on " + host);
        }
    }

    boolean recovering(Job job) {
        try { return json.readTree(job.getPayload()).path("javaRecoveryStarted").asBoolean(); }
        catch (Exception ex) { throw new IllegalStateException("Cannot inspect Java recovery checkpoint", ex); }
    }

    Execution execution(JobStep step) {
        UUID taskId = step.getAgentTaskId();
        if (taskId == null) return null;
        var rows = jdbc.query("""
            SELECT status, log_output, parameters::text, checksum, created_at, false AS unclaimed_failure FROM kf_tasks WHERE id = ?
            UNION ALL SELECT status, message AS log_output, parameters::text,
            parameters::jsonb->>'checksum' AS checksum, created_at,
            (status='FAILED' AND claim_token IS NULL AND deadline<now()) AS unclaimed_failure
            FROM kf_external_kafka_tasks WHERE id = ?
            """, (rs,n) -> new Execution(step,taskId,rs.getString("status"),Objects.toString(rs.getString("log_output"),""),
                rs.getString("parameters"),rs.getString("checksum"),rs.getTimestamp("created_at").toInstant(),rs.getBoolean("unclaimed_failure")),taskId,taskId);
        if (rows.size()!=1) throw new IllegalStateException("Original Java task journal missing or ambiguous: " + taskId);
        return rows.getFirst();
    }

    static boolean marker(String output, String name, UUID task) {
        return Pattern.compile("(?m)^"+Pattern.quote(name+" "+task)+"\\r?$").matcher(output).find();
    }

    static String recoveryWork(Execution execution) {
        var match=Pattern.compile("(?m)^JAVA_CROSS_RECOVERY "+Pattern.quote(execution.taskId().toString())+" (/[^\\r\\n ]+/\\.tantor-java-stage-[A-Za-z0-9]+)\\r?$").matcher(execution.output());
        if (!match.find()) throw new IllegalStateException("Verified durable recovery receipt missing for " + execution.taskId());
        String work=match.group(1);
        if (match.find()) throw new IllegalStateException("Ambiguous Java recovery receipt");
        return work;
    }

    public void compensate(Job job, UUID cluster, List<JobStep> steps, RuntimeException original) {
        try {
            jobs.beginJavaRecovery(job.getId(), original.getMessage());
            var executions = new ArrayList<Execution>();
            for (var step : steps) {
                var e=execution(step);
                if (e==null) continue;
                if ("SUCCESS".equals(e.status())) executions.add(e);
                else if (!"FAILED".equals(e.status()) || !(e.unclaimedFailure() || marker(e.output(),"JAVA_CROSS_FAILURE_SAFE",e.taskId())))
                    throw new IllegalStateException("Host execution/recovery is not confirmed safe: "+step.getTargetId()+" ("+e.status()+"). Inspect this host before rolling back other hosts.");
            }
            // Actual dispatch order, not UI row order (leader-last can reorder rows).
            executions.sort(Comparator.comparing(Execution::created).reversed());
            JavaUpgradeRollingPolicy.Plan plan=null;
            for (var e:executions) {
                if (e.step().getStatus()==JobStepStatus.ROLLED_BACK) continue;
                if (marker(e.output(),"JAVA_CROSS_NOOP",e.taskId())) {
                    jobs.rolledBackStep(e.step().getId(),"Original operation made no Java changes; service state preserved.");continue;
                }
                String work=recoveryWork(e);
                if (plan==null) {
                    try {
                        var saved=json.readTree(jobs.getJob(job.getId()).getPayload()).get("javaRollingPlan");
                        if(saved==null)throw new IllegalStateException("Original Java rolling identity checkpoint missing.");
                        plan=json.treeToValue(saved,JavaUpgradeRollingPolicy.Plan.class);
                        if(!cluster.equals(plan.clusterId()))throw new IllegalStateException("Recovery cluster binding differs.");
                    } catch(com.fasterxml.jackson.core.JsonProcessingException ex){throw new IllegalStateException("Cannot read original rolling plan",ex);}
                }
                // An already dispatched undo may currently have Kafka stopped.
                // Await that same task before applying another live-health gate.
                if (queuedRecovery(job.getId(),e.step().getId())==null)
                    rolling.next(plan,List.of(e.step())); // Majority, mapping, identity and current health.
                UUID undo=jobs.queueJavaRecovery(job.getId(),e.step().getId(),()->enqueue(cluster,e,work));
                jobs.appendLog(job.getId(),"Restoring previous Java on "+e.step().getTargetId()+" using original task "+e.taskId()+"; recovery task "+undo);
                var result=awaiter.awaitJavaUpgrade(undo,log->jobs.appendLog(job.getId(),log));
                if (!marker(Objects.toString(result.getLogOutput(),""),"JAVA_CROSS_ROLLBACK_VERIFIED",e.taskId()))
                    throw new IllegalStateException("Recovery task did not confirm original JVM/configuration restoration.");
                rolling.awaitRecovery(plan);
                jobs.rolledBackStep(e.step().getId(),result.getLogOutput());
            }
        } catch (RuntimeException failed) {
            throw new JavaUpgradeRecoveryException(false,"Automatic Java rollback stopped; recovery requires review: "+failed.getMessage(),failed);
        }
        throw new JavaUpgradeRecoveryException(true,"Java upgrade failed; previously upgraded hosts restored and quorum verified. Original failure: "+original.getMessage(),original);
    }

    UUID queuedRecovery(UUID job,UUID step) {
        try {
            var value=json.readTree(jobs.getJob(job).getPayload()).path("javaRecoveryTasks").path(step.toString());
            return value.isTextual()?UUID.fromString(value.asText()):null;
        } catch(com.fasterxml.jackson.core.JsonProcessingException ex){throw new IllegalStateException("Cannot inspect queued Java recovery",ex);}
    }

    UUID enqueue(UUID cluster,Execution e,String work) {
        try {
            Map<String,Object> p=json.readValue(e.parameters(),new TypeReference<LinkedHashMap<String,Object>>(){});
            if (!Boolean.parseBoolean(Objects.toString(p.get("cross_host_rollback"),""))) throw new IllegalStateException("Original task did not request a durable rollback checkpoint.");
            p.put("operation","ROLLBACK");p.put("recovery_task_id",e.taskId().toString());p.put("recovery_work",work);
            if (external.external(cluster)) return external.enqueueRecovery(cluster,e.step().getTargetId(),p);
            Task task=new Task();task.setHostId(e.step().getTargetId());task.setClusterId(cluster);task.setCommand("JAVA_UPGRADE");
            task.setStatus("PENDING");task.setChecksum(e.checksum());task.setParameters(json.writeValueAsString(p));
            return tasks.saveAndFlush(task).getId();
        } catch (com.fasterxml.jackson.core.JsonProcessingException ex) {throw new IllegalStateException("Cannot read original Java recovery parameters",ex);}
    }
}
