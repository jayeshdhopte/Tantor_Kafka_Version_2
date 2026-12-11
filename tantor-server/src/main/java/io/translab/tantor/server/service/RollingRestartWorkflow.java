package io.translab.tantor.server.service;

import io.translab.tantor.server.domain.Job;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/** Shared node boundary for standalone restarts and Java runtime transitions.
 * The operation owns its atomic mutation; this layer never dispatches a second restart. */
@Service
@RequiredArgsConstructor
public class RollingRestartWorkflow {
    private final RollingRestartHealthService healthService;
    private final KafkaAdminService kafkaAdminService;
    private final RollingRestartEvidenceService evidence;
    private final JobService jobService;
    @Value("${tantor.rolling-restart.health-timeout-seconds:300}") private long timeoutSeconds=300;
    @Value("${tantor.rolling-restart.health-poll-seconds:10}") private long pollSeconds=10;
    @Value("${tantor.rolling-restart.stable-samples:2}") private int stableSamples=2;
    public record Scope(UUID clusterId,int brokers,Set<String> hosts,boolean controllers,boolean singleOverride,boolean standalone) {
        public Scope { hosts=Set.copyOf(hosts); if(clusterId==null || brokers<1 || hosts.isEmpty())throw new IllegalArgumentException("Restart topology is incomplete."); }
    }
    public record Policy(long timeoutSeconds,long pollSeconds,int stableSamples) {}
    public Policy policy(){return new Policy(timeoutSeconds,pollSeconds,stableSamples);}
    public RollingRestartEvidenceService.Context begin(Job job,Scope scope) {
        var settings=new LinkedHashMap<String,Object>(healthService.policySettings());
        settings.put("operation",scope.standalone()?"ROLLING_RESTART":"JAVA_UPGRADE");
        settings.put("expectedBrokerCount",scope.brokers()); settings.put("requiredHostIds",scope.hosts().stream().sorted().toList());
        settings.put("singleHostOverride",scope.singleOverride());settings.put("healthTimeoutSeconds",timeoutSeconds);
        settings.put("healthPollSeconds",pollSeconds);settings.put("stableSamples",stableSamples);
        return evidence.begin(job,settings);
    }
    public <T> T executeNode(Scope scope,Policy policy,RollingRestartEvidenceService.Context context,UUID step,boolean resuming,boolean active,Supplier<T> operation) {
        if(active && !resuming)awaitHealth(scope,policy,context,step,"BEFORE_RESTART");
        if(!active)evidence.check(context,step,"BEFORE_RESTART","serviceStatePreserved","SKIPPED",Map.of("originallyActive",false),"Configuration-only operation: stopped services must remain stopped; live health deferred.");
        T result=operation.get();
        if(active) {
            try { awaitHealth(scope,policy,context,step,"POST_RESTART"); }
            catch(RuntimeException failure){throw new PostRestartHealthException(failure);}
        }
        return result;
    }
    public static class PostRestartHealthException extends IllegalStateException {
        public PostRestartHealthException(RuntimeException cause){super("Post-restart cluster health failed: "+cause.getMessage(),cause);}
    }
    public void assertCanStop(RollingRestartEvidenceService.Context context,UUID step,UUID cluster,Collection<Integer> brokerIds,boolean singleOverride) {
        if(singleOverride || brokerIds.isEmpty()) {
            evidence.check(context,step,"BEFORE_STOP","brokerCanStop","SKIPPED",Map.of("singleHostOverride",singleOverride),"No active broker stop or confirmed single-host interruption");return;
        }
        for(Integer id:brokerIds) {
            if(id==null)throw new IllegalStateException("Broker identity unavailable before restart.");
            try {
                healthService.assertBrokerCanStop(cluster,id);
                evidence.check(context,step,"BEFORE_STOP","brokerCanStop","PASS",Map.of("nodeId",id),null);
            } catch(RuntimeException failure) {
                evidence.check(context,step,"BEFORE_STOP","brokerCanStop","FAIL",Map.of("nodeId",id),failure.getMessage());throw failure;
            }
        }
    }
    public void awaitHealth(Scope scope, Policy policy, RollingRestartEvidenceService.Context context, UUID stepId, String phaseName) {
        UUID clusterId=scope.clusterId(); int brokers=scope.brokers(); Set<String> hosts=scope.hosts();
        boolean controllers=scope.controllers(), singleOverride=scope.singleOverride();
        long healthTimeoutSeconds=policy.timeoutSeconds(), healthPollSeconds=policy.pollSeconds(); int stableSamples=policy.stableSamples();
        UUID jobId=context.jobId();
        String reported = null;
        Instant deadline = Instant.now().plusSeconds(Math.max(1, healthTimeoutSeconds));
        int stable = 0;
        String reason = "Cluster health is not stable.";
        while (Instant.now().isBefore(deadline)) {
            var snapshot = healthService.inspect(clusterId, brokers, hosts);
            var checks=new LinkedHashMap<>(snapshot.checks());
            boolean healthy = snapshot.healthy();
            reason = snapshot.failureReason();
            if (healthy && controllers) {
                try {
                    var quorum = kafkaAdminService.getAdminClient(clusterId).describeMetadataQuorum().quorumInfo().get(15, TimeUnit.SECONDS);
                    healthy = RollingRestartQuorumHealth.healthy(quorum, singleOverride);
                    if (!healthy) reason = "Metadata quorum voters have not all caught up.";
                    checks.put("quorum",new RollingRestartEvidenceService.Check(healthy?"PASS":"FAIL",Map.of(
                            "leaderId",quorum.leaderId(),"highWatermark",quorum.highWatermark(),"voterCount",quorum.voters().size(),
                            "singleHostOverride",singleOverride,"freshnessMillis",30000,
                            "voters",quorum.voters().stream().map(v->Map.of("replicaId",v.replicaId(),"logEndOffset",v.logEndOffset(),
                                    "lastFetchTimestamp",v.lastFetchTimestamp().orElse(-1L),"lastCaughtUpTimestamp",v.lastCaughtUpTimestamp().orElse(-1L))).toList()),healthy?null:reason));
                } catch (InterruptedException e) {
                    checks.put("quorum",new RollingRestartEvidenceService.Check("ERROR",Map.of(),"Quorum inspection interrupted"));
                    evidence.sample(context,stepId,phaseName,checks);
                    Thread.currentThread().interrupt(); throw new IllegalStateException("Quorum inspection interrupted", e);
                } catch (Exception e) {
                    healthy = false; reason = "Metadata quorum inspection failed: " + e.getMessage();
                    checks.put("quorum",new RollingRestartEvidenceService.Check("ERROR",Map.of(),reason));
                }
            } else checks.put("quorum",new RollingRestartEvidenceService.Check(controllers?"UNKNOWN":"SKIPPED",Map.of(),controllers?"Base health failed; quorum not inspected":"No controller roles selected"));
            stable = healthy ? stable + 1 : 0;
            checks.put("stableSamples",new RollingRestartEvidenceService.Check(stable>=Math.max(1,stableSamples)?"PASS":"FAIL",
                    Map.of("consecutiveHealthy",stable,"required",Math.max(1,stableSamples),"aggregateHealthy",healthy),healthy?null:reason));
            evidence.sample(context,stepId,phaseName,checks);
            if (stable >= Math.max(1, stableSamples)) return;
            String phase = healthy ? "Waiting for the next stable cluster health sample." : "Waiting for cluster health: " + reason;
            if (jobId != null && !phase.equals(reported)) {
                jobService.appendLog(jobId, phase);
                if(stepId!=null && scope.standalone()) jobService.reportRollingRestartPhase(stepId, phaseName.equals("POST_RESTART")?"Service active; "+phase:phase);
                reported = phase;
            }
            try { Thread.sleep(Math.max(1, healthPollSeconds) * 1000); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new IllegalStateException("Health verification interrupted", e); }
        }
        evidence.check(context,stepId,phaseName+"_TIMEOUT","stableSamples","FAIL",Map.of("required",Math.max(1,stableSamples)),reason);
        throw new IllegalStateException("Timed out waiting for stable cluster health: " + reason);
    }

}
