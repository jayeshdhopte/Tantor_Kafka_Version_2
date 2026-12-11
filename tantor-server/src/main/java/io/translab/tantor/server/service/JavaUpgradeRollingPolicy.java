package io.translab.tantor.server.service;

import io.translab.tantor.server.domain.JobStep;
import io.translab.tantor.server.repository.ClusterServiceAssignmentRepository;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.admin.QuorumInfo;
import org.springframework.stereotype.Service;
import java.util.*;
import java.util.concurrent.TimeUnit;

/** Live, host-level safety gates for multi-host Java upgrades. */
@Service @RequiredArgsConstructor
public class JavaUpgradeRollingPolicy {
    private final KafkaAdminService kafka;
    private final ClusterServiceAssignmentRepository assignments;
    private final ExternalJavaUpgradeService external;

    record Observation(String clusterId, QuorumInfo quorum) {}
    public record Plan(UUID clusterId, String kafkaClusterId, Map<String,Set<Integer>> controllers, Set<Integer> voters, boolean singleHostInterruption) {
        public Plan(UUID clusterId,String kafkaClusterId,Map<String,Set<Integer>> controllers,Set<Integer> voters) { this(clusterId,kafkaClusterId,controllers,voters,false); }
        public Plan {
            var copy=new LinkedHashMap<String,Set<Integer>>();
            controllers.forEach((host,ids)->copy.put(host,Set.copyOf(ids)));
            controllers=Map.copyOf(copy);voters=Set.copyOf(voters);
        }
    }

    Map<String,Set<Integer>> controllerIds(UUID cluster,List<String> hosts) {
        Map<String,Set<Integer>> result=new LinkedHashMap<>();
        Set<Integer> seen=new HashSet<>();
        for(String host:hosts) {
            Set<Integer> ids=new HashSet<>();
            if(external.external(cluster))ids.addAll(external.controllerNodeIds(cluster,host));
            else for(var service:assignments.findLiveAssignmentsForHost(host)) {
                if(service.getCluster()==null||!cluster.equals(service.getCluster().getId()))throw new IllegalStateException("Java upgrade host cluster binding changed: "+host);
                if(Set.of("controller","broker_controller").contains(Objects.toString(service.getRole(),"").toLowerCase(Locale.ROOT))) {
                    if(service.getNodeId()==null||!ids.add(service.getNodeId()))throw new IllegalStateException("Controller node identity unavailable or duplicated on "+host);
                }
            }
            for(int id:ids)if(!seen.add(id))throw new IllegalStateException("Controller node is assigned to multiple selected hosts: "+id);
            result.put(host,Set.copyOf(ids));
        }
        return Map.copyOf(result);
    }

    public Plan begin(UUID cluster,List<String> hosts) {
        var controllers=controllerIds(cluster,hosts);
        var live=observe(cluster,System.nanoTime()+TimeUnit.SECONDS.toNanos(30));
        requireHealthy(live.quorum());
        var voters=voterIds(live.quorum());
        for(var ids:controllers.values())if(!voters.containsAll(ids))throw new IllegalStateException("Selected controller is not a verified quorum voter.");
        return new Plan(cluster,live.clusterId(),controllers,voters);
    }

    Observation observe(UUID cluster,long deadline) {
        try {
            var admin=kafka.getAdminClient(cluster);
            var identity=admin.describeCluster().clusterId();
            var quorum=admin.describeMetadataQuorum().quorumInfo();
            String id=identity.get(remaining(deadline),TimeUnit.NANOSECONDS);
            var info=quorum.get(remaining(deadline),TimeUnit.NANOSECONDS);
            if(id==null||id.isBlank())throw new IllegalStateException("Kafka cluster identity unavailable.");
            return new Observation(id,info);
        } catch(InterruptedException ex) {
            Thread.currentThread().interrupt();throw new IllegalStateException("Java upgrade quorum check interrupted",ex);
        } catch(Exception ex) { throw new IllegalStateException("Java upgrade quorum observation failed; next host blocked",ex); }
    }

    public JobStep next(Plan plan,List<JobStep> pending) {
        if(!controllerIds(plan.clusterId(),new ArrayList<>(plan.controllers().keySet())).equals(plan.controllers()))throw new IllegalStateException("Controller-to-host mapping changed during Java upgrade.");
        var live=observe(plan.clusterId(),System.nanoTime()+TimeUnit.SECONDS.toNanos(30));
        validate(plan,live);
        int leader=live.quorum().leaderId();
        JobStep step=pending.stream().min(Comparator.comparingInt((JobStep s)->rank(plan.controllers().get(s.getTargetId()),leader))
                .thenComparing(JobStep::getStepOrder)).orElseThrow();
        var stopping=plan.controllers().get(step.getTargetId());
        int majority=plan.voters().size()/2+1;
        if(!plan.singleHostInterruption() && plan.voters().size()-stopping.size()<majority)throw new IllegalStateException("Upgrading this host would remove controller majority; next host blocked.");
        return step;
    }

    static int rank(Set<Integer> controllers,int leader) {
        if(controllers==null)throw new IllegalStateException("Unplanned Java upgrade host.");
        return controllers.isEmpty()?0:controllers.contains(leader)?2:1;
    }

    public void awaitRecovery(Plan plan) { awaitRecovery(plan,90,2000); }

    void awaitRecovery(Plan plan,long seconds,long pollMillis) {
        long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(seconds);
        String last="quorum has not recovered";
        do {
            try { validate(plan,observe(plan.clusterId(),deadline));return; }
            catch(RuntimeException ex) {
                if(Thread.currentThread().isInterrupted())throw ex;
                last=ex.getMessage();
            }
            long left=deadline-System.nanoTime();
            if(left<=0)break;
            try { Thread.sleep(Math.min(pollMillis,Math.max(1,TimeUnit.NANOSECONDS.toMillis(left)))); }
            catch(InterruptedException ex) { Thread.currentThread().interrupt();throw new IllegalStateException("Java upgrade quorum recovery interrupted",ex); }
        } while(System.nanoTime()<deadline);
        throw new IllegalStateException("Controller quorum catch-up was not verified; next host blocked: "+last);
    }

    static void validate(Plan plan,Observation live) {
        if(!plan.kafkaClusterId().equals(live.clusterId())||!plan.voters().equals(voterIds(live.quorum())))throw new IllegalStateException("Kafka identity or controller voter membership changed during Java upgrade.");
        requireHealthy(live.quorum());
    }

    static Set<Integer> voterIds(QuorumInfo quorum) {
        Set<Integer> ids=new HashSet<>();
        for(var voter:quorum.voters())if(!ids.add(voter.replicaId()))throw new IllegalStateException("Duplicate controller voter identity.");
        return Set.copyOf(ids);
    }

    static void requireHealthy(QuorumInfo quorum) {
        if(quorum.highWatermark()<0||!RollingRestartQuorumHealth.healthy(quorum,true))throw new IllegalStateException("Controller leader, voter replication or catch-up health is not verified.");
    }

    private static long remaining(long deadline) {
        long nanos=deadline-System.nanoTime();
        if(nanos<=0)throw new IllegalStateException("Quorum observation deadline exceeded.");
        return nanos;
    }
}
