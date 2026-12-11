package io.translab.tantor.server.service;

import io.translab.tantor.server.domain.*;
import io.translab.tantor.server.repository.ClusterServiceAssignmentRepository;
import org.apache.kafka.clients.admin.QuorumInfo;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.DescribeMetadataQuorumResult;
import org.apache.kafka.common.KafkaFuture;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class JavaUpgradeRollingPolicyTest {
    final UUID clusterId=UUID.randomUUID();
    final KafkaAdminService kafka=mock(KafkaAdminService.class);
    final ClusterServiceAssignmentRepository assignments=mock(ClusterServiceAssignmentRepository.class);
    final ExternalJavaUpgradeService external=mock(ExternalJavaUpgradeService.class);
    final JavaUpgradeRollingPolicy policy=spy(new JavaUpgradeRollingPolicy(kafka,assignments,external));

    void host(String host,String role,Integer node) {
        var cluster=new Cluster();cluster.setId(clusterId);
        var service=new ClusterServiceAssignment();service.setCluster(cluster);service.setHostId(host);service.setRole(role);service.setNodeId(node);
        when(assignments.findLiveAssignmentsForHost(host)).thenReturn(List.of(service));
    }
    QuorumInfo quorum(int leader,boolean healthy,int... ids) {
        var q=mock(QuorumInfo.class);
        when(q.leaderId()).thenReturn(leader);when(q.highWatermark()).thenReturn(100L);
        List<QuorumInfo.ReplicaState> voters=new ArrayList<>();
        for(int id:ids) {
            var replica=mock(QuorumInfo.ReplicaState.class);
            when(replica.replicaId()).thenReturn(id);when(replica.logEndOffset()).thenReturn(healthy?100L:99L);
            when(replica.lastFetchTimestamp()).thenReturn(OptionalLong.of(100000));
            when(replica.lastCaughtUpTimestamp()).thenReturn(OptionalLong.of(100000));voters.add(replica);
        }
        when(q.voters()).thenReturn(voters);return q;
    }
    JavaUpgradeRollingPolicy.Observation live(int leader,boolean healthy,int... ids) {
        return new JavaUpgradeRollingPolicy.Observation("native-cluster",quorum(leader,healthy,ids));
    }
    void observe(JavaUpgradeRollingPolicy.Observation live) { doReturn(live).when(policy).observe(eq(clusterId),anyLong()); }
    JobStep step(String host,int order) { var step=new JobStep();step.setTargetId(host);step.setStepOrder(order);return step; }

    @Test void brokersFirstAndCurrentLeaderLastEvenAfterLeaderChanges() {
        host("a","controller",101);host("b","controller",102);host("c","broker_controller",103);host("broker","broker",1);
        observe(live(101,true,101,102,103));
        var plan=policy.begin(clusterId,List.of("a","b","c","broker"));
        var pending=new ArrayList<>(List.of(step("a",1),step("b",2),step("c",3),step("broker",4)));
        var next=policy.next(plan,pending);assertThat(next.getTargetId()).isEqualTo("broker");pending.remove(next);
        next=policy.next(plan,pending);assertThat(next.getTargetId()).isEqualTo("b");pending.remove(next);
        observe(live(103,true,101,102,103));
        next=policy.next(plan,pending);assertThat(next.getTargetId()).isEqualTo("a");pending.remove(next);
        assertThat(policy.next(plan,pending).getTargetId()).isEqualTo("c");
    }
    @Test void failedOrLaggingQuorumBlocksNextHost() {
        host("a","controller",101);observe(live(101,true,101,102,103));
        var plan=policy.begin(clusterId,List.of("a"));
        observe(live(101,false,101,102,103));
        assertThatThrownBy(()->policy.next(plan,List.of(step("a",1)))).hasMessageContaining("catch-up health");
        assertThatThrownBy(()->policy.awaitRecovery(plan,0,1)).hasMessageContaining("next host blocked");
    }
    @Test void recoveryWaitsForCatchUpBeforeReturning() {
        host("a","controller",101);observe(live(101,true,101,102,103));
        var plan=policy.begin(clusterId,List.of("a"));
        doReturn(live(101,false,101,102,103),live(102,true,101,102,103)).when(policy).observe(eq(clusterId),anyLong());
        policy.awaitRecovery(plan,1,1);
    }
    @Test void changedMembershipOrIdentityCannotPassRecovery() {
        host("a","controller",101);observe(live(101,true,101,102,103));
        var plan=policy.begin(clusterId,List.of("a"));
        for(var changed:List.of(live(101,true,101,102),new JavaUpgradeRollingPolicy.Observation("other",quorum(101,true,101,102,103)))) {
            assertThatThrownBy(()->JavaUpgradeRollingPolicy.validate(plan,changed)).hasMessageContaining("identity or controller voter membership changed");
        }
    }
    @Test void controllerStopCannotRemoveMajority() {
        host("a","controller",101);observe(live(101,true,101,102));
        var plan=policy.begin(clusterId,List.of("a"));
        assertThatThrownBy(()->policy.next(plan,List.of(step("a",1)))).hasMessageContaining("controller majority");
    }
    @Test void confirmedSingleHostRecoveryAllowsInterruptionButStillChecksIdentity() {
        host("one","broker_controller",101);observe(live(101,true,101));
        var original=policy.begin(clusterId,List.of("one"));
        assertThatThrownBy(()->policy.next(original,List.of(step("one",1)))).hasMessageContaining("controller majority");
        var confirmed=new JavaUpgradeRollingPolicy.Plan(original.clusterId(),original.kafkaClusterId(),original.controllers(),original.voters(),true);
        assertThat(policy.next(confirmed,List.of(step("one",1))).getTargetId()).isEqualTo("one");
        observe(new JavaUpgradeRollingPolicy.Observation("different-cluster",quorum(101,true,101)));
        assertThatThrownBy(()->policy.next(confirmed,List.of(step("one",1)))).hasMessageContaining("identity");
    }
    @Test void missingOrChangedControllerMappingIsRejected() {
        host("a","controller",null);
        assertThatThrownBy(()->policy.begin(clusterId,List.of("a"))).hasMessageContaining("identity unavailable");
        host("a","controller",101);observe(live(101,true,101,102,103));
        var plan=policy.begin(clusterId,List.of("a"));host("a","controller",102);
        assertThatThrownBy(()->policy.next(plan,List.of(step("a",1)))).hasMessageContaining("mapping changed");
    }
    @Test void externalHostControllerPeersDetermineLeaderHost() {
        when(external.external(clusterId)).thenReturn(true);
        when(external.controllerNodeIds(clusterId,"external:a")).thenReturn(Set.of(101));
        when(external.controllerNodeIds(clusterId,"external:b")).thenReturn(Set.of(102));
        observe(live(101,true,101,102,103));
        var plan=policy.begin(clusterId,List.of("external:a","external:b"));
        assertThat(policy.next(plan,List.of(step("external:a",1),step("external:b",2))).getTargetId()).isEqualTo("external:b");
        verifyNoInteractions(assignments);
    }
    @Test void observationUsesLiveMetadataQuorumAndNativeClusterIdentity() {
        var admin=mock(AdminClient.class);
        var identity=mock(DescribeClusterResult.class);
        var quorumResult=mock(DescribeMetadataQuorumResult.class);
        var q=quorum(101,true,101,102,103);
        when(kafka.getAdminClient(clusterId)).thenReturn(admin);
        when(admin.describeCluster()).thenReturn(identity);
        when(admin.describeMetadataQuorum()).thenReturn(quorumResult);
        when(identity.clusterId()).thenReturn(KafkaFuture.completedFuture("native"));
        when(quorumResult.quorumInfo()).thenReturn(KafkaFuture.completedFuture(q));
        var real=new JavaUpgradeRollingPolicy(kafka,assignments,external);
        var observed=real.observe(clusterId,System.nanoTime()+java.util.concurrent.TimeUnit.SECONDS.toNanos(1));
        assertThat(observed.clusterId()).isEqualTo("native");assertThat(observed.quorum()).isSameAs(q);
        assertThatThrownBy(()->real.observe(clusterId,System.nanoTime()-1)).hasMessageContaining("next host blocked");
    }
}
