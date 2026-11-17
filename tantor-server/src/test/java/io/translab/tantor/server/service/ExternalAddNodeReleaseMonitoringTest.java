package io.translab.tantor.server.service;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.translab.tantor.server.config.AddNodeReadinessProperties;
import io.translab.tantor.server.domain.*;
import java.time.Instant;
import java.util.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.KafkaFuture;
import org.junit.jupiter.api.Test;

class ExternalAddNodeReleaseMonitoringTest {
  @Test
  void publicationHealthRequiresTheExactUnfencedBrokerAndBothMonitoringAssignments()
      throws Exception {
    var p = ExternalSeparateProcessTest.frozen().plan();
    var kafka = mock(KafkaAdminService.class);
    var admin = mock(AdminClient.class);
    when(kafka.getAdminClient(p.clusterId())).thenReturn(admin);
    var description = mock(DescribeClusterResult.class);
    when(admin.describeCluster(any(DescribeClusterOptions.class))).thenReturn(description);
    when(description.clusterId()).thenReturn(KafkaFuture.completedFuture(p.kafkaClusterId()));
    var b = p.process("broker");
    var original = new Node(1, "192.0.2.1", 9092);
    var candidate = new Node(b.nodeId(), p.candidateIp(), b.port(), b.brokerRack());
    when(description.nodes()).thenReturn(KafkaFuture.completedFuture(List.of(original, candidate)));
    var topics = mock(ListTopicsResult.class);
    when(admin.listTopics(any(ListTopicsOptions.class))).thenReturn(topics);
    when(topics.names()).thenReturn(KafkaFuture.completedFuture(Set.of("fixture-topic")));
    var external = mock(ExternalKafkaManagement.class);
    when(external.resolve(p.clusterId()))
        .thenAnswer(
            c -> {
              var cluster = new Cluster();
              cluster.setId(p.clusterId());
              var members = new ArrayList<ClusterServiceAssignment>();
              for (var m : p.participants()) {
                var s = new ClusterServiceAssignment();
                s.setCluster(cluster);
                s.setNodeId(m.nodeId());
                s.setRole(m.role());
                members.add(s);
              }
              cluster.setServices(members);
              return cluster;
            });
    var readiness = mock(AddNodeKafkaReadiness.class);
    var health = mock(AddNodeKafkaReadiness.Observation.class);
    var checks = new ArrayList<io.translab.tantor.server.dto.AddNodeReadiness.Check>();
    for (var code : List.of("C01", "C02", "C03", "C05", "C06", "C07", "C08", "B09"))
      checks.add(
          new io.translab.tantor.server.dto.AddNodeReadiness.Check(
              code, code, "COMMON", "PASS", "required", "actual", "", Instant.now(), "FIXTURE"));
    when(health.checks()).thenReturn(checks);
    when(readiness.observe(any(), anyMap()))
        .thenAnswer(
            c -> {
              Cluster observed = c.getArgument(0);
              assertEquals(4, observed.getServices().size());
              assertTrue(
                  observed.getServices().stream()
                      .anyMatch(s -> s.getNodeId() == b.nodeId() && s.getRole().equals("broker")));
              assertTrue(
                  observed.getServices().stream()
                      .anyMatch(
                          s ->
                              s.getNodeId() == p.process("controller").nodeId()
                                  && s.getRole().equals("controller")));
              return health;
            });
    var live =
        new ExternalControllerLive(
            mock(KafkaExpansionQuorum.class),
            kafka,
            external,
            readiness,
            new AddNodeReadinessProperties());
    assertFalse(live.health(p, true, true).isBlank());
    when(description.nodes()).thenReturn(KafkaFuture.completedFuture(List.of(original)));
    assertThrows(KafkaExpansionQuorum.NotReady.class, () -> live.health(p, true, true));
    when(description.nodes())
        .thenReturn(
            KafkaFuture.completedFuture(
                List.of(original, new Node(b.nodeId(), "192.0.2.99", b.port(), b.brokerRack()))));
    assertThrows(IllegalStateException.class, () -> live.health(p, true, true));
    when(description.nodes())
        .thenReturn(
            KafkaFuture.completedFuture(
                List.of(original, candidate, new Node(5, "192.0.2.5", 9092))));
    assertThrows(IllegalStateException.class, () -> live.health(p, true, true));
    when(description.nodes()).thenReturn(KafkaFuture.completedFuture(List.of(original, candidate)));
    checks.removeIf(c -> c.code().equals("C08"));
    assertThrows(KafkaExpansionQuorum.NotReady.class, () -> live.health(p, true, true));
  }
}
