package io.translab.tantor.server.service;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.web.server.ResponseStatusException;

class ExternalAddNodeReleaseCompatibilityTest {
  ExternalAddNodeReadinessServiceTest fixture(
      String suffix, boolean broker, boolean controller, boolean separate, Instant observed)
      throws Exception {
    var f = new ExternalAddNodeReadinessServiceTest();
    f.setup();
    f.agent.setVersion("3.4.0-fixture-" + suffix);
    f.scope.setAllowedHostIds(List.of("candidate"));
    var report =
        new ExternalAddNodeInspectionService.Observation(
            ExternalAddNodeInspectionService.SCHEMA,
            "candidate",
            f.agent.getVersion(),
            observed,
            List.of("192.0.2.10"),
            true,
            true,
            true,
            0,
            0,
            0,
            false,
            broker,
            controller,
            separate);
    String raw = f.mapper.writeValueAsString(report);
    when(f.jdbc.queryForList(anyString(), eq("candidate")))
        .thenReturn(List.of(Map.of("report", raw)));
    when(f.jdbc.queryForObject(anyString(), eq(String.class), eq("candidate"))).thenReturn(raw);
    return f;
  }

  @Test
  void exactSupportedVersionsDoNotAuthorizeOlderOrFutureMutationAdapters() throws Exception {
    for (String v : List.of("an.1", "an.2", "an.3", "an.4", "an.5", "an.99")) {
      var f = fixture(v, true, true, true, Instant.now());
      if (Set.of("an.3", "an.4", "an.5").contains(v))
        assertDoesNotThrow(() -> f.service.requireExecutionAgent("candidate"));
      else
        assertThrows(
            ResponseStatusException.class, () -> f.service.requireExecutionAgent("candidate"));
      if (Set.of("an.4", "an.5").contains(v))
        assertDoesNotThrow(() -> f.service.requireControllerAgent("candidate", true));
      else
        assertThrows(
            ResponseStatusException.class,
            () -> f.service.requireControllerAgent("candidate", true));
      if (v.equals("an.5"))
        assertDoesNotThrow(() -> f.service.requireSeparateAgent("candidate", true));
      else
        assertThrows(
            ResponseStatusException.class, () -> f.service.requireSeparateAgent("candidate", true));
    }
  }

  @Test
  void mutationOptInsAreIndependentAndCanBeRevoked() throws Exception {
    var f = fixture("an.5", true, true, false, Instant.now());
    assertDoesNotThrow(() -> f.service.requireControllerAgent("candidate", false));
    assertDoesNotThrow(() -> f.service.requireSeparateAgent("candidate", false));
    assertThrows(
        ResponseStatusException.class, () -> f.service.requireSeparateAgent("candidate", true));
    var separate = fixture("an.5", false, false, true, Instant.now());
    assertDoesNotThrow(() -> separate.service.requireSeparateAgent("candidate", true));
    assertThrows(
        ResponseStatusException.class,
        () -> separate.service.requireControllerAgent("candidate", true));
    assertThrows(
        ResponseStatusException.class, () -> separate.service.requireExecutionAgent("candidate"));
    var revoked = fixture("an.5", false, false, false, Instant.now());
    assertThrows(
        ResponseStatusException.class,
        () -> revoked.service.requireSeparateAgent("candidate", true));
  }

  @Test
  void staleAgentProofAndUnsupportedClusterModesFailBeforeAnyTask() throws Exception {
    var stale = fixture("an.5", true, true, true, Instant.now().minusSeconds(600));
    assertThrows(
        ResponseStatusException.class, () -> stale.service.requireSeparateAgent("candidate", true));
    for (String mode : List.of("ZooKeeper", "unknown")) {
      var f = fixture("an.5", true, true, true, Instant.now());
      f.cluster.setKafkaMode(mode);
      assertThrows(
          ResponseStatusException.class,
          () -> f.service.assertControllerScope(f.clusterId, "candidate", true));
      verifyNoInteractions(f.kafka);
    }
    for (String protocol : List.of("SASL_SSL", "SSL", "")) {
      var f = fixture("an.5", true, true, true, Instant.now());
      f.cluster.setSecurityProtocol(protocol);
      assertThrows(
          ResponseStatusException.class,
          () -> f.service.assertControllerScope(f.clusterId, "candidate", true));
      verifyNoInteractions(f.kafka);
    }
  }
}
