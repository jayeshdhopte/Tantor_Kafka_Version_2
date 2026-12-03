package io.translab.tantor.server.audit;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.translab.tantor.server.domain.AuditLog;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class AuditServiceTest {

    @Test
    void readinessRequestIsNotReportedAsSuccessBeforeChecksComplete() {
        var repository = mock(AuditLogRepository.class);
        when(repository.saveAndFlush(any(AuditLog.class))).thenAnswer(call -> call.getArgument(0));
        var service = new AuditService(repository, new ObjectMapper());
        service.record("PREREQUISITE", "ADD_NODE_READINESS_REQUESTED", "HOST", "candidate",
                null, "REQUESTED", null, null, null, Map.of("taskId", "preview"));
        var event = org.mockito.ArgumentCaptor.forClass(AuditLog.class);
        verify(repository).saveAndFlush(event.capture());
        assertThat(event.getValue().getStatus()).isEqualTo("REQUESTED");
    }

    @Test
    void readinessAuditUsesActualOutcomeAndRetainsFailureEvidence() {
        for (String outcome : java.util.List.of("PASS", "BLOCKED", "STALE", "EXPIRED")) {
            var repository = mock(AuditLogRepository.class);
            var mapper = new ObjectMapper().findAndRegisterModules();
            var service = new AuditService(repository, mapper);
            var taskId = java.util.UUID.randomUUID();
            var event = new AuditLog();
            event.setStatus("REQUESTED");
            event.setCreatedBy("operator-1");
            event.setDetails("{\"role\":\"broker\"}");
            when(repository.saveAndFlush(any(AuditLog.class))).thenAnswer(call -> call.getArgument(0));
            when(repository.findPendingAddNodeReadiness(taskId.toString())).thenReturn(java.util.Optional.of(event));
            var checks = java.util.List.of(new io.translab.tantor.server.dto.AddNodeReadiness.Check(
                    "B11", "Client route", "BROKER", "PASS".equals(outcome) ? "PASS" : "BLOCKED",
                    "Reachable", "Route unavailable", "Check routing", java.time.Instant.now(), "AGENT"));
            service.completeAddNodeReadiness(taskId, outcome, checks);
            var result = org.mockito.ArgumentCaptor.forClass(AuditLog.class);
            verify(repository).saveAndFlush(result.capture());
            assertThat(result.getValue().getAction()).isEqualTo("ADD_NODE_READINESS_COMPLETED");
            assertThat(result.getValue().getCreatedBy()).isEqualTo("operator-1");
            assertThat(result.getValue().getStatus()).isEqualTo("PASS".equals(outcome) ? "SUCCESS" : "FAILED");
            assertThat(result.getValue().getDetails()).contains("\"readinessStatus\":\"" + outcome + "\"", "\"role\":\"broker\"");
            assertThat(mapperRead(mapper, result.getValue().getDetails()).path("blockingChecks").size())
                    .isEqualTo("PASS".equals(outcome) ? 0 : 1);
            assertThat(event.getStatus()).isEqualTo("REQUESTED");
            assertThat(event.getDetails()).isEqualTo("{\"role\":\"broker\"}");
        }
    }

    private com.fasterxml.jackson.databind.JsonNode mapperRead(ObjectMapper mapper, String value) {
        try { return mapper.readTree(value); }
        catch (Exception error) { throw new AssertionError(error); }
    }

    @Test
    void pollingDoesNotCompleteRunningOrAlreadyCompletedReadinessAgain() {
        var repository = mock(AuditLogRepository.class);
        var service = new AuditService(repository, new ObjectMapper());
        var id = java.util.UUID.randomUUID();
        service.completeAddNodeReadiness(id, "RUNNING", java.util.List.of());
        verifyNoInteractions(repository);
        when(repository.findPendingAddNodeReadiness(id.toString())).thenReturn(java.util.Optional.empty());
        service.completeAddNodeReadiness(id, "PASS", java.util.List.of());
        verify(repository, never()).saveAndFlush(any());
        when(repository.findPendingAddNodeReadiness(id.toString())).thenReturn(java.util.Optional.of(new AuditLog()));
        when(repository.existsAddNodeReadinessResult(id.toString())).thenReturn(true);
        service.completeAddNodeReadiness(id, "PASS", java.util.List.of());
        verify(repository, never()).saveAndFlush(any());
    }

    @Test
    void configurationAuditDisplaysTheChangeIdInsteadOfReplacingItWithClusterId() {
        AuditService service = new AuditService(mock(AuditLogRepository.class), new ObjectMapper());
        AuditLog event = new AuditLog();
        event.setResourceType("CONFIG_CHANGE");
        event.setResourceId("89e6d585-fcef-4159-bd48-0600230fe15a");
        event.setClusterId(java.util.UUID.randomUUID());
        assertThat(service.displayResourceId(event)).isEqualTo(event.getResourceId());
    }

    @Test
    @SuppressWarnings("unchecked")
    void unfilteredSearchIncludesHostLifecycleStatusesAndExplicitStatusStillFilters() {
        AuditLogRepository repository = mock(AuditLogRepository.class);
        AuditService service = new AuditService(repository, new ObjectMapper());
        var specification = org.mockito.ArgumentCaptor.forClass(org.springframework.data.jpa.domain.Specification.class);
        service.search(null, null, null, null, null, null, null, null, 0, 100);
        verify(repository).findAll(specification.capture(), any(org.springframework.data.domain.Pageable.class));
        jakarta.persistence.criteria.Root<AuditLog> root = mock(jakarta.persistence.criteria.Root.class);
        var builder = mock(jakarta.persistence.criteria.CriteriaBuilder.class);
        specification.getValue().toPredicate(root, null, builder);
        // No implicit status restriction when opening View All.
        verify(builder, never()).upper(any());

        reset(repository);
        clearInvocations(root);
        service.search(null, null, "PENDING", null, null, null, null, null, 0, 100);
        verify(repository).findAll(specification.capture(), any(org.springframework.data.domain.Pageable.class));
        specification.getValue().toPredicate(root, null, builder);
        verify(root).get("status");
    }

    @Test
    void createsAuditEventAndCapturesDetails() {
        AuditLogRepository repository = mock(AuditLogRepository.class);
        when(repository.saveAndFlush(any(AuditLog.class))).thenAnswer(invocation -> invocation.getArgument(0));
        AuditService service = new AuditService(repository, new ObjectMapper());

        service.recordAs("operator-1", "TEST", "10.0.0.8", "PERMISSION", "USER_ROLE_CHANGED",
                "USER", "user-7", null, "SUCCESS",
                Map.of("role", "monitor", "password", "never-store-this"),
                Map.of("role", "admin", "apiToken", "also-secret"), null, Map.of("reason", "approved"));

        var captor = org.mockito.ArgumentCaptor.forClass(AuditLog.class);
        verify(repository).saveAndFlush(captor.capture());
        AuditLog event = captor.getValue();
        assertThat(event.getCreatedBy()).isEqualTo("operator-1");
        assertThat(event.getDetails()).contains("approved");
        assertThat(service.verifyIntegrity()).isEqualTo("NOT_ENABLED");
    }

    @Test
    void normalizesAuditStatusesAndUsesTypedResourceIds() {
        AuditLogRepository repository = mock(AuditLogRepository.class);
        when(repository.saveAndFlush(any(AuditLog.class))).thenAnswer(invocation -> invocation.getArgument(0));
        AuditService service = new AuditService(repository, new ObjectMapper());

        service.recordAs("operator-1", "TEST", null, "PREREQUISITE", "CHECK_COMPLETED",
                "HOST", "host-7", null, "RUNNING", null, null, null, null);

        var captor = org.mockito.ArgumentCaptor.forClass(AuditLog.class);
        verify(repository).saveAndFlush(captor.capture());
        assertThat(captor.getValue().getStatus()).isEqualTo("SUCCESS");
        assertThat(service.displayResourceId(captor.getValue())).isEqualTo("host-7");

        AuditLog clusterEvent = new AuditLog();
        clusterEvent.setResourceType("CLUSTER");
        clusterEvent.setResourceId("cluster-9");
        assertThat(service.displayResourceId(clusterEvent)).isEqualTo("cluster-9");
    }

    @Test
    void readsKafkaClusterIdFromDeletionSnapshotAfterClusterRowIsGone() {
        AuditLogRepository repository = mock(AuditLogRepository.class);
        AuditService service = new AuditService(repository, new ObjectMapper());
        AuditLog event = new AuditLog();
        event.setResourceType("CLUSTER");
        event.setResourceId(java.util.UUID.randomUUID().toString());
        event.setDetails("{\"clusterName\":\"deleted-cluster\",\"kafkaClusterId\":\"kafka-id-7\"}");
        when(repository.findClusterInfo(event.getResourceId())).thenReturn(java.util.List.of());

        assertThat(service.kafkaClusterId(event)).isEqualTo("kafka-id-7");
    }
}
