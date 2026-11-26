package io.translab.tantor.server.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.translab.tantor.server.domain.Cluster;
import io.translab.tantor.server.domain.ClusterServiceAssignment;
import io.translab.tantor.server.repository.ClusterRepository;
import io.translab.tantor.server.repository.ClusterServiceAssignmentRepository;
import org.junit.jupiter.api.Test;
import org.springframework.web.server.ResponseStatusException;
import java.time.Instant;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class AgentProducerObservationsTest {
    @Test
    void scopesReportsToRegisteredBrokerAndFiltersByTopic() {
        var clusters=mock(ClusterRepository.class);
        var assignments=mock(ClusterServiceAssignmentRepository.class);
        var cluster=new Cluster();
        cluster.setId(UUID.randomUUID()); cluster.setKafkaClusterId("cluster-a"); cluster.setMode("kraft");
        var broker=new ClusterServiceAssignment();
        broker.setId(UUID.randomUUID()); broker.setCluster(cluster); broker.setHostId("agent-one"); broker.setRole("broker");
        when(clusters.findAll()).thenReturn(List.of(cluster));
        when(clusters.findById(cluster.getId())).thenReturn(Optional.of(cluster));
        when(assignments.findByClusterId(cluster.getId())).thenReturn(List.of(broker));
        var service=new AgentProducerObservations(clusters,assignments,mock(KafkaAdminService.class),new ObjectMapper());
        var report=new AgentProducerObservations.Report(broker.getId(),"cluster-a",Instant.now(),true,false,List.of(
                new AgentProducerObservations.Observation("orders",null,"192.168.3.174","checkout",Instant.now())));
        assertThrows(ResponseStatusException.class,()->service.accept("another-agent",report));
        service.accept("agent-one",report);
        var snapshot=service.snapshot(cluster.getId(),"orders").orElseThrow();
        assertEquals("AVAILABLE",snapshot.status());
        assertEquals("192.168.3.174",snapshot.producers().getFirst().clientIp());
        assertTrue(service.snapshot(cluster.getId(),"other-topic").orElseThrow().producers().isEmpty());
        cluster.setStatus("DELETED");
        assertTrue(service.sources("agent-one").isEmpty());
        assertTrue(service.snapshot(cluster.getId(),"orders").isEmpty());
    }
}

