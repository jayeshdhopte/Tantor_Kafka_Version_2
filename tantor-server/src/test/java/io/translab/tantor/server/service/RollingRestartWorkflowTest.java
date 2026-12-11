package io.translab.tantor.server.service;

import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class RollingRestartWorkflowTest {
    final RollingRestartHealthService health=mock(RollingRestartHealthService.class);
    final KafkaAdminService kafka=mock(KafkaAdminService.class);
    final RollingRestartEvidenceService evidence=mock(RollingRestartEvidenceService.class);
    final JobService jobs=mock(JobService.class);
    final RollingRestartWorkflow workflow=new RollingRestartWorkflow(health,kafka,evidence,jobs);
    final UUID cluster=UUID.randomUUID(),step=UUID.randomUUID();
    final RollingRestartEvidenceService.Context context=new RollingRestartEvidenceService.Context(UUID.randomUUID(),UUID.randomUUID(),1);
    final RollingRestartWorkflow.Scope scope=new RollingRestartWorkflow.Scope(cluster,2,Set.of("one","two"),false,false,false);
    final RollingRestartWorkflow.Policy policy=new RollingRestartWorkflow.Policy(1,1,1);
    RollingRestartHealthService.HealthSnapshot snapshot(boolean healthy) {
        return new RollingRestartHealthService.HealthSnapshot(healthy,2,101,healthy?0:1,0,0,0,healthy?Map.of():Map.of("offlinePartitions","offline partitions"));
    }
    @Test void operationRunsOnceBetweenSharedHealthGates() {
        when(health.inspect(cluster,2,scope.hosts())).thenReturn(snapshot(true));
        AtomicInteger operations=new AtomicInteger();
        assertThat(workflow.executeNode(scope,policy,context,step,false,true,()->{operations.incrementAndGet();return "done";})).isEqualTo("done");
        assertThat(operations.get()).isEqualTo(1);
        verify(health,times(2)).inspect(cluster,2,scope.hosts());
        verify(jobs,never()).reportRollingRestartPhase(any(),anyString());
        verifyNoInteractions(kafka);
    }
    @Test void unsafePreflightNeverInvokesOperation() {
        when(health.inspect(cluster,2,scope.hosts())).thenReturn(snapshot(false));
        AtomicInteger operations=new AtomicInteger();
        assertThatThrownBy(()->workflow.executeNode(scope,policy,context,step,false,true,()->operations.incrementAndGet())).hasMessageContaining("stable cluster health");
        assertThat(operations.get()).isZero();
    }
    @Test void postHealthFailureNeverRepeatsMutation() {
        when(health.inspect(cluster,2,scope.hosts())).thenReturn(snapshot(true),snapshot(false));
        AtomicInteger operations=new AtomicInteger();
        assertThatThrownBy(()->workflow.executeNode(scope,policy,context,step,false,true,()->operations.incrementAndGet()))
                .isInstanceOf(RollingRestartWorkflow.PostRestartHealthException.class);
        assertThat(operations.get()).isEqualTo(1);
    }
    @Test void resumeSkipsPreflightButRequiresPostHealth() {
        when(health.inspect(cluster,2,scope.hosts())).thenReturn(snapshot(true));
        workflow.executeNode(scope,policy,context,step,true,true,()->"await existing task");
        verify(health,times(1)).inspect(cluster,2,scope.hosts());
    }
    @Test void stoppedServicesDoNotRequireLiveHealthOrRestart() {
        workflow.executeNode(scope,policy,context,step,false,false,()->"configuration only");
        verifyNoInteractions(health,kafka);
        verify(evidence).check(eq(context),eq(step),eq("BEFORE_RESTART"),eq("serviceStatePreserved"),eq("SKIPPED"),anyMap(),anyString());
    }
    @Test void brokerSafetyFailureStopsBeforeMutation() {
        doThrow(new IllegalStateException("would violate min ISR")).when(health).assertBrokerCanStop(cluster,2);
        assertThatThrownBy(()->workflow.assertCanStop(context,step,cluster,List.of(2),false)).hasMessageContaining("min ISR");
        verify(evidence).check(eq(context),eq(step),eq("BEFORE_STOP"),eq("brokerCanStop"),eq("FAIL"),anyMap(),anyString());
    }
}
