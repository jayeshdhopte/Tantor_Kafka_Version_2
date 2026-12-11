package io.translab.tantor.server.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.translab.tantor.server.domain.*;
import org.junit.jupiter.api.Test;
import java.util.*;
import java.util.function.Supplier;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class JavaUpgradeRestartWorkflowTest {
    final RollingRestartWorkflow shared=mock(RollingRestartWorkflow.class);
    final DeploymentService deployment=mock(DeploymentService.class);
    final AgentTaskAwaiter awaiter=mock(AgentTaskAwaiter.class);
    final JobService jobs=mock(JobService.class);
    final JavaUpgradeRollingPolicy rolling=mock(JavaUpgradeRollingPolicy.class);
    final ObjectMapper json=new ObjectMapper();
    final JavaUpgradeRestartWorkflow flow=new JavaUpgradeRestartWorkflow(shared,deployment,awaiter,jobs,rolling,json);
    final Cluster cluster=new Cluster(); final Job job=new Job(); final JobStep step=new JobStep();
    JavaUpgradeRestartWorkflowTest() {
        cluster.setId(UUID.randomUUID());job.setId(UUID.randomUUID());step.setId(UUID.randomUUID());step.setTargetId("one");step.setPayload("{}");
        var one=service("one","broker",1,null);var two=service("two","broker",2,null);cluster.setServices(List.of(one,two));
        when(shared.executeNode(any(),any(),any(),any(),anyBoolean(),anyBoolean(),any())).thenAnswer(call->((Supplier<Task>)call.getArgument(6)).get());
    }
    ClusterServiceAssignment service(String host,String role,int node,String agent) {
        var s=new ClusterServiceAssignment();s.setHostId(host);s.setRole(role);s.setNodeId(node);s.setCluster(cluster);
        if(agent!=null)s.setConfigJson("{\"agent_id\":\""+agent+"\",\"service_name\":\""+role+"\"}");return s;
    }
    void probe(ClusterServiceAssignment service,String state) {
        UUID id=UUID.randomUUID();when(deployment.verifyKafkaService(cluster.getId(),service.getHostId(),RollingRestartPlan.unit(service))).thenReturn(id);
        Task result=new Task();result.setLogOutput("{\"state\":\""+state+"\",\"pid\":\""+(state.equals("active")?"123":"0")+"\",\"started\":\"100\"}");
        when(awaiter.await(id,60)).thenReturn(result);
    }
    @Test void activeInternalHostUsesSharedWorkflowWithoutExtraRestart() {
        probe(cluster.getServices().getFirst(),"active");var context=flow.begin(job,cluster);Task result=new Task();
        assertThat(flow.executeNode(job,step,context,true,()->result)).isSameAs(result);
        verify(shared).assertCanStop(any(),eq(step.getId()),eq(cluster.getId()),eq(List.of(1)),eq(false));
        verify(shared).executeNode(eq(context.scope()),any(),any(),eq(step.getId()),eq(false),eq(true),any());
        verify(deployment,never()).restartService(any(),anyString(),anyString());
        verify(jobs).recordJavaRestartBaseline(eq(step.getId()),anyList());
    }
    @Test void externalBrokerControllerPairMapsToOnePhysicalHost() {
        var broker=service("external:a","broker",1,"agent-a");var controller=service("external:b","controller",101,"agent-a");var other=service("external:c","broker",2,"agent-b");
        cluster.setServices(List.of(broker,controller,other));step.setTargetId("external:a");probe(broker,"active");probe(controller,"inactive");
        var context=flow.begin(job,cluster);
        assertThatThrownBy(()->flow.executeNode(job,step,context,true,Task::new)).isInstanceOf(JavaUpgradeAwaitingVerification.class);
        assertThat(context.scope().singleOverride()).isFalse();assertThat(flow.selected(context,"external:a")).containsExactly(broker,controller);
        verify(shared).assertCanStop(any(),eq(step.getId()),eq(cluster.getId()),eq(List.of(1)),eq(false));
        verify(deployment,never()).restartService(any(),anyString(),anyString());
    }
    @Test void stoppedHostPreservesConfigurationOnlyOperation() {
        probe(cluster.getServices().getFirst(),"inactive");var context=flow.begin(job,cluster);
        assertThatThrownBy(()->flow.executeNode(job,step,context,true,Task::new)).isInstanceOf(JavaUpgradeAwaitingVerification.class);
        verify(shared).executeNode(eq(context.scope()),any(),any(),eq(step.getId()),eq(false),eq(false),any());
        verify(deployment,never()).restartService(any(),anyString(),anyString());
    }
    @Test void resumeUsesRecordedBaselineWithoutRepeatingPreUpgradeProbes() {
        probe(cluster.getServices().getFirst(),"active");var context=flow.begin(job,cluster);
        flow.executeNode(job,step,context,true,Task::new);step.setAgentTaskId(UUID.randomUUID());
        flow.executeNode(job,step,context,true,Task::new);
        verify(deployment,times(1)).verifyKafkaService(cluster.getId(),"one","broker");
        verify(jobs,times(1)).recordJavaRestartBaseline(any(),anyList());
        verify(shared).executeNode(eq(context.scope()),any(),any(),eq(step.getId()),eq(true),eq(true),any());
        verify(shared,times(1)).assertCanStop(any(),any(),any(),anyCollection(),anyBoolean());
    }
    @Test void missingResumeBaselineFailsClosedWithoutDispatching() {
        step.setAgentTaskId(UUID.randomUUID());var context=flow.begin(job,cluster);
        Supplier<Task> action=mock(Supplier.class);
        assertThatThrownBy(()->flow.executeNode(job,step,context,true,action)).hasMessageContaining("no verified restart baseline");
        verifyNoInteractions(action,deployment);
    }
    @Test void lostPostUpgradeProbeForStoppedServiceRequestsRecovery() {
        var one=cluster.getServices().getFirst();probe(one,"inactive");
        var context=flow.begin(job,cluster);
        assertThatThrownBy(()->flow.executeNode(job,step,context,true,()->{
            when(deployment.verifyKafkaService(cluster.getId(),"one","broker"))
                    .thenThrow(new IllegalStateException("agent disconnected after upgrade"));
            return new Task();
        })).isInstanceOf(RollingRestartWorkflow.PostRestartHealthException.class)
                .hasMessageContaining("agent disconnected");
        verify(deployment,never()).restartService(any(),anyString(),anyString());
    }
    @Test void singleHostInterruptionRequiresPreviewAndCheckpointsRecovery() {
        var one=cluster.getServices().getFirst();cluster.setServices(List.of(one));probe(one,"active");var context=flow.begin(job,cluster);
        assertThatThrownBy(()->flow.executeNode(job,step,context,false,Task::new)).hasMessageContaining("confirmed upgrade preview");
        var plan=new JavaUpgradeRollingPolicy.Plan(cluster.getId(),"kafka-id",Map.of("one",Set.of()),Set.of(101));when(rolling.begin(cluster.getId(),List.of("one"))).thenReturn(plan);
        flow.executeNode(job,step,context,true,Task::new);
        verify(jobs).checkpointJavaPlan(eq(job.getId()),argThat(saved->saved.singleHostInterruption()));
    }
}
