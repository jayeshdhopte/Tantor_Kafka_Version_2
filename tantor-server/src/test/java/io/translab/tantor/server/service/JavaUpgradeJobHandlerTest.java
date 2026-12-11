package io.translab.tantor.server.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.translab.tantor.server.domain.*;
import io.translab.tantor.server.repository.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class JavaUpgradeJobHandlerTest {
    @Test
    void controllerProbeUsesActualBindAddressAndCustomPort() throws Exception {
        Host host = new Host(); host.setHostIp("192.168.3.100"); host.setHostname("node.test");
        ObjectMapper mapper = new ObjectMapper();
        var empty = mapper.createObjectNode();
        assertThat(JavaUpgradeJobHandler.controllerEndpoint(host, empty, empty)).isEqualTo("192.168.3.100:9093");
        var config = mapper.readTree("{\"controller_port\":19093}");
        assertThat(JavaUpgradeJobHandler.controllerEndpoint(host, config, empty)).isEqualTo("192.168.3.100:19093");
        config = mapper.readTree("{\"listeners\":\"BROKER://node.test:9092,CONTROL://192.168.3.100:19093\",\"controller.listener.names\":\"CONTROL\"}");
        assertThat(JavaUpgradeJobHandler.controllerEndpoint(host, config, empty)).isEqualTo("192.168.3.100:19093");
        for (var entry : java.util.Map.of("0.0.0.0", "127.0.0.1", "", "127.0.0.1", "[::]", "[::1]", "[::1]", "[::1]").entrySet()) {
            config = mapper.createObjectNode().put("listeners", "CONTROLLER://" + entry.getKey() + ":19093");
            assertThat(JavaUpgradeJobHandler.controllerEndpoint(host, config, empty)).isEqualTo(entry.getValue()+":19093");
        }
        host.setHostIp(null);
        assertThat(JavaUpgradeJobHandler.controllerEndpoint(host, empty, empty)).isEqualTo("node.test:9093");
    }
    private final JobService jobs = mock(JobService.class);
    private final ClusterRepository clusters = mock(ClusterRepository.class);
    private final HostRepository hosts = mock(HostRepository.class);
    private final ClusterServiceAssignmentRepository assignments = mock(ClusterServiceAssignmentRepository.class);
    private final TaskRepository tasks = mock(TaskRepository.class);
    private final HostParcelRepository parcels = mock(HostParcelRepository.class);
    private final AddNodeArtifactCatalog catalog = mock(AddNodeArtifactCatalog.class);
    private final HostStatusService hostStatus = mock(HostStatusService.class);
    private final AgentTaskAwaiter awaiter = mock(AgentTaskAwaiter.class);
    private final ExternalJavaUpgradeService externalJava = mock(ExternalJavaUpgradeService.class);
    private final JavaUpgradeRollingPolicy rolling = mock(JavaUpgradeRollingPolicy.class);
    private final JavaUpgradeRecoveryService recovery = mock(JavaUpgradeRecoveryService.class);
    private final JavaUpgradeRestartWorkflow restartWorkflow=mock(JavaUpgradeRestartWorkflow.class);
    { when(restartWorkflow.executeNode(any(),any(),any(),anyBoolean(),any())).thenAnswer(call->((java.util.function.Supplier<Task>)call.getArgument(4)).get()); }
    private final ObjectMapper json = new ObjectMapper();
    private final TransactionTemplate transactions = new TransactionTemplate() {
        @Override
        public <T> T execute(TransactionCallback<T> callback) {
            return callback.doInTransaction(new SimpleTransactionStatus());
        }
    };
    private final JavaUpgradeJobHandler handler = new JavaUpgradeJobHandler(
            jobs, clusters, hosts, assignments, tasks, parcels, catalog, hostStatus, json, transactions, awaiter, externalJava, rolling, recovery, restartWorkflow);

    @ParameterizedTest
    @ValueSource(strings = {"17.0", "17.0.21.1.2", "17.0.21-ea", "17.0.21;id"})
    void rejectsInvalidVersionsBeforeScheduling(String version) {
        assertThatThrownBy(() -> handler.schedule(UUID.randomUUID(), UUID.randomUUID(), List.of("broker-1"), version))
                .isInstanceOf(IllegalArgumentException.class);
        verifyNoInteractions(jobs, tasks, catalog);
    }

    @ParameterizedTest
    @ValueSource(strings = {"21.0.13", "17.0.21.1"})
    void submitsCatalogBoundTaskAndStopsAfterAgentFailure(String version) {
        UUID clusterId = UUID.randomUUID();
        UUID artifactId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        UUID taskId = UUID.randomUUID();
        String checksum = "b".repeat(64);

        Cluster cluster = new Cluster();
        cluster.setId(clusterId);
        cluster.setMode("kraft");
        cluster.setStatus("SUCCESS");
        cluster.setKafkaVersion("4.1.0");
        cluster.setBootstrapServers("broker.test:9092");
        cluster.setConfigPath("/opt/kafka/config/server.properties");
        var broker = bindHost(cluster, "broker-1", artifactId, version, checksum);
        var second = bindHost(cluster, "broker-2", artifactId, version, checksum);
        var controller = new ClusterServiceAssignment();
        controller.setCluster(cluster); controller.setHostId("broker-1"); controller.setRole("controller");
        when(assignments.findLiveAssignmentsForHost("broker-1")).thenReturn(List.of(broker, controller));
        cluster.setServices(List.of(broker, second));
        when(clusters.findById(clusterId)).thenReturn(Optional.of(cluster));
        when(catalog.resolveType("JAVA", version, artifactId.toString()))
                .thenReturn(new AddNodeArtifactCatalog.Artifact(artifactId.toString(), version, checksum));
        when(jobs.createJob(any(Job.class), anyList())).thenAnswer(invocation -> {
            Job job = invocation.getArgument(0);
            List<JobStep> steps = invocation.getArgument(1);
            job.setId(jobId);
            for (JobStep step : steps) step.setId(UUID.randomUUID());
            when(jobs.getSteps(jobId)).thenReturn(steps);
            return job;
        });
        when(tasks.saveAndFlush(any(Task.class))).thenAnswer(invocation -> {
            Task task = invocation.getArgument(0);
            task.setId(taskId);
            return task;
        });
        when(awaiter.awaitJavaUpgrade(eq(taskId), any())).thenThrow(new IllegalStateException("Kafka verification failed"));
        when(rolling.next(any(),anyList())).thenAnswer(call -> ((List<JobStep>) call.getArgument(1)).getFirst());

        assertThat(handler.schedule(clusterId, artifactId, List.of("broker-1", "broker-2"), version)).isEqualTo(jobId);
        Job job = new Job();
        job.setId(jobId);
        assertThatThrownBy(() -> handler.execute(job)).hasMessage("Kafka verification failed");

        var sent = org.mockito.ArgumentCaptor.forClass(Task.class);
        verify(tasks).saveAndFlush(sent.capture());
        assertThat(sent.getValue().getHostId()).isEqualTo("broker-1");
        assertThat(sent.getValue().getCommand()).isEqualTo("JAVA_UPGRADE");
        assertThat(sent.getValue().getChecksum()).isEqualTo(checksum);
        var parameters = json.valueToTree(readParameters(sent.getValue().getParameters()));
        assertThat(parameters.path("separate_services").asText()).contains("broker.service", "controller.service");
        UUID failedStep = jobs.getSteps(jobId).getFirst().getId();
        verify(jobs).failStep(failedStep, "Kafka verification failed");
        verify(jobs).appendLog(eq(jobId), contains("failed: Kafka verification failed"));
    }

    @Test
    void externalUpgradeUsesExternalTaskAndStopsOnFailure() {
        UUID clusterId=UUID.randomUUID(),artifact=UUID.randomUUID(),jobId=UUID.randomUUID(),taskId=UUID.randomUUID();
        String target="external:"+UUID.randomUUID();
        Cluster cluster=new Cluster();cluster.setId(clusterId);cluster.setKafkaVersion("4.1.0");
        when(externalJava.external(clusterId)).thenReturn(true);
        when(externalJava.cluster(clusterId)).thenReturn(cluster);
        when(externalJava.prepare(clusterId,target,artifact,"21.0.13")).thenReturn(java.util.Map.of("artifact_id",artifact.toString()));
        when(externalJava.enqueue(clusterId,target,artifact,"21.0.13",true)).thenReturn(taskId);
        when(jobs.createJob(any(),anyList())).thenAnswer(call->{Job j=call.getArgument(0);j.setId(jobId);List<JobStep> steps=call.getArgument(1);steps.forEach(s->s.setId(UUID.randomUUID()));when(jobs.getSteps(jobId)).thenReturn(steps);return j;});
        assertThat(handler.schedule(clusterId,artifact,List.of(target),"21.0.13")).isEqualTo(jobId);
        when(awaiter.awaitJavaUpgrade(eq(taskId), any())).thenThrow(new IllegalStateException("External JVM verification failed"));
        Job job=new Job();job.setId(jobId);
        assertThatThrownBy(()->handler.execute(job)).hasMessage("External JVM verification failed");
        verify(externalJava).validateTargets(clusterId,List.of(target));
        verify(jobs).attachAgentTask(any(),eq(taskId));
        verifyNoInteractions(tasks);
        verify(jobs).appendLog(eq(jobId), contains("failed: External JVM verification failed"));
        clearInvocations(jobs);
        Task success = new Task();
        success.setLogOutput("Package verified; system Java and Kafka JVM validated.");
        doAnswer(call -> {
            java.util.function.Consumer<String> progress = call.getArgument(1);
            progress.accept(success.getLogOutput());
            return success;
        }).when(awaiter).awaitJavaUpgrade(eq(taskId), any());
        handler.execute(job);
        verify(jobs).appendLog(eq(jobId), contains(success.getLogOutput()));
        verify(jobs).completeStep(any(), eq(success.getLogOutput()));
    }

    private ClusterServiceAssignment bindHost(Cluster cluster, String hostId, UUID artifactId, String version, String checksum) {
        Host host = new Host();
        host.setId(hostId);
        host.setHostIp("192.0.2.191");
        host.setClusterId(cluster.getId());
        host.setAgentVersion("addnode.9.java-upgrade.1.java-system.1.java-separate.1");
        when(hosts.findById(hostId)).thenReturn(Optional.of(host));
        when(hostStatus.agentConnectivityStatus(host)).thenReturn("ONLINE");

        var service = new ClusterServiceAssignment();
        service.setCluster(cluster);
        service.setHostId(hostId);
        service.setRole("broker");
        when(assignments.findLiveAssignmentsForHost(hostId)).thenReturn(List.of(service));

        var parcel = new HostParcel();
        parcel.setStatus("DISTRIBUTED");
        parcel.setServiceType("JAVA");
        parcel.setVersion(version);
        parcel.setChecksum(checksum);
        parcel.setParcelDir("/srv/apps/tantor/parcels");
        when(parcels.findFirstByHostIdAndArtifactIdOrderByCreatedAtDescIdDesc(hostId, artifactId)).thenReturn(Optional.of(parcel));
        return service;
    }

    @Test
    void quorumRecoveryMustFinishBeforeDispatchingAnotherHost() {
        UUID clusterId=UUID.randomUUID(),artifact=UUID.randomUUID(),jobId=UUID.randomUUID();
        String first="external:"+UUID.randomUUID(),second="external:"+UUID.randomUUID();
        UUID task1=UUID.randomUUID(),task2=UUID.randomUUID();
        var cluster=new Cluster();cluster.setId(clusterId);cluster.setKafkaVersion("4.1.0");
        when(externalJava.external(clusterId)).thenReturn(true);when(externalJava.cluster(clusterId)).thenReturn(cluster);
        for(String host:List.of(first,second))when(externalJava.prepare(clusterId,host,artifact,"21.0.13")).thenReturn(java.util.Map.of());
        when(externalJava.enqueue(clusterId,first,artifact,"21.0.13",true)).thenReturn(task1);
        when(externalJava.enqueue(clusterId,second,artifact,"21.0.13",true)).thenReturn(task2);
        when(jobs.createJob(any(),anyList())).thenAnswer(call->{Job j=call.getArgument(0);j.setId(jobId);List<JobStep> steps=call.getArgument(1);steps.forEach(s->s.setId(UUID.randomUUID()));when(jobs.getSteps(jobId)).thenReturn(steps);return j;});
        var plan=new JavaUpgradeRollingPolicy.Plan(clusterId,"native",java.util.Map.of(),java.util.Set.of(101,102,103));
        when(rolling.begin(eq(clusterId),anyList())).thenReturn(plan);
        when(rolling.next(eq(plan),anyList())).thenAnswer(call->((List<JobStep>)call.getArgument(1)).getFirst());
        Task success=new Task();success.setLogOutput("Java verified");
        when(awaiter.awaitJavaUpgrade(any(),any())).thenReturn(success);
        doThrow(new IllegalStateException("quorum catch-up failed")).when(rolling).awaitRecovery(plan);
        handler.schedule(clusterId,artifact,List.of(first,second),"21.0.13");
        Job job=new Job();job.setId(jobId);
        assertThatThrownBy(()->handler.execute(job)).hasMessage("quorum catch-up failed");
        var order=inOrder(externalJava,awaiter,rolling,jobs);
        order.verify(externalJava).enqueue(clusterId,first,artifact,"21.0.13",true);
        order.verify(awaiter).awaitJavaUpgrade(eq(task1),any());
        order.verify(rolling).awaitRecovery(plan);
        verify(externalJava,never()).enqueue(clusterId,second,artifact,"21.0.13",true);
        verify(jobs,never()).completeStep(any(),any());
        verify(jobs).failStep(any(),eq("quorum catch-up failed"));
        verify(recovery).compensate(eq(job),eq(clusterId),anyList(),any(RuntimeException.class));
    }

    @Test
    void resumesCheckpointedRecoveryInsteadOfDispatchingAnotherUpgrade() throws Exception {
        UUID clusterId=UUID.randomUUID();Job job=new Job();job.setId(UUID.randomUUID());
        JobStep step=new JobStep();step.setStatus(JobStepStatus.SUCCESS);
        step.setPayload(json.writeValueAsString(java.util.Map.of("clusterId",clusterId,"artifactId",UUID.randomUUID(),"hostId","one","version","21.0.13","kafkaVersion","4.1.0")));
        when(jobs.getSteps(job.getId())).thenReturn(List.of(step));when(recovery.recovering(job)).thenReturn(true);
        doThrow(new JavaUpgradeRecoveryException(true,"restored",null)).when(recovery).compensate(eq(job),eq(clusterId),anyList(),any());
        assertThatThrownBy(()->handler.execute(job)).hasMessage("restored");
        verifyNoInteractions(tasks,catalog,externalJava,awaiter,rolling);
    }

    @Test
    void singleHostPostHealthFailureInvokesRecoveryAndNeverCompletesStep() throws Exception {
        UUID clusterId=UUID.randomUUID();Job job=new Job();job.setId(UUID.randomUUID());
        var cluster=new Cluster();cluster.setId(clusterId);cluster.setMode("kraft");cluster.setStatus("SUCCESS");
        cluster.setOriginType("INTERNAL");cluster.setServices(List.of(new ClusterServiceAssignment()));
        when(clusters.findById(clusterId)).thenReturn(Optional.of(cluster));
        var step=new JobStep();step.setId(UUID.randomUUID());step.setTargetId("one");step.setStatus(JobStepStatus.PENDING);
        step.setPayload(json.writeValueAsString(java.util.Map.of("clusterId",clusterId,"artifactId",UUID.randomUUID(),"hostId","one","version","21.0.13","kafkaVersion","4.1.0")));
        when(jobs.getSteps(job.getId())).thenReturn(List.of(step));
        var failure=new RollingRestartWorkflow.PostRestartHealthException(new IllegalStateException("offline partition after restart"));
        doThrow(failure).when(restartWorkflow).executeNode(any(),any(),any(),anyBoolean(),any());
        assertThatThrownBy(()->handler.execute(job)).isSameAs(failure);
        verify(recovery).compensate(eq(job),eq(clusterId),eq(List.of(step)),eq(failure));
        verify(jobs,never()).completeStep(any(),any());
        verifyNoInteractions(tasks,awaiter);
    }

    @Test
    void existingExternalTaskIsAwaitedBeforeSelectingOrDispatchingAnotherHost() throws Exception {
        UUID clusterId=UUID.randomUUID(),taskId=UUID.randomUUID();Job job=new Job();job.setId(UUID.randomUUID());
        var cluster=new Cluster();cluster.setId(clusterId);when(externalJava.external(clusterId)).thenReturn(true);
        when(externalJava.cluster(clusterId)).thenReturn(cluster);
        var pending=new java.util.ArrayList<JobStep>();
        for(String host:List.of("external:one","external:two")) {
            var step=new JobStep();step.setId(UUID.randomUUID());step.setTargetId(host);step.setStatus(JobStepStatus.IN_PROGRESS);
            step.setPayload(json.writeValueAsString(java.util.Map.of("clusterId",clusterId,"artifactId",UUID.randomUUID(),"hostId",host,"version","21.0.13","kafkaVersion","4.1.0")));
            pending.add(step);
        }
        pending.get(1).setExternalKafkaTaskId(taskId);when(jobs.getSteps(job.getId())).thenReturn(pending);
        when(awaiter.awaitJavaUpgrade(eq(taskId),any())).thenThrow(new IllegalStateException("await original external task"));
        assertThatThrownBy(()->handler.execute(job)).hasMessage("await original external task");
        verify(awaiter).awaitJavaUpgrade(eq(taskId),any());
        verify(rolling,never()).next(any(),anyList());
        verify(externalJava,never()).enqueue(any(),anyString(),any(),anyString(),anyBoolean());
        verifyNoInteractions(tasks);
    }

    @Test
    void configurationOnlyAgentResultBlocksSuccessAndNextHostWithoutRollback() throws Exception {
        UUID clusterId=UUID.randomUUID(),taskId=UUID.randomUUID();Job job=new Job();job.setId(UUID.randomUUID());
        var cluster=new Cluster();cluster.setId(clusterId);when(externalJava.external(clusterId)).thenReturn(true);
        when(externalJava.cluster(clusterId)).thenReturn(cluster);
        var steps=new java.util.ArrayList<JobStep>();
        for(String host:List.of("external:one","external:two")) {
            var step=new JobStep();step.setId(UUID.randomUUID());step.setTargetId(host);step.setStatus(JobStepStatus.IN_PROGRESS);
            step.setPayload(json.writeValueAsString(java.util.Map.of("clusterId",clusterId,"artifactId",UUID.randomUUID(),"hostId",host,"version","21.0.13","kafkaVersion","4.1.0")));
            steps.add(step);
        }
        steps.getFirst().setExternalKafkaTaskId(taskId);when(jobs.getSteps(job.getId())).thenReturn(steps);
        var result=new Task();result.setLogOutput("CONFIGURED_PENDING_START_VERIFICATION: controller.service remains stopped\n");
        when(awaiter.awaitJavaUpgrade(eq(taskId),any())).thenReturn(result);
        assertThatThrownBy(()->handler.execute(job)).isInstanceOf(JavaUpgradeAwaitingVerification.class);
        verify(jobs).awaitJavaVerification(eq(steps.getFirst().getId()),contains("controller.service"));
        verify(jobs,never()).completeStep(any(),any());verify(jobs,never()).failStep(any(),any());
        verify(recovery,never()).compensate(any(),any(),anyList(),any());
        verify(rolling,never()).next(any(),anyList());
        verify(externalJava,never()).enqueue(any(),anyString(),any(),anyString(),anyBoolean());
    }

    @Test
    void pendingVerificationCannotRerunUpgradeOrStartServicesOnResume() {
        var job=new Job();job.setId(UUID.randomUUID());var step=new JobStep();step.setStatus(JobStepStatus.PENDING_VERIFICATION);
        when(jobs.getSteps(job.getId())).thenReturn(List.of(step));
        assertThatThrownBy(()->handler.execute(job)).isInstanceOf(JavaUpgradeAwaitingVerification.class);
        verifyNoInteractions(restartWorkflow,tasks,awaiter,externalJava,rolling);
    }

    private java.util.Map<?, ?> readParameters(String value) {
        try { return json.readValue(value, java.util.Map.class); }
        catch (Exception e) { throw new AssertionError(e); }
    }
}
