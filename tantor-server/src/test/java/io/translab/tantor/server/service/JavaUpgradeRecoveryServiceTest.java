package io.translab.tantor.server.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.translab.tantor.server.domain.*;
import io.translab.tantor.server.repository.*;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import java.time.Instant;
import java.util.*;
import java.util.function.Supplier;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class JavaUpgradeRecoveryServiceTest {
 final JobService jobs=mock(JobService.class);
 final TaskRepository tasks=mock(TaskRepository.class);
 final HostRepository hosts=mock(HostRepository.class);
 final ExternalJavaUpgradeService external=mock(ExternalJavaUpgradeService.class);
 final JavaUpgradeRollingPolicy rolling=mock(JavaUpgradeRollingPolicy.class);
 final AgentTaskAwaiter awaiter=mock(AgentTaskAwaiter.class);
 final ObjectMapper json=new ObjectMapper();
 final JavaUpgradeRecoveryService recovery=spy(new JavaUpgradeRecoveryService(jobs,tasks,hosts,external,rolling,awaiter,mock(JdbcTemplate.class),json));
 final UUID cluster=UUID.randomUUID();
 final Job job=new Job();
 final JavaUpgradeRollingPolicy.Plan plan=new JavaUpgradeRollingPolicy.Plan(cluster,"native-cluster",Map.of("one",Set.of(101),"two",Set.of(102),"three",Set.of(103)),Set.of(101,102,103));
 JavaUpgradeRecoveryServiceTest() throws Exception {
  job.setId(UUID.randomUUID());job.setType(JobType.JAVA_UPGRADE);job.setStatus(JobStatus.IN_PROGRESS);
  job.setPayload(json.writeValueAsString(Map.of("javaRollingPlan",plan)));
  when(jobs.getJob(job.getId())).thenReturn(job);
  when(jobs.queueJavaRecovery(any(),any(),any())).thenAnswer(c->((Supplier<UUID>)c.getArgument(2)).get());
 }
 JobStep step(String host,int seconds,String status,String marker) {
  JobStep s=new JobStep();s.setId(UUID.randomUUID());s.setJob(job);s.setTargetId(host);s.setAgentTaskId(UUID.randomUUID());s.setStatus("SUCCESS".equals(status)?JobStepStatus.SUCCESS:JobStepStatus.FAILED);
  String output=marker==null?"unconfirmed failure":marker+" "+s.getAgentTaskId()+(marker.equals("JAVA_CROSS_RECOVERY")?" /srv/java/.tantor-java-stage-ABC123":"")+"\n";
  var e=new JavaUpgradeRecoveryService.Execution(s,s.getAgentTaskId(),status,output,"{\"cross_host_rollback\":\"true\",\"artifact_id\":\"catalog-id\"}","b".repeat(64),Instant.ofEpochSecond(seconds));
  doReturn(e).when(recovery).execution(s);
  UUID undo=UUID.randomUUID();doReturn(undo).when(recovery).enqueue(eq(cluster),eq(e),anyString());
  Task result=new Task();result.setStatus("SUCCESS");result.setLogOutput("JAVA_CROSS_ROLLBACK_VERIFIED "+s.getAgentTaskId()+"\n");
  when(awaiter.awaitJavaUpgrade(eq(undo),any())).thenReturn(result);
  return s;
 }
 @Test void restoresInReverseDispatchOrderWithQuorumGates() {
  var first=step("one",1,"SUCCESS","JAVA_CROSS_RECOVERY");var second=step("two",2,"SUCCESS","JAVA_CROSS_RECOVERY");var failed=step("three",3,"FAILED","JAVA_CROSS_FAILURE_SAFE");
  assertThatThrownBy(()->recovery.compensate(job,cluster,List.of(first,second,failed),new IllegalStateException("node three failed")))
   .isInstanceOfSatisfying(JavaUpgradeRecoveryException.class,e->assertThat(e.restored()).isTrue());
  var order=inOrder(jobs,rolling,awaiter);
  order.verify(rolling).next(eq(plan),eq(List.of(second)));
  order.verify(jobs).queueJavaRecovery(eq(job.getId()),eq(second.getId()),any());
  order.verify(awaiter).awaitJavaUpgrade(any(),any());order.verify(rolling).awaitRecovery(plan);
  order.verify(jobs).rolledBackStep(eq(second.getId()),anyString());
  order.verify(rolling).next(eq(plan),eq(List.of(first)));
  order.verify(jobs).queueJavaRecovery(eq(job.getId()),eq(first.getId()),any());
  order.verify(awaiter).awaitJavaUpgrade(any(),any());order.verify(rolling).awaitRecovery(plan);
  order.verify(jobs).rolledBackStep(eq(first.getId()),anyString());
 }
 @Test void neverRollsAnotherHostWhenFailedHostRecoveryIsUnknown() {
  var first=step("one",1,"SUCCESS","JAVA_CROSS_RECOVERY");var failed=step("two",2,"FAILED",null);
  assertThatThrownBy(()->recovery.compensate(job,cluster,List.of(first,failed),new IllegalStateException("timeout")))
   .isInstanceOfSatisfying(JavaUpgradeRecoveryException.class,e->assertThat(e.restored()).isFalse()).hasMessageContaining("not confirmed safe");
  verifyNoInteractions(rolling);verify(jobs,never()).queueJavaRecovery(any(),any(),any());
 }
 @Test void restoresEarlierHostWhenExpiredExternalTaskWasProvablyNeverClaimed() {
  var first=step("one",1,"SUCCESS","JAVA_CROSS_RECOVERY");var failed=step("two",2,"FAILED",null);
  var original=recovery.execution(failed);
  doReturn(new JavaUpgradeRecoveryService.Execution(failed,original.taskId(),"FAILED",original.output(),original.parameters(),original.checksum(),original.created(),true)).when(recovery).execution(failed);
  assertThatThrownBy(()->recovery.compensate(job,cluster,List.of(first,failed),new IllegalStateException("unclaimed deadline expired")))
   .isInstanceOfSatisfying(JavaUpgradeRecoveryException.class,e->assertThat(e.restored()).isTrue());
  verify(jobs).queueJavaRecovery(eq(job.getId()),eq(first.getId()),any());
 }
 @Test void stopsCompensationBeforeNextHostIfQuorumFails() {
  var first=step("one",1,"SUCCESS","JAVA_CROSS_RECOVERY");var second=step("two",2,"SUCCESS","JAVA_CROSS_RECOVERY");
  doThrow(new IllegalStateException("voter lag")).when(rolling).awaitRecovery(plan);
  assertThatThrownBy(()->recovery.compensate(job,cluster,List.of(first,second),new IllegalStateException("failure"))).hasMessageContaining("voter lag");
  verify(jobs).queueJavaRecovery(eq(job.getId()),eq(second.getId()),any());
  verify(jobs,never()).queueJavaRecovery(eq(job.getId()),eq(first.getId()),any());
 }
 @Test void resumesQueuedUndoBeforeCheckingQuorumAgain() throws Exception {
  var host=step("one",1,"SUCCESS","JAVA_CROSS_RECOVERY");UUID queued=UUID.randomUUID();
  job.setPayload(json.writeValueAsString(Map.of("javaRollingPlan",plan,"javaRecoveryTasks",Map.of(host.getId().toString(),queued.toString()))));
  doReturn(queued).when(jobs).queueJavaRecovery(eq(job.getId()),eq(host.getId()),any());
  Task restored=new Task();restored.setLogOutput("JAVA_CROSS_ROLLBACK_VERIFIED "+host.getAgentTaskId()+"\n");
  when(awaiter.awaitJavaUpgrade(eq(queued),any())).thenReturn(restored);
  assertThatThrownBy(()->recovery.compensate(job,cluster,List.of(host),new IllegalStateException("backend resumed")))
   .isInstanceOfSatisfying(JavaUpgradeRecoveryException.class,e->assertThat(e.restored()).isTrue());
  verify(rolling,never()).next(any(),any());verify(rolling).awaitRecovery(plan);
  verify(recovery,never()).enqueue(eq(cluster),any(),anyString());
 }
 @Test void skipsAlreadyRestoredAndNoopHostsWithoutRestarting() {
  var restored=step("one",1,"SUCCESS","JAVA_CROSS_RECOVERY");restored.setStatus(JobStepStatus.ROLLED_BACK);
  var noop=step("two",2,"SUCCESS","JAVA_CROSS_NOOP");
  assertThatThrownBy(()->recovery.compensate(job,cluster,List.of(restored,noop),new IllegalStateException("failure")))
   .isInstanceOfSatisfying(JavaUpgradeRecoveryException.class,e->assertThat(e.restored()).isTrue());
  verifyNoInteractions(rolling);verify(jobs,never()).queueJavaRecovery(any(),any(),any());
 }
 @Test void requiresReceiptBeforeDispatchingUndo() {
  var s=step("one",1,"SUCCESS",null);
  assertThatThrownBy(()->recovery.compensate(job,cluster,List.of(s),new IllegalStateException("failure"))).hasMessageContaining("receipt missing");
  verifyNoInteractions(rolling);verify(jobs,never()).queueJavaRecovery(any(),any(),any());
 }
 @Test void oldInternalAgentBlocksMultiHostBeforeChanges() {
  Host h=new Host();h.setAgentVersion("release.java-system.1");when(hosts.findById("one")).thenReturn(Optional.of(h));
  assertThatThrownBy(()->recovery.requireCapabilities(cluster,List.of("one"))).hasMessageContaining(".java-crossrollback.1");
  verifyNoInteractions(tasks);
 }
 @Test void enqueueUsesOriginalParametersAndReceiptNotAnotherUpgradeArtifact() throws Exception {
  JobStep s=new JobStep();s.setTargetId("one");UUID original=UUID.randomUUID();
  var e=new JavaUpgradeRecoveryService.Execution(s,original,"SUCCESS","","{\"cross_host_rollback\":\"true\",\"artifact_id\":\"original-catalog\",\"parcel_dir\":\"/srv/original\"}","a".repeat(64),Instant.now());
  when(tasks.saveAndFlush(any())).thenAnswer(c->{Task t=c.getArgument(0);t.setId(UUID.randomUUID());return t;});
  recovery.enqueue(cluster,e,"/srv/java/.tantor-java-stage-ABC");
  var capture=org.mockito.ArgumentCaptor.forClass(Task.class);verify(tasks).saveAndFlush(capture.capture());
  var p=json.readTree(capture.getValue().getParameters());
  assertThat(p.path("operation").asText()).isEqualTo("ROLLBACK");
  assertThat(p.path("recovery_task_id").asText()).isEqualTo(original.toString());
  assertThat(p.path("artifact_id").asText()).isEqualTo("original-catalog");
  assertThat(p.path("parcel_dir").asText()).isEqualTo("/srv/original");
 }
}
