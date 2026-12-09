package io.translab.tantor.server.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.translab.tantor.server.domain.*;
import io.translab.tantor.server.repository.*;
import org.junit.jupiter.api.Test;
import java.util.*;
import java.util.function.Supplier;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class JavaUpgradeRecoveryCheckpointTest {
 final JobRepository repository=mock(JobRepository.class);
 final JobStepRepository steps=mock(JobStepRepository.class);
 final ObjectMapper json=new ObjectMapper();
 final JobService service=new JobService(repository,steps,json,mock(ClusterRepository.class),mock(ExternalClusterRepository.class),mock(RollingRestartMappingService.class),mock(ConfigChangeMappingService.class));
 final UUID cluster=UUID.randomUUID();
 final Job job=new Job();final JobStep step=new JobStep();
 JavaUpgradeRecoveryCheckpointTest(){
  job.setId(UUID.randomUUID());job.setType(JobType.JAVA_UPGRADE);job.setStatus(JobStatus.IN_PROGRESS);job.setPayload("{\"version\":\"21.0.13\"}");job.setResourceKey("cluster:"+cluster);
  step.setId(UUID.randomUUID());step.setJob(job);
  when(repository.findForUpdateById(job.getId())).thenReturn(Optional.of(job));when(steps.findById(step.getId())).thenReturn(Optional.of(step));
 }
 @Test void queuesSameRecoveryTaskOnlyOnceAndKeepsOriginalBinding() throws Exception {
  UUID original=UUID.randomUUID(),undo=UUID.randomUUID();step.setAgentTaskId(original);
  service.beginJavaRecovery(job.getId(),"failure");
  Supplier<UUID> enqueue=mock(Supplier.class);when(enqueue.get()).thenReturn(undo);
  assertThat(service.queueJavaRecovery(job.getId(),step.getId(),enqueue)).isEqualTo(undo);
  assertThat(service.queueJavaRecovery(job.getId(),step.getId(),enqueue)).isEqualTo(undo);
  verify(enqueue,times(1)).get();assertThat(step.getAgentTaskId()).isEqualTo(original);
  assertThat(json.readTree(job.getPayload()).path("javaRecoveryTasks").path(step.getId().toString()).asText()).isEqualTo(undo.toString());
 }
 @Test void neverQueuesUndoWithoutCheckpointOrExecutingOwner() {
  Supplier<UUID> enqueue=mock(Supplier.class);
  assertThatThrownBy(()->service.queueJavaRecovery(job.getId(),step.getId(),enqueue)).hasMessageContaining("checkpoint missing");
  job.setStatus(JobStatus.SUCCESS);
  assertThatThrownBy(()->service.beginJavaRecovery(job.getId(),"failure")).hasMessageContaining("ownership");
  verifyNoInteractions(enqueue);
 }
 @Test void originalRollingIdentityCannotBeReplaced() {
  var plan=new JavaUpgradeRollingPolicy.Plan(cluster,"original-native",Map.of("one",Set.of(1)),Set.of(1,2,3));
  service.checkpointJavaPlan(job.getId(),plan);service.checkpointJavaPlan(job.getId(),plan);
  var replacement=new JavaUpgradeRollingPolicy.Plan(cluster,"another-cluster",Map.of("one",Set.of(1)),Set.of(1,2,3));
  assertThatThrownBy(()->service.checkpointJavaPlan(job.getId(),replacement)).hasMessageContaining("identity");
 }
 @Test void failedJavaRollbackRetainsClusterMutationReservation() {
  job.setStatus(JobStatus.ROLLBACK_FAILED);
  when(repository.findByResourceKeyAndStatusIn(job.getResourceKey(),List.of(JobStatus.ROLLBACK_FAILED))).thenReturn(List.of(job));
  assertThatThrownBy(()->service.assertClusterMutable(cluster)).isInstanceOf(ClusterOperationConflictException.class).hasMessageContaining("rollback requires review");
 }
 @Test void compensationNeverReportsUpgradeSuccess() {
  for(boolean restored:List.of(true,false)) {
   JobService jobs=mock(JobService.class);JobHandler handler=mock(JobHandler.class);
   when(jobs.getJob(job.getId())).thenReturn(job);when(handler.supports(JobType.JAVA_UPGRADE)).thenReturn(true);
   doThrow(new JavaUpgradeRecoveryException(restored,"recovery result",null)).when(handler).execute(job);
   new JobExecutor(jobs,List.of(handler)).execute(job.getId(),false);
   verify(jobs).updateJobStatus(job.getId(),restored?JobStatus.FAILED:JobStatus.ROLLBACK_FAILED);
   verify(jobs,never()).updateJobStatus(job.getId(),JobStatus.SUCCESS);
  }
 }
}
