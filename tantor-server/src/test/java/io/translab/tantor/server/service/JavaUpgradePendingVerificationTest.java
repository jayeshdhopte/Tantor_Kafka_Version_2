package io.translab.tantor.server.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.translab.tantor.server.domain.*;
import io.translab.tantor.server.repository.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class JavaUpgradePendingVerificationTest {
    @Test void executorNeverMarksConfigurationOnlyUpgradeSuccessful() {
        var jobs=mock(JobService.class);var handler=mock(JobHandler.class);
        var job=new Job();job.setId(UUID.randomUUID());job.setType(JobType.JAVA_UPGRADE);job.setStatus(JobStatus.IN_PROGRESS);
        when(jobs.getJob(job.getId())).thenReturn(job);when(handler.supports(JobType.JAVA_UPGRADE)).thenReturn(true);
        doThrow(new JavaUpgradeAwaitingVerification("configuration saved")).when(handler).execute(job);
        new JobExecutor(jobs,List.of(handler)).execute(job.getId(),false);
        verify(jobs).updateJobStatus(job.getId(),JobStatus.PARTIAL_SUCCESS);
        verify(jobs,never()).updateJobStatus(job.getId(),JobStatus.SUCCESS);
        verify(jobs).appendLog(eq(job.getId()),contains("not started automatically"));
        verify(handler,never()).rollback(any());
    }

    @Test void fullyVerifiedUpgradeStillCompletesNormally() {
        var jobs=mock(JobService.class);var handler=mock(JobHandler.class);
        var job=new Job();job.setId(UUID.randomUUID());job.setType(JobType.JAVA_UPGRADE);job.setStatus(JobStatus.IN_PROGRESS);
        when(jobs.getJob(job.getId())).thenReturn(job);when(handler.supports(JobType.JAVA_UPGRADE)).thenReturn(true);
        new JobExecutor(jobs,List.of(handler)).execute(job.getId(),false);
        verify(jobs).updateJobStatus(job.getId(),JobStatus.SUCCESS);
    }

    @Test void pendingStepsArePersistedAndExcludedFromCompletedProgress() throws Exception {
        var repository=mock(JobRepository.class);var steps=mock(JobStepRepository.class);
        var json=new ObjectMapper();var jobs=new JobService(repository,steps,json,mock(ClusterRepository.class),
                mock(ExternalClusterRepository.class),mock(RollingRestartMappingService.class),mock(ConfigChangeMappingService.class));
        var job=new Job();job.setId(UUID.randomUUID());job.setType(JobType.JAVA_UPGRADE);job.setStatus(JobStatus.IN_PROGRESS);
        var step=new JobStep();step.setId(UUID.randomUUID());step.setJob(job);step.setStatus(JobStepStatus.IN_PROGRESS);
        when(repository.findById(job.getId())).thenReturn(Optional.of(job));
        when(steps.findById(step.getId())).thenReturn(Optional.of(step));
        when(steps.findByJobIdOrderByStepOrderAsc(job.getId())).thenReturn(List.of(step));
        jobs.awaitJavaVerification(step.getId(),"CONFIGURED_PENDING_START_VERIFICATION: controller.service");
        assertThat(step.getStatus()).isEqualTo(JobStepStatus.PENDING_VERIFICATION);
        var progress=json.readTree(job.getProgress());
        assertThat(progress.path("currentStep").asInt()).isZero();
        assertThat(progress.path("verificationPending").asBoolean()).isTrue();
        assertThat(progress.path("message").asText()).contains("Awaiting approved Kafka start");
        assertThat(step.getLogs()).contains("CONFIGURED_PENDING_START_VERIFICATION");
    }

    @Test void pendingDetectionDoesNotTreatOrdinaryLogMentionsAsResultMarkers() {
        assertThat(JavaUpgradeAwaitingVerification.reportedBy("CONFIGURED_PENDING_START_VERIFICATION: kafka.service\n")).isTrue();
        assertThat(JavaUpgradeAwaitingVerification.reportedBy("Previous result mentioned CONFIGURED_PENDING_START_VERIFICATION")).isFalse();
        assertThat(JavaUpgradeAwaitingVerification.reportedBy(null)).isFalse();
    }
}
