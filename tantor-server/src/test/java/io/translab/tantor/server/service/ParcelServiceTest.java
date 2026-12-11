package io.translab.tantor.server.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.translab.tantor.server.audit.AuditService;
import io.translab.tantor.server.domain.Host;
import io.translab.tantor.server.domain.HostParcel;
import io.translab.tantor.server.domain.Task;
import io.translab.tantor.server.repository.HostParcelRepository;
import io.translab.tantor.server.repository.HostRepository;
import io.translab.tantor.server.repository.TaskRepository;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ParcelServiceTest {

    @Test
    void retainsInitiatorAcrossAsyncCompletionAndRequestsCorrelatedDownloadReceipt() throws Exception {
        Fixture fixture = new Fixture("ONLINE", "ONLINE");
        HostParcel requested = fixture.service.distribute(fixture.artifactId, fixture.request()).getFirst();
        var taskCaptor = org.mockito.ArgumentCaptor.forClass(Task.class);
        verify(fixture.taskRepository).save(taskCaptor.capture());
        Task task = taskCaptor.getValue();
        var parameters = new ObjectMapper().readTree(task.getParameters());
        assertThat(parameters.get("initiated_by").asText()).isEqualTo("admin");
        assertThat(parameters.get("download_context_token").asText()).matches("[0-9a-f-]{36}");
        assertThat(task.getArtifactUrl()).contains("downloadToken="+parameters.get("download_context_token").asText());
        assertThat(parameters.get("target_host_ip").asText()).isEqualTo("192.168.3.191");
        assertThat(requested.getCreatedBy()).isEqualTo("admin");

        task.setStatus("SUCCESS"); task.setLogOutput("Checksum verified successfully");
        when(fixture.auditService.currentActor()).thenReturn("system");
        when(fixture.hostParcelRepository.findFirstByLastTaskIdOrderByCreatedAtDescIdDesc(task.getId()))
                .thenReturn(Optional.of(requested));
        fixture.service.processTaskResult(task);
        verify(fixture.hostParcelRepository).recordDownloadReceipt(task.getId());
        var event = org.mockito.ArgumentCaptor.forClass(HostParcel.class);
        verify(fixture.hostParcelRepository, org.mockito.Mockito.times(2)).save(event.capture());
        assertThat(event.getValue().getCreatedBy()).isEqualTo("admin");
        assertThat(event.getValue().getUpdatedBy()).isEqualTo("admin");
        var details = org.mockito.ArgumentCaptor.forClass(String.class);
        verify(fixture.hostParcelRepository).recordArtifactAudit(org.mockito.ArgumentMatchers.eq("admin"),
                org.mockito.ArgumentMatchers.eq("PARCEL_DISTRIBUTE_SUCCESS"), org.mockito.ArgumentMatchers.anyString(),
                org.mockito.ArgumentMatchers.eq("SUCCESS"), details.capture());
        assertThat(new ObjectMapper().readTree(details.getValue()).get("initiatedBy").asText()).isEqualTo("admin");
        assertThat(new ObjectMapper().readTree(details.getValue()).get("executor").asText()).isEqualTo("agent:" + task.getHostId());
    }

    @Test
    void distributesToOccupiedHostWhenAgentIsConnected() {
        Fixture fixture = new Fixture("OCCUPIED", "ONLINE");

        List<HostParcel> scheduled = fixture.service.distribute(fixture.artifactId, fixture.request());

        assertThat(scheduled).hasSize(1);
        assertThat(scheduled.get(0).getStatus()).isEqualTo("DISTRIBUTING");
        var taskCaptor = org.mockito.ArgumentCaptor.forClass(Task.class);
        verify(fixture.taskRepository).save(taskCaptor.capture());
        assertThat(taskCaptor.getValue().getArtifactUrl())
                .contains("https://artifacts.example/api/v1/artifacts/")
                .doesNotContain("artifact-repository:8081");
    }

    @Test
    void rejectsDistributionWhenAgentIsOffline() {
        Fixture fixture = new Fixture("OCCUPIED", "OFFLINE");

        assertThatThrownBy(() -> fixture.service.distribute(fixture.artifactId, fixture.request()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("agent is not online")
                .hasMessageContaining("OFFLINE");
    }

    @Test
    void distributesJavaWithTheChecksumFromTheApprovedCatalog() {
        Fixture fixture = new Fixture("OCCUPIED", "ONLINE");
        var request = fixture.request();
        request.setServiceType("JAVA");
        request.setVersion("21.0.13");
        String approvedChecksum = "a".repeat(64);
        when(fixture.artifactCatalog.resolveType("JAVA", "21.0.13", fixture.artifactId.toString()))
                .thenReturn(new AddNodeArtifactCatalog.Artifact(fixture.artifactId.toString(), "21.0.13", approvedChecksum));

        var parcel = fixture.service.distribute(fixture.artifactId, request).getFirst();

        var task = org.mockito.ArgumentCaptor.forClass(Task.class);
        verify(fixture.taskRepository).save(task.capture());
        assertThat(parcel.getChecksum()).isEqualTo(approvedChecksum);
        assertThat(task.getValue().getCommand()).isEqualTo("DISTRIBUTE_PARCEL");
        assertThat(task.getValue().getChecksum()).isEqualTo(approvedChecksum);
    }

    @Test
    void distributesRpmAndTarGzWithPreservedExtensionAndPackageFormat() throws Exception {
        Fixture rpmFixture = new Fixture("ONLINE", "ONLINE");
        String approvedChecksum = "c".repeat(64);
        when(rpmFixture.artifactCatalog.resolveType("JAVA", "21.0.13", rpmFixture.artifactId.toString()))
                .thenReturn(new AddNodeArtifactCatalog.Artifact(
                        rpmFixture.artifactId.toString(), "21.0.13", approvedChecksum,
                        "temurin-21-jdk-21.0.13-1.x86_64.rpm", "RPM"));

        var rpmRequest = rpmFixture.request();
        rpmRequest.setServiceType("JAVA");
        rpmRequest.setVersion("21.0.13");
        rpmRequest.setFileName("temurin-21-jdk-21.0.13-1.x86_64.rpm");
        HostParcel rpmParcel = rpmFixture.service.distribute(rpmFixture.artifactId, rpmRequest).getFirst();

        assertThat(rpmParcel.getFileName()).isEqualTo("temurin-21-jdk-21.0.13-1.x86_64.rpm");
        assertThat(rpmParcel.getPackageFormat()).isEqualTo("RPM");

        var taskCaptor = org.mockito.ArgumentCaptor.forClass(Task.class);
        verify(rpmFixture.taskRepository).save(taskCaptor.capture());
        var params = new ObjectMapper().readTree(taskCaptor.getValue().getParameters());
        assertThat(params.get("file_name").asText()).isEqualTo("temurin-21-jdk-21.0.13-1.x86_64.rpm");
        assertThat(params.get("package_format").asText()).isEqualTo("RPM");
        assertThat(params.get("file_name").asText()).doesNotEndWith(".tar.gz");

        Fixture tarFixture = new Fixture("ONLINE", "ONLINE");
        when(tarFixture.artifactCatalog.resolveType("JAVA", "21.0.13", tarFixture.artifactId.toString()))
                .thenReturn(new AddNodeArtifactCatalog.Artifact(
                        tarFixture.artifactId.toString(), "21.0.13", approvedChecksum,
                        "OpenJDK21U-jdk_x64_linux_21.0.13.tar.gz", "TAR_GZ"));
        var tarRequest = tarFixture.request();
        tarRequest.setServiceType("JAVA");
        tarRequest.setVersion("21.0.13");
        tarRequest.setFileName("OpenJDK21U-jdk_x64_linux_21.0.13.tar.gz");
        HostParcel tarParcel = tarFixture.service.distribute(tarFixture.artifactId, tarRequest).getFirst();

        assertThat(tarParcel.getFileName()).isEqualTo("OpenJDK21U-jdk_x64_linux_21.0.13.tar.gz");
        assertThat(tarParcel.getPackageFormat()).isEqualTo("TAR_GZ");
        var tarCaptor = org.mockito.ArgumentCaptor.forClass(Task.class);
        verify(tarFixture.taskRepository).save(tarCaptor.capture());
        var tarParams = new ObjectMapper().readTree(tarCaptor.getValue().getParameters());
        assertThat(tarParams.get("file_name").asText()).isEqualTo("OpenJDK21U-jdk_x64_linux_21.0.13.tar.gz");
        assertThat(tarParams.get("package_format").asText()).isEqualTo("TAR_GZ");
    }

    @Test
    void rejectsInconsistentFormatMetadataDuringJavaDistribution() {
        Fixture fixture = new Fixture("ONLINE", "ONLINE");
        when(fixture.artifactCatalog.resolveType("JAVA", "21.0.13", fixture.artifactId.toString()))
                .thenReturn(new AddNodeArtifactCatalog.Artifact(
                        fixture.artifactId.toString(), "21.0.13", "d".repeat(64),
                        "temurin-21-jdk.rpm", "RPM"));

        var mismatch = fixture.request();
        mismatch.setServiceType("JAVA");
        mismatch.setVersion("21.0.13");
        mismatch.setFileName("temurin-21-jdk.tar.gz");

        assertThatThrownBy(() -> fixture.service.distribute(fixture.artifactId, mismatch))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("conflicts");

        var badFmt = fixture.request();
        badFmt.setServiceType("JAVA");
        badFmt.setVersion("21.0.13");
        badFmt.setFileName("temurin-21-jdk.rpm");
        badFmt.setPackageFormat("TAR_GZ");

        assertThatThrownBy(() -> fixture.service.distribute(fixture.artifactId, badFmt))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("differs");
    }

    private static final class Fixture {
        private final UUID artifactId = UUID.randomUUID();
        private final String hostId = "occupied-host";
        private final HostParcelRepository hostParcelRepository = mock(HostParcelRepository.class);
        private final HostRepository hostRepository = mock(HostRepository.class);
        private final TaskRepository taskRepository = mock(TaskRepository.class);
        private final HostStatusService hostStatusService = mock(HostStatusService.class);
        private final AuditService auditService = mock(AuditService.class);
        private final AddNodeArtifactCatalog artifactCatalog = mock(AddNodeArtifactCatalog.class);
        private final ParcelService service;

        private Fixture(String lifecycleStatus, String connectivityStatus) {
            Host host = new Host();
            host.setId(hostId);
            host.setHostname(hostId);
            host.setHostIp("192.168.3.191");
            host.setStatus(lifecycleStatus);

            when(hostRepository.findById(hostId)).thenReturn(Optional.of(host));
            when(hostStatusService.agentConnectivityStatus(host)).thenReturn(connectivityStatus);
            when(hostParcelRepository.findFirstByHostIdAndArtifactIdOrderByCreatedAtDescIdDesc(hostId, artifactId))
                    .thenReturn(Optional.empty());
            when(taskRepository.save(any(Task.class))).thenAnswer(invocation -> {
                Task task = invocation.getArgument(0);
                task.setId(UUID.randomUUID());
                return task;
            });
            when(hostParcelRepository.save(any(HostParcel.class))).thenAnswer(invocation -> {
                HostParcel parcel = invocation.getArgument(0);
                parcel.setId(UUID.randomUUID());
                return parcel;
            });
            when(auditService.currentActor()).thenReturn("admin");

            service = new ParcelService(hostParcelRepository, hostRepository, taskRepository,
                    new ObjectMapper(), hostStatusService, auditService, artifactRepositoryProperties(),
                    artifactCatalog, mock(ExternalJavaUpgradeService.class));
        }

        private io.translab.tantor.server.config.ArtifactRepositoryProperties artifactRepositoryProperties() {
            var properties = new io.translab.tantor.server.config.ArtifactRepositoryProperties();
            properties.setInternalUrl(java.net.URI.create("http://artifact-repository:8081"));
            properties.setPublicUrl(java.net.URI.create("https://artifacts.example"));
            return properties;
        }

        private ParcelService.ParcelActionRequest request() {
            ParcelService.ParcelActionRequest request = new ParcelService.ParcelActionRequest();
            request.setHostIds(List.of(hostId));
            request.setChecksum("abc123");
            request.setServiceType("KAFKA");
            request.setVersion("3.9.2");
            request.setFileName("kafka.tgz");
            request.setParcelDir("/srv/apps/tantor/parcels");
            return request;
        }
    }
}
