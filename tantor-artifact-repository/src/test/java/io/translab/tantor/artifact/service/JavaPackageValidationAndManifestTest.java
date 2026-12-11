package io.translab.tantor.artifact.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.translab.tantor.artifact.config.StorageProperties;
import io.translab.tantor.artifact.domain.Artifact;
import io.translab.tantor.artifact.domain.ArtifactStatus;
import io.translab.tantor.artifact.domain.ServiceType;
import io.translab.tantor.artifact.dto.ArtifactResponse;
import io.translab.tantor.artifact.dto.ManifestDto;
import io.translab.tantor.artifact.exception.PackageValidationException;
import io.translab.tantor.artifact.repository.ArtifactJpaRepository;
import org.apache.commons.compress.archivers.cpio.CpioArchiveEntry;
import org.apache.commons.compress.archivers.cpio.CpioArchiveOutputStream;
import org.apache.commons.compress.archivers.cpio.CpioConstants;
import org.apache.commons.compress.archivers.tar.TarArchiveEntry;
import org.apache.commons.compress.archivers.tar.TarArchiveOutputStream;
import org.apache.commons.compress.compressors.bzip2.BZip2CompressorOutputStream;
import org.apache.commons.compress.compressors.gzip.GzipCompressorOutputStream;
import org.apache.commons.compress.compressors.xz.XZCompressorOutputStream;
import org.apache.commons.compress.compressors.zstandard.ZstdCompressorOutputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class JavaPackageValidationAndManifestTest {

    @TempDir
    Path tempDir;

    @Test
    void acceptsValidRpmTarGzAndTgzJavaPackages() throws Exception {
        var scanner = mock(MalwareScanner.class);
        var validator = new PackageValidator(new StorageProperties(), scanner);

        Path rpm = tempDir.resolve("jdk-21.0.13-linux-x64.rpm");
        Files.write(rpm, validRpmBytes("temurin-21-jdk", "21.0.13", "linux", "x86_64", true));
        validator.validate(rpm, ServiceType.JAVA, "21.0.13", "jdk-21.0.13-linux-x64.rpm");
        verify(scanner).scan(rpm);

        // Legitimate RPM version-release conventions (e.g., 21.0.13+13 with Release: 1.el9 or 21.0.14.el9)
        // match expectedVersion 21.0.13 without comparing unrelated release suffixes.
        Path releaseConventionRpm = tempDir.resolve("jdk-21.0.13-release-conv.rpm");
        Files.write(releaseConventionRpm, customRpmBytes(
                "temurin-21-jdk", "21.0.13+13", "21.0.14.el9", "linux", "x86_64",
                "cpio", "bzip2", validCpioBzip2Payload("21.0.13")));
        validator.validate(releaseConventionRpm, ServiceType.JAVA, "21.0.13", "jdk-21.0.13-release-conv.rpm");
        verify(scanner).scan(releaseConventionRpm);

        // Actual target JDK RPM compression formats (Temurin xz, modern EL/Fedora zstd).
        Path xzRpm = tempDir.resolve("temurin-21.0.13-xz.rpm");
        Files.write(xzRpm, customRpmBytes(
                "temurin-21-jdk", "21.0.13", "1.el9", "linux", "x86_64",
                "cpio", "xz", validCpioXzPayload("21.0.13")));
        validator.validate(xzRpm, ServiceType.JAVA, "21.0.13", "temurin-21.0.13-xz.rpm");
        verify(scanner).scan(xzRpm);

        Path zstdRpm = tempDir.resolve("temurin-21.0.13-zstd.rpm");
        Files.write(zstdRpm, customRpmBytes(
                "temurin-21-jdk", "21.0.13", "1.el9", "linux", "aarch64",
                "cpio", "zstd", validCpioZstdPayload("21.0.13")));
        validator.validate(zstdRpm, ServiceType.JAVA, "21.0.13", "temurin-21.0.13-zstd.rpm");
        verify(scanner).scan(zstdRpm);

        Path targz = tempDir.resolve("jdk-21.0.13.tar.gz");
        Files.write(targz, validJdkTarGzBytes("21.0.13"));
        validator.validate(targz, ServiceType.JAVA, "21.0.13", "jdk-21.0.13.tar.gz");
        verify(scanner).scan(targz);

        Path tgz = tempDir.resolve("jdk-21.0.13.tgz");
        Files.write(tgz, validJdkTarGzBytes("21.0.13"));
        validator.validate(tgz, ServiceType.JAVA, "21.0.13", "jdk-21.0.13.tgz");
        verify(scanner).scan(tgz);
    }

    @Test
    void rejectsInvalidCorruptAndMismatchedPackageFormats() throws Exception {
        var validator = new PackageValidator(new StorageProperties(), mock(MalwareScanner.class));

        Path emptyRpm = tempDir.resolve("empty.rpm");
        Files.write(emptyRpm, new byte[0]);
        assertThatThrownBy(() -> validator.validate(emptyRpm, ServiceType.JAVA, "21.0.13", "empty.rpm"))
                .isInstanceOf(PackageValidationException.class)
                .hasMessageContaining("empty");

        Path corruptRpm = tempDir.resolve("corrupt.rpm");
        Files.write(corruptRpm, "not-an-rpm-binary-payload-at-all".repeat(5).getBytes(StandardCharsets.UTF_8));
        assertThatThrownBy(() -> validator.validate(corruptRpm, ServiceType.JAVA, "21.0.13", "corrupt.rpm"))
                .isInstanceOf(PackageValidationException.class);

        Path tarNamedRpm = tempDir.resolve("misnamed.rpm");
        Files.write(tarNamedRpm, validJdkTarGzBytes("21.0.13"));
        assertThatThrownBy(() -> validator.validate(tarNamedRpm, ServiceType.JAVA, "21.0.13", "misnamed.rpm"))
                .isInstanceOf(PackageValidationException.class)
                .hasMessageContaining("gzip/tar archive");

        Path rpmNamedTarGz = tempDir.resolve("misnamed.tar.gz");
        Files.write(rpmNamedTarGz, validRpmBytes("jdk", "21.0.13", "linux", "x86_64", true));
        assertThatThrownBy(() -> validator.validate(rpmNamedTarGz, ServiceType.JAVA, "21.0.13", "misnamed.tar.gz"))
                .isInstanceOf(PackageValidationException.class)
                .hasMessageContaining("RPM binary");

        Path headerOnlyRpm = tempDir.resolve("no-payload.rpm");
        Files.write(headerOnlyRpm, validRpmBytes("jdk", "21.0.13", "linux", "x86_64", false));
        assertThatThrownBy(() -> validator.validate(headerOnlyRpm, ServiceType.JAVA, "21.0.13", "no-payload.rpm"))
                .isInstanceOf(PackageValidationException.class)
                .hasMessageContaining("payload");

        Path winRpm = tempDir.resolve("windows.rpm");
        Files.write(winRpm, validRpmBytes("jdk", "21.0.13", "windows", "x86_64", true));
        assertThatThrownBy(() -> validator.validate(winRpm, ServiceType.JAVA, "21.0.13", "windows.rpm"))
                .isInstanceOf(PackageValidationException.class)
                .hasMessageContaining("operating system");

        Path kafkaRpm = tempDir.resolve("kafka.rpm");
        Files.write(kafkaRpm, validRpmBytes("kafka", "3.9.2", "linux", "x86_64", true));
        assertThatThrownBy(() -> validator.validate(kafkaRpm, ServiceType.KAFKA, "3.9.2", "kafka.rpm"))
                .isInstanceOf(PackageValidationException.class)
                .hasMessageContaining("Only .tgz and .tar.gz are supported");

        // Valid RPM headers with corrupt non-CPIO bytes inside a valid gzip payload.
        Path nonCpioPayloadRpm = tempDir.resolve("non-cpio.rpm");
        Files.write(nonCpioPayloadRpm, customRpmBytes(
                "jdk", "21.0.13", "1", "linux", "x86_64",
                "cpio", "gzip", gzipBytes("not-a-cpio-archive-at-all".getBytes(StandardCharsets.UTF_8))));
        assertThatThrownBy(() -> validator.validate(nonCpioPayloadRpm, ServiceType.JAVA, "21.0.13", "non-cpio.rpm"))
                .isInstanceOf(PackageValidationException.class);

        // Truncated CPIO payload (valid entry prefix cut off without TRAILER!!!).
        byte[] fullCpio = validCpioBytes("21.0.13");
        byte[] truncatedCpio = java.util.Arrays.copyOf(fullCpio, Math.max(110, fullCpio.length / 2));
        Path truncatedCpioRpm = tempDir.resolve("truncated-cpio.rpm");
        Files.write(truncatedCpioRpm, customRpmBytes(
                "jdk", "21.0.13", "1", "linux", "x86_64",
                "cpio", "gzip", gzipBytes(truncatedCpio)));
        assertThatThrownBy(() -> validator.validate(truncatedCpioRpm, ServiceType.JAVA, "21.0.13", "truncated-cpio.rpm"))
                .isInstanceOf(PackageValidationException.class);

        // Complete first CPIO entry ending cleanly at entry boundary without TRAILER!!!.
        ByteArrayOutputStream noTrailerCpio = new ByteArrayOutputStream();
        byte[] noTrailerBytes;
        try (CpioArchiveOutputStream cpio = new CpioArchiveOutputStream(noTrailerCpio, CpioConstants.FORMAT_NEW)) {
            byte[] bin = "#!/bin/sh\necho java\n".getBytes(StandardCharsets.UTF_8);
            CpioArchiveEntry binEntry = new CpioArchiveEntry(CpioConstants.FORMAT_NEW, "./usr/lib/jvm/jdk-21.0.13/bin/java", bin.length);
            binEntry.setMode(CpioConstants.C_ISREG | 0755);
            cpio.putArchiveEntry(binEntry);
            cpio.write(bin);
            cpio.closeArchiveEntry();
            // Flush/capture before close() writes TRAILER!!! on scope exit.
            noTrailerCpio.flush();
            noTrailerBytes = noTrailerCpio.toByteArray();
        }
        Path missingTrailerRpm = tempDir.resolve("missing-trailer.rpm");
        Files.write(missingTrailerRpm, customRpmBytes(
                "jdk", "21.0.13", "1", "linux", "x86_64",
                "cpio", "gzip", gzipBytes(noTrailerBytes)));
        assertThatThrownBy(() -> validator.validate(missingTrailerRpm, ServiceType.JAVA, "21.0.13", "missing-trailer.rpm"))
                .isInstanceOf(PackageValidationException.class);

        // Matching RPM header version tag but mismatched JDK release JAVA_VERSION inside CPIO payload.
        Path innerReleaseMismatch = tempDir.resolve("inner-release-mismatch.rpm");
        Files.write(innerReleaseMismatch, customRpmBytes(
                "temurin-21-jdk", "21.0.13", "1", "linux", "x86_64",
                "cpio", "gzip", validCpioGzipPayload("17.0.21")));
        assertThatThrownBy(() -> validator.validate(innerReleaseMismatch, ServiceType.JAVA, "21.0.13", "inner-release-mismatch.rpm"))
                .isInstanceOf(PackageValidationException.class)
                .hasMessageContaining("JAVA_VERSION");

        // Unsupported payload compression (lzma), corrupt xz stream, and corrupt declared gzip compression.
        Path lzmaRpm = tempDir.resolve("lzma-unsupported.rpm");
        Files.write(lzmaRpm, customRpmBytes(
                "jdk", "21.0.13", "1", "linux", "x86_64",
                "cpio", "lzma", new byte[]{0x5D, 0x00, 0x00, (byte) 0x80, 0x00}));
        assertThatThrownBy(() -> validator.validate(lzmaRpm, ServiceType.JAVA, "21.0.13", "lzma-unsupported.rpm"))
                .isInstanceOf(PackageValidationException.class)
                .hasMessageContaining("compression");

        Path corruptXzRpm = tempDir.resolve("corrupt-xz.rpm");
        Files.write(corruptXzRpm, customRpmBytes(
                "jdk", "21.0.13", "1", "linux", "x86_64",
                "cpio", "xz", new byte[]{(byte) 0xFD, 0x37, 0x7A, 0x58, 0x5A, 0x00, 0x01, 0x02}));
        assertThatThrownBy(() -> validator.validate(corruptXzRpm, ServiceType.JAVA, "21.0.13", "corrupt-xz.rpm"))
                .isInstanceOf(PackageValidationException.class);

        Path corruptCompressionRpm = tempDir.resolve("corrupt-gzip.rpm");
        Files.write(corruptCompressionRpm, customRpmBytes(
                "jdk", "21.0.13", "1", "linux", "x86_64",
                "cpio", "gzip", new byte[]{0x1F, (byte) 0x8B, 0x08, 0x00, 0x7F, 0x7F, 0x7F}));
        assertThatThrownBy(() -> validator.validate(corruptCompressionRpm, ServiceType.JAVA, "21.0.13", "corrupt-gzip.rpm"))
                .isInstanceOf(PackageValidationException.class);

        // RPM version mismatch.
        Path versionMismatchRpm = tempDir.resolve("version-mismatch.rpm");
        Files.write(versionMismatchRpm, validRpmBytes("temurin-21-jdk", "21.0.14", "linux", "x86_64", true));
        assertThatThrownBy(() -> validator.validate(versionMismatchRpm, ServiceType.JAVA, "21.0.13", "version-mismatch.rpm"))
                .isInstanceOf(PackageValidationException.class)
                .hasMessageContaining("version mismatch");

        // Missing RPM version tag.
        Path missingVersionRpm = tempDir.resolve("missing-version.rpm");
        Files.write(missingVersionRpm, customRpmBytes(
                "temurin-21-jdk", null, "1", "linux", "x86_64",
                "cpio", "gzip", validCpioGzipPayload("21.0.13")));
        assertThatThrownBy(() -> validator.validate(missingVersionRpm, ServiceType.JAVA, "21.0.13", "missing-version.rpm"))
                .isInstanceOf(PackageValidationException.class)
                .hasMessageContaining("version");

        // Missing RPM release file inside CPIO payload.
        Path missingReleaseRpm = tempDir.resolve("missing-release.rpm");
        Files.write(missingReleaseRpm, customRpmBytes(
                "temurin-21-jdk", "21.0.13", "1", "linux", "x86_64",
                "cpio", "gzip", gzipBytes(cpioBytesCustom("21.0.13", false, null, true, 0100755))));
        assertThatThrownBy(() -> validator.validate(missingReleaseRpm, ServiceType.JAVA, "21.0.13", "missing-release.rpm"))
                .isInstanceOf(PackageValidationException.class)
                .hasMessageContaining("release");

        // Missing bin/java binary inside CPIO payload.
        Path missingBinJavaRpm = tempDir.resolve("missing-bin-java.rpm");
        Files.write(missingBinJavaRpm, customRpmBytes(
                "temurin-21-jdk", "21.0.13", "1", "linux", "x86_64",
                "cpio", "gzip", gzipBytes(cpioBytesCustom("21.0.13", true,
                        "JAVA_VERSION=\"21.0.13\"\nOS_NAME=\"Linux\"\nOS_ARCH=\"x86_64\"\n", false, 0100755))));
        assertThatThrownBy(() -> validator.validate(missingBinJavaRpm, ServiceType.JAVA, "21.0.13", "missing-bin-java.rpm"))
                .isInstanceOf(PackageValidationException.class)
                .hasMessageContaining("bin/java");

        // Non-executable bin/java binary inside CPIO payload.
        Path nonExecBinJavaRpm = tempDir.resolve("nonexec-bin-java.rpm");
        Files.write(nonExecBinJavaRpm, customRpmBytes(
                "temurin-21-jdk", "21.0.13", "1", "linux", "x86_64",
                "cpio", "gzip", gzipBytes(cpioBytesCustom("21.0.13", true,
                        "JAVA_VERSION=\"21.0.13\"\nOS_NAME=\"Linux\"\nOS_ARCH=\"x86_64\"\n", true, 0100644))));
        assertThatThrownBy(() -> validator.validate(nonExecBinJavaRpm, ServiceType.JAVA, "21.0.13", "nonexec-bin-java.rpm"))
                .isInstanceOf(PackageValidationException.class)
                .hasMessageContaining("executable bin/java");

        // Missing RPM OS metadata tag.
        Path missingOsRpm = tempDir.resolve("missing-os.rpm");
        Files.write(missingOsRpm, customRpmBytes(
                "temurin-21-jdk", "21.0.13", "1", null, "x86_64",
                "cpio", "gzip", validCpioGzipPayload("21.0.13")));
        assertThatThrownBy(() -> validator.validate(missingOsRpm, ServiceType.JAVA, "21.0.13", "missing-os.rpm"))
                .isInstanceOf(PackageValidationException.class)
                .hasMessageContaining("operating system");

        // Missing RPM architecture metadata tag.
        Path missingArchRpm = tempDir.resolve("missing-arch.rpm");
        Files.write(missingArchRpm, customRpmBytes(
                "temurin-21-jdk", "21.0.13", "1", "linux", null,
                "cpio", "gzip", validCpioGzipPayload("21.0.13")));
        assertThatThrownBy(() -> validator.validate(missingArchRpm, ServiceType.JAVA, "21.0.13", "missing-arch.rpm"))
                .isInstanceOf(PackageValidationException.class)
                .hasMessageContaining("architecture");

        // Invalid Java version in JDK release metadata.
        Path invalidReleaseVersionRpm = tempDir.resolve("invalid-release-ver.rpm");
        Files.write(invalidReleaseVersionRpm, customRpmBytes(
                "temurin-21-jdk", "21.0.13", "1", "linux", "x86_64",
                "cpio", "gzip", gzipBytes(cpioBytesCustom("21.0.13", true,
                        "JAVA_VERSION=\"not-a-java-version\"\nOS_NAME=\"Linux\"\nOS_ARCH=\"x86_64\"\n", true, 0100755))));
        assertThatThrownBy(() -> validator.validate(invalidReleaseVersionRpm, ServiceType.JAVA, "21.0.13", "invalid-release-ver.rpm"))
                .isInstanceOf(PackageValidationException.class)
                .hasMessageContaining("JAVA_VERSION");
    }

    @Test
    void uploadStorageCatalogManifestAndAirGapBundlePreserveRpmAndTarGzFormats() throws Exception {
        Path repoRoot = tempDir.resolve("repo");
        Files.createDirectories(repoRoot);
        StorageProperties props = new StorageProperties();
        props.setBasePath(repoRoot.toString());
        props.setMinimumFreeSpaceBytes(1L);
        StorageService storage = new StorageService(props, new ChecksumService());
        storage.init();

        ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
        ManifestService manifestService = new ManifestService(mapper);
        PackageValidator validator = new PackageValidator(props, mock(MalwareScanner.class));
        ArtifactJpaRepository repo = mock(ArtifactJpaRepository.class);
        when(repo.save(any(Artifact.class))).thenAnswer(inv -> inv.getArgument(0));

        ArtifactService service = new ArtifactService(repo, storage, manifestService, props, validator);

        byte[] rpmBytes = validRpmBytes("temurin-21-jdk", "21.0.13", "linux", "aarch64", true);
        String rpmSha = sha256(rpmBytes);
        Artifact rpmArtifact = service.upload(new ArtifactService.UploadCommand(
                ServiceType.JAVA,
                "jdk-21.0.13-linux-aarch64.rpm",
                "21.0.13",
                null,
                null,
                "jdk-21.0.13-linux-aarch64.rpm",
                "application/octet-stream",
                "JDK RPM",
                rpmSha,
                Map.of(),
                false,
                "tester"
        ), new ByteArrayInputStream(rpmBytes));

        assertThat(rpmArtifact.getStatus()).isEqualTo(ArtifactStatus.AVAILABLE);
        assertThat(rpmArtifact.getFileName()).isEqualTo("jdk-21.0.13-linux-aarch64.rpm");
        assertThat(rpmArtifact.getPackageFormat()).isEqualTo("RPM");
        assertThat(rpmArtifact.getContentType()).isEqualTo("application/x-rpm");
        assertThat(rpmArtifact.getChecksumSha256()).isEqualTo(rpmSha);
        assertThat(Files.readAllBytes(Path.of(rpmArtifact.getFullFilePath()))).isEqualTo(rpmBytes);

        ArtifactResponse response = ArtifactResponse.from(rpmArtifact);
        assertThat(response.fileName()).isEqualTo("jdk-21.0.13-linux-aarch64.rpm");
        assertThat(response.packageFormat()).isEqualTo("RPM");
        assertThat(response.sha256()).isEqualTo(rpmSha);

        // Air-gap bundle export/import preserves RPM format and original filename.
        when(repo.findByStatusAndAction(ArtifactStatus.AVAILABLE, "UPLOAD")).thenReturn(List.of(rpmArtifact));
        AirGapBundleService bundleService = new AirGapBundleService(repo, storage, manifestService, service, mapper, props);
        ByteArrayOutputStream exported = new ByteArrayOutputStream();
        bundleService.export(List.of(), exported);
        int importedCount = bundleService.importBundle(new ByteArrayInputStream(exported.toByteArray()));
        assertThat(importedCount).isEqualTo(1);

        // Conflicting declared package_format fails validation and marks artifact FAILED.
        Artifact mismatched = service.upload(new ArtifactService.UploadCommand(
                ServiceType.JAVA,
                "bad.rpm",
                "21.0.14",
                null,
                null,
                "bad.rpm",
                null,
                null,
                null,
                Map.of("package_format", "TAR_GZ"),
                false,
                "tester"
        ), new ByteArrayInputStream(rpmBytes));
        assertThat(mismatched.getStatus()).isEqualTo(ArtifactStatus.FAILED);

        // Legacy manifests/artifacts without packageFormat infer TAR_GZ safely from .tar.gz/.tgz.
        String legacyManifestJson = """
                {
                  "schemaVersion": 1,
                  "serviceType": "JAVA",
                  "name": "legacy-jdk.tar.gz",
                  "version": "17.0.21",
                  "fileName": "legacy-jdk.tar.gz",
                  "sizeBytes": 123,
                  "sha256": "%s",
                  "contentType": "application/gzip",
                  "attributes": {}
                }
                """.formatted("a".repeat(64));
        ManifestDto parsedLegacy = manifestService.fromJson(legacyManifestJson);
        assertThat(parsedLegacy.packageFormat()).isEqualTo("TAR_GZ");

        Artifact legacyRow = new Artifact();
        legacyRow.setId(UUID.randomUUID());
        legacyRow.setServiceType(ServiceType.JAVA);
        legacyRow.setFileName("legacy-jdk.tgz");
        assertThat(legacyRow.getPackageFormat()).isEqualTo("TAR_GZ");
        assertThat(ArtifactResponse.from(legacyRow).packageFormat()).isEqualTo("TAR_GZ");
    }

    private static String sha256(byte[] data) throws Exception {
        byte[] digest = MessageDigest.getInstance("SHA-256").digest(data);
        return HexFormat.of().formatHex(digest);
    }

    static byte[] validJdkTarGzBytes(String version) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (GzipCompressorOutputStream gz = new GzipCompressorOutputStream(out);
             TarArchiveOutputStream tar = new TarArchiveOutputStream(gz)) {
            byte[] release = ("JAVA_VERSION=\"" + version + "\"\nOS_NAME=\"Linux\"\nOS_ARCH=\"x86_64\"\n")
                    .getBytes(StandardCharsets.UTF_8);
            TarArchiveEntry relEntry = new TarArchiveEntry("jdk-" + version + "/release");
            relEntry.setSize(release.length);
            tar.putArchiveEntry(relEntry);
            tar.write(release);
            tar.closeArchiveEntry();

            byte[] bin = "#!/bin/sh\necho java\n".getBytes(StandardCharsets.UTF_8);
            TarArchiveEntry binEntry = new TarArchiveEntry("jdk-" + version + "/bin/java");
            binEntry.setMode(0100755);
            binEntry.setSize(bin.length);
            tar.putArchiveEntry(binEntry);
            tar.write(bin);
            tar.closeArchiveEntry();
            tar.finish();
        }
        return out.toByteArray();
    }

    static byte[] validRpmBytes(String name, String version, String os, String arch, boolean includePayload) throws Exception {
        ByteArrayOutputStream rpm = new ByteArrayOutputStream();
        // 96-byte RPM v4 binary lead.
        byte[] lead = new byte[96];
        lead[0] = (byte) 0xED;
        lead[1] = (byte) 0xAB;
        lead[2] = (byte) 0xEE;
        lead[3] = (byte) 0xDB;
        lead[4] = 4; // major
        lead[5] = 0; // minor
        lead[6] = 0;
        lead[7] = 0; // type = binary
        lead[8] = 0;
        lead[9] = 1; // archnum
        byte[] leadName = (name + "-" + version).getBytes(StandardCharsets.US_ASCII);
        System.arraycopy(leadName, 0, lead, 10, Math.min(leadName.length, 65));
        lead[76] = 0;
        lead[77] = 1; // osnum
        lead[78] = 0;
        lead[79] = 5; // signature header type
        rpm.write(lead);

        // Signature header (1 tag aligned to 8 bytes).
        rpm.write(rpmHeaderBytes(new int[]{1000}, new int[]{4}, new byte[][]{new byte[]{0, 0, 0, 64}}, true));
        // Main header with NAME (1000), VERSION (1001), OS (1021), ARCH (1022).
        rpm.write(rpmHeaderBytes(
                new int[]{1000, 1001, 1021, 1022},
                new int[]{6, 6, 6, 6},
                new byte[][]{
                        cString(name),
                        cString(version),
                        cString(os),
                        cString(arch)
                },
                false));

        if (includePayload) {
            rpm.write(validCpioGzipPayload(version));
        }
        return rpm.toByteArray();
    }

    static byte[] customRpmBytes(
            String name, String version, String release, String os, String arch,
            String payloadFormat, String payloadCompressor, byte[] payloadBytes) throws Exception {
        ByteArrayOutputStream rpm = new ByteArrayOutputStream();
        byte[] lead = new byte[96];
        lead[0] = (byte) 0xED;
        lead[1] = (byte) 0xAB;
        lead[2] = (byte) 0xEE;
        lead[3] = (byte) 0xDB;
        lead[4] = 4;
        lead[5] = 0;
        lead[6] = 0;
        lead[7] = 0;
        lead[8] = 0;
        lead[9] = 1;
        String label = name + (version != null ? "-" + version : "");
        byte[] leadName = label.getBytes(StandardCharsets.US_ASCII);
        System.arraycopy(leadName, 0, lead, 10, Math.min(leadName.length, 65));
        lead[76] = 0;
        lead[77] = 1;
        lead[78] = 0;
        lead[79] = 5;
        rpm.write(lead);

        rpm.write(rpmHeaderBytes(new int[]{1000}, new int[]{4}, new byte[][]{new byte[]{0, 0, 0, 64}}, true));

        var tags = new java.util.ArrayList<Integer>();
        var values = new java.util.ArrayList<byte[]>();
        if (name != null) { tags.add(1000); values.add(cString(name)); }
        if (version != null) { tags.add(1001); values.add(cString(version)); }
        if (release != null) { tags.add(1002); values.add(cString(release)); }
        if (os != null) { tags.add(1021); values.add(cString(os)); }
        if (arch != null) { tags.add(1022); values.add(cString(arch)); }
        if (payloadFormat != null) { tags.add(1124); values.add(cString(payloadFormat)); }
        if (payloadCompressor != null) { tags.add(1125); values.add(cString(payloadCompressor)); }

        int[] tagArr = tags.stream().mapToInt(Integer::intValue).toArray();
        int[] typeArr = new int[tagArr.length];
        java.util.Arrays.fill(typeArr, 6);
        rpm.write(rpmHeaderBytes(tagArr, typeArr, values.toArray(new byte[0][]), false));
        if (payloadBytes != null) {
            rpm.write(payloadBytes);
        }
        return rpm.toByteArray();
    }

    static byte[] validCpioBytes(String version) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (CpioArchiveOutputStream cpio = new CpioArchiveOutputStream(out, CpioConstants.FORMAT_NEW)) {
            byte[] release = ("JAVA_VERSION=\"" + version + "\"\nOS_NAME=\"Linux\"\nOS_ARCH=\"x86_64\"\n")
                    .getBytes(StandardCharsets.UTF_8);
            CpioArchiveEntry relEntry = new CpioArchiveEntry(CpioConstants.FORMAT_NEW, "./usr/lib/jvm/jdk-" + version + "/release", release.length);
            relEntry.setMode(CpioConstants.C_ISREG | 0644);
            cpio.putArchiveEntry(relEntry);
            cpio.write(release);
            cpio.closeArchiveEntry();

            byte[] bin = "#!/bin/sh\necho java\n".getBytes(StandardCharsets.UTF_8);
            CpioArchiveEntry binEntry = new CpioArchiveEntry(CpioConstants.FORMAT_NEW, "./usr/lib/jvm/jdk-" + version + "/bin/java", bin.length);
            binEntry.setMode(CpioConstants.C_ISREG | 0755);
            cpio.putArchiveEntry(binEntry);
            cpio.write(bin);
            cpio.closeArchiveEntry();
            cpio.finish();
        }
        return out.toByteArray();
    }

    static byte[] gzipBytes(byte[] raw) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (GzipCompressorOutputStream gz = new GzipCompressorOutputStream(out)) {
            gz.write(raw);
        }
        return out.toByteArray();
    }

    static byte[] validCpioGzipPayload(String version) throws Exception {
        return gzipBytes(validCpioBytes(version));
    }

    static byte[] validCpioBzip2Payload(String version) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (BZip2CompressorOutputStream bz = new BZip2CompressorOutputStream(out)) {
            bz.write(validCpioBytes(version));
        }
        return out.toByteArray();
    }

    static byte[] validCpioXzPayload(String version) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (XZCompressorOutputStream xz = new XZCompressorOutputStream(out)) {
            xz.write(validCpioBytes(version));
        }
        return out.toByteArray();
    }

    static byte[] validCpioZstdPayload(String version) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (ZstdCompressorOutputStream zstd = new ZstdCompressorOutputStream(out)) {
            zstd.write(validCpioBytes(version));
        }
        return out.toByteArray();
    }

    static byte[] cpioBytesCustom(
            String version, boolean includeRelease, String releaseContent,
            boolean includeBinJava, int binJavaMode) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (CpioArchiveOutputStream cpio = new CpioArchiveOutputStream(out, CpioConstants.FORMAT_NEW)) {
            if (includeRelease) {
                byte[] release = releaseContent.getBytes(StandardCharsets.UTF_8);
                CpioArchiveEntry relEntry = new CpioArchiveEntry(CpioConstants.FORMAT_NEW, "./usr/lib/jvm/jdk-" + version + "/release", release.length);
                relEntry.setMode(CpioConstants.C_ISREG | 0644);
                cpio.putArchiveEntry(relEntry);
                cpio.write(release);
                cpio.closeArchiveEntry();
            }
            if (includeBinJava) {
                byte[] bin = "#!/bin/sh\necho java\n".getBytes(StandardCharsets.UTF_8);
                CpioArchiveEntry binEntry = new CpioArchiveEntry(CpioConstants.FORMAT_NEW, "./usr/lib/jvm/jdk-" + version + "/bin/java", bin.length);
                binEntry.setMode(CpioConstants.C_ISREG | (binJavaMode & 0777));
                cpio.putArchiveEntry(binEntry);
                cpio.write(bin);
                cpio.closeArchiveEntry();
            }
            cpio.finish();
        }
        return out.toByteArray();
    }

    private static byte[] cString(String value) {
        return (value + "\0").getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] rpmHeaderBytes(int[] tags, int[] types, byte[][] values, boolean pad8) {
        ByteArrayOutputStream store = new ByteArrayOutputStream();
        ByteBuffer idx = ByteBuffer.allocate(tags.length * 16).order(ByteOrder.BIG_ENDIAN);
        for (int i = 0; i < tags.length; i++) {
            int offset = store.size();
            store.writeBytes(values[i]);
            idx.putInt(tags[i]);
            idx.putInt(types[i]);
            idx.putInt(offset);
            idx.putInt(1);
        }
        int dataSize = store.size();
        int pad = pad8 ? (8 - (dataSize % 8)) % 8 : 0;
        ByteBuffer out = ByteBuffer.allocate(16 + idx.capacity() + dataSize + pad).order(ByteOrder.BIG_ENDIAN);
        out.put(new byte[]{(byte) 0x8E, (byte) 0xAD, (byte) 0xE8, 0x01, 0, 0, 0, 0});
        out.putInt(tags.length);
        out.putInt(dataSize);
        out.put(idx.array());
        out.put(store.toByteArray());
        out.put(new byte[pad]);
        return out.array();
    }
}
