package io.translab.tantor.artifact.service;

import io.translab.tantor.artifact.domain.PackageFormat;
import io.translab.tantor.artifact.domain.ServiceType;
import io.translab.tantor.artifact.config.StorageProperties;
import io.translab.tantor.artifact.exception.PackageValidationException;
import org.apache.commons.compress.archivers.cpio.CpioArchiveEntry;
import org.apache.commons.compress.archivers.cpio.CpioArchiveInputStream;
import org.apache.commons.compress.archivers.tar.TarArchiveEntry;
import org.apache.commons.compress.archivers.tar.TarArchiveInputStream;
import org.apache.commons.compress.compressors.bzip2.BZip2CompressorInputStream;
import org.apache.commons.compress.compressors.gzip.GzipCompressorInputStream;
import org.apache.commons.compress.compressors.xz.XZCompressorInputStream;
import org.apache.commons.compress.compressors.zstandard.ZstdCompressorInputStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.PushbackInputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

@Service
public class PackageValidator {

    private static final Logger log = LoggerFactory.getLogger(PackageValidator.class);
    private static final byte[] RPM_LEAD_MAGIC = {(byte) 0xED, (byte) 0xAB, (byte) 0xEE, (byte) 0xDB};
    private static final byte[] RPM_HEADER_MAGIC = {(byte) 0x8E, (byte) 0xAD, (byte) 0xE8, 0x01, 0x00, 0x00, 0x00, 0x00};
    private static final int RPM_LEAD_SIZE = 96;
    private static final int RPM_HEADER_INTRO_SIZE = 16;
    private static final int RPM_INDEX_ENTRY_SIZE = 16;
    private static final int RPM_TAG_NAME = 1000;
    private static final int RPM_TAG_VERSION = 1001;
    private static final int RPM_TAG_RELEASE = 1002;
    private static final int RPM_TAG_OS = 1021;
    private static final int RPM_TAG_ARCH = 1022;
    private static final int RPM_TAG_PAYLOADFORMAT = 1124;
    private static final int RPM_TAG_PAYLOADCOMPRESSOR = 1125;
    private static final int RPM_TYPE_STRING = 6;
    private static final int MAX_RPM_SIG_ENTRIES = 1024;
    private static final int MAX_RPM_MAIN_ENTRIES = 16384;
    private static final int MAX_RPM_HEADER_STORE_BYTES = 64 * 1024 * 1024;
    private static final long MAX_CPIO_TRAILING_BYTES = 64 * 1024L;
    private static final Set<String> SUPPORTED_LINUX_RPM_ARCHES = Set.of("x86_64", "amd64", "aarch64", "arm64");
    private static final Pattern JAVA_VERSION_PATTERN = Pattern.compile("^[0-9]+(\\.[0-9]+)*([+~_-][A-Za-z0-9._-]+)?$");

    private final StorageProperties properties;
    private final MalwareScanner malwareScanner;

    public PackageValidator(StorageProperties properties, MalwareScanner malwareScanner) {
        this.properties = properties;
        this.malwareScanner = malwareScanner;
    }

    public void validate(Path archivePath, ServiceType serviceType, String expectedVersion, String fileName) {
        if (serviceType == ServiceType.JMX_EXPORTER) {
            validateJar(archivePath, fileName);
            malwareScanner.scan(archivePath);
            return;
        }

        PackageFormat format = validateArchiveExtension(serviceType, fileName);
        if (format == PackageFormat.RPM) {
            validateRpmPackage(archivePath, expectedVersion);
        } else {
            validateStructureAndVersion(archivePath, serviceType, expectedVersion);
        }
        malwareScanner.scan(archivePath);
    }

    private PackageFormat validateArchiveExtension(ServiceType serviceType, String fileName) {
        PackageFormat format = PackageFormat.fromFileName(fileName).orElse(null);
        if (serviceType == ServiceType.JAVA) {
            if (format != PackageFormat.RPM && format != PackageFormat.TAR_GZ) {
                throw new PackageValidationException("Invalid Java package extension. Only .rpm, .tar.gz, and .tgz are supported.");
            }
            return format;
        }
        if (format != PackageFormat.TAR_GZ) {
            throw new PackageValidationException("Invalid package extension. Only .tgz and .tar.gz are supported.");
        }
        return format;
    }

    private void validateJar(Path jarPath, String fileName) {
        if (fileName == null || !fileName.toLowerCase(java.util.Locale.ROOT).endsWith(".jar")) {
            throw new PackageValidationException("Invalid JMX exporter extension. Only .jar is supported.");
        }

        try (InputStream in = Files.newInputStream(jarPath)) {
            byte[] magic = in.readNBytes(2);
            if (magic.length < 2 || magic[0] != 'P' || magic[1] != 'K') {
                throw new PackageValidationException("Invalid JMX exporter jar. The file is not a valid Java archive.");
            }
        } catch (PackageValidationException e) {
            throw e;
        } catch (Exception e) {
            throw new PackageValidationException("JMX exporter jar validation failed: " + e.getMessage(), e);
        }

        long compressedSize;
        try {
            compressedSize = Math.max(1L, Files.size(jarPath));
        } catch (IOException e) {
            throw new PackageValidationException("Unable to inspect JMX exporter archive size", e);
        }
        long expanded = 0;
        int entries = 0;
        try (ZipInputStream zip = new ZipInputStream(Files.newInputStream(jarPath))) {
            ZipEntry entry;
            byte[] buffer = new byte[8192];
            while ((entry = zip.getNextEntry()) != null) {
                if (++entries > properties.getMaxArchiveEntries()) {
                    throw new PackageValidationException("JAR contains too many entries");
                }
                String name = entry.getName();
                if (name == null || name.startsWith("/") || name.contains("\\")
                        || name.equals("..") || name.startsWith("../") || name.contains("/../")) {
                    throw new PackageValidationException("JAR contains an unsafe entry: " + name);
                }
                int read;
                long entryBytes = 0;
                while ((read = zip.read(buffer)) != -1) {
                    entryBytes += read;
                    expanded += read;
                    if (entryBytes > properties.getMaxArchiveEntryBytes()
                            || expanded > properties.getMaxArchiveExpandedBytes()
                            || expanded / compressedSize > properties.getMaxArchiveCompressionRatio()) {
                        throw new PackageValidationException("JAR expands beyond the configured safety limit");
                    }
                }
            }
        } catch (PackageValidationException e) {
            throw e;
        } catch (Exception e) {
            throw new PackageValidationException("JMX exporter archive validation failed: " + e.getMessage(), e);
        }

        log.info("JMX exporter jar validation passed for {}", jarPath);
    }

    private void validateRpmPackage(Path rpmPath, String expectedVersion) {
        long fileSize;
        try {
            fileSize = Files.size(rpmPath);
        } catch (IOException e) {
            throw new PackageValidationException("Unable to inspect RPM package size", e);
        }
        if (fileSize == 0) {
            throw new PackageValidationException("RPM package is empty.");
        }
        if (fileSize > properties.getMaxUploadBytes()) {
            throw new PackageValidationException("RPM package exceeds the maximum allowed upload size.");
        }
        if (fileSize < RPM_LEAD_SIZE + RPM_HEADER_INTRO_SIZE) {
            throw new PackageValidationException("Invalid or truncated RPM package: header is incomplete.");
        }

        try (InputStream in = Files.newInputStream(rpmPath)) {
            byte[] lead = in.readNBytes(RPM_LEAD_SIZE);
            if (lead.length < RPM_LEAD_SIZE) {
                throw new PackageValidationException("Invalid or truncated RPM lead.");
            }
            if (lead[0] == 0x1F && lead[1] == (byte) 0x8B) {
                throw new PackageValidationException("Invalid RPM package: expected RPM binary header, not a gzip/tar archive.");
            }
            if (!Arrays.equals(lead, 0, 4, RPM_LEAD_MAGIC, 0, 4)) {
                throw new PackageValidationException("Invalid RPM package: missing RPM binary magic bytes.");
            }
            int major = lead[4] & 0xFF;
            if (major != 3 && major != 4) {
                throw new PackageValidationException("Unsupported RPM format version: " + major);
            }
            int rpmType = ((lead[6] & 0xFF) << 8) | (lead[7] & 0xFF);
            if (rpmType != 0) {
                throw new PackageValidationException("Invalid RPM package type: binary RPM package is required.");
            }
            int signatureType = ((lead[78] & 0xFF) << 8) | (lead[79] & 0xFF);
            if (signatureType != 5) {
                throw new PackageValidationException("Unsupported RPM signature header format.");
            }
            String leadName = readNullTerminatedAscii(lead, 10, 66);
            if (leadName.isBlank()) {
                throw new PackageValidationException("Invalid RPM lead: package name is missing.");
            }

            // Signature header (padded to 8-byte boundary before the Main Header).
            RpmHeader sigHeader = readRpmHeader(in, fileSize - RPM_LEAD_SIZE, MAX_RPM_SIG_ENTRIES, true, false);
            long remainingAfterSig = fileSize - RPM_LEAD_SIZE - sigHeader.totalBytesConsumed();
            if (remainingAfterSig < RPM_HEADER_INTRO_SIZE) {
                throw new PackageValidationException("Invalid or truncated RPM package: missing main header.");
            }

            // Main RPM metadata header.
            RpmHeader mainHeader = readRpmHeader(in, remainingAfterSig, MAX_RPM_MAIN_ENTRIES, false, true);
            long remainingPayload = remainingAfterSig - mainHeader.totalBytesConsumed();
            if (remainingPayload <= 0) {
                throw new PackageValidationException("Invalid RPM package: missing package payload.");
            }

            String pkgName = mainHeader.stringTags().get(RPM_TAG_NAME);
            String pkgVersion = mainHeader.stringTags().get(RPM_TAG_VERSION);
            if (pkgName == null || pkgName.isBlank() || pkgVersion == null || pkgVersion.isBlank()) {
                throw new PackageValidationException("Invalid RPM metadata: missing package name or version tags.");
            }
            if (expectedVersion == null || expectedVersion.isBlank()) {
                throw new PackageValidationException("Expected Java version is required for RPM package validation.");
            }
            if (!rpmVersionMatchesExpected(pkgVersion, expectedVersion)) {
                throw new PackageValidationException(
                        String.format("RPM version mismatch: package version '%s' does not match requested Java version '%s'.",
                                pkgVersion.trim(), expectedVersion.trim()));
            }
            String osTag = mainHeader.stringTags().get(RPM_TAG_OS);
            if (osTag == null || osTag.isBlank()) {
                throw new PackageValidationException("Invalid RPM metadata: missing operating system tag.");
            }
            if (!"linux".equalsIgnoreCase(osTag.trim())) {
                throw new PackageValidationException("Unsupported RPM operating system: " + osTag);
            }
            String archTag = mainHeader.stringTags().get(RPM_TAG_ARCH);
            if (archTag == null || archTag.isBlank()) {
                throw new PackageValidationException("Invalid RPM metadata: missing architecture tag.");
            }
            if (!SUPPORTED_LINUX_RPM_ARCHES.contains(archTag.trim().toLowerCase(Locale.ROOT))) {
                throw new PackageValidationException("Unsupported RPM architecture for Linux JDK: " + archTag);
            }
            String payloadFormat = mainHeader.stringTags().get(RPM_TAG_PAYLOADFORMAT);
            if (payloadFormat != null && !payloadFormat.isBlank() && !"cpio".equalsIgnoreCase(payloadFormat.trim())) {
                throw new PackageValidationException("Unsupported RPM payload format: " + payloadFormat);
            }

            validateRpmPayload(in, mainHeader.stringTags().get(RPM_TAG_PAYLOADCOMPRESSOR), expectedVersion);
            log.info("RPM validation passed for {} (package={}, version={}, release={}, expectedVersion={})",
                    rpmPath, pkgName, pkgVersion, mainHeader.stringTags().get(RPM_TAG_RELEASE), expectedVersion);
        } catch (PackageValidationException e) {
            throw e;
        } catch (Exception e) {
            throw new PackageValidationException("RPM package validation failed: " + e.getMessage(), e);
        }
    }

    private void validateRpmPayload(InputStream payloadStream, String declaredCompressor, String expectedVersion) throws IOException {
        CountingInputStream countingIn = new CountingInputStream(new BufferedInputStream(payloadStream));
        PushbackInputStream pushback = new PushbackInputStream(countingIn, 8);
        byte[] magic = pushback.readNBytes(6);
        if (magic.length == 0) {
            throw new PackageValidationException("Invalid RPM package: empty package payload.");
        }
        pushback.unread(magic);

        String normalizedCompressor = declaredCompressor == null ? "" : declaredCompressor.trim().toLowerCase(Locale.ROOT);
        boolean isGzipMagic = magic.length >= 2 && magic[0] == 0x1F && magic[1] == (byte) 0x8B;
        boolean isBzip2Magic = magic.length >= 3 && magic[0] == 'B' && magic[1] == 'Z' && magic[2] == 'h';
        boolean isXzMagic = magic.length >= 6
                && magic[0] == (byte) 0xFD && magic[1] == 0x37 && magic[2] == 0x7A
                && magic[3] == 0x58 && magic[4] == 0x5A && magic[5] == 0x00;
        boolean isZstdMagic = magic.length >= 4
                && magic[0] == 0x28 && magic[1] == (byte) 0xB5 && magic[2] == 0x2F && magic[3] == (byte) 0xFD;

        String selectedCompressor;
        if (!normalizedCompressor.isEmpty()) {
            switch (normalizedCompressor) {
                case "gzip" -> {
                    if (!isGzipMagic) {
                        throw new PackageValidationException("Invalid RPM payload: payload header does not match declared gzip compression.");
                    }
                    selectedCompressor = "gzip";
                }
                case "bzip2" -> {
                    if (!isBzip2Magic) {
                        throw new PackageValidationException("Invalid RPM payload: payload header does not match declared bzip2 compression.");
                    }
                    selectedCompressor = "bzip2";
                }
                case "xz" -> {
                    if (!isXzMagic) {
                        throw new PackageValidationException("Invalid RPM payload: payload header does not match declared xz compression.");
                    }
                    selectedCompressor = "xz";
                }
                case "zstd" -> {
                    if (!isZstdMagic) {
                        throw new PackageValidationException("Invalid RPM payload: payload header does not match declared zstd compression.");
                    }
                    selectedCompressor = "zstd";
                }
                default -> throw new PackageValidationException("Unsupported RPM payload compression format: " + declaredCompressor.trim());
            }
        } else if (isGzipMagic) {
            selectedCompressor = "gzip";
        } else if (isBzip2Magic) {
            selectedCompressor = "bzip2";
        } else if (isXzMagic) {
            selectedCompressor = "xz";
        } else if (isZstdMagic) {
            selectedCompressor = "zstd";
        } else {
            throw new PackageValidationException("Unsupported or corrupt RPM payload compression.");
        }

        try (InputStream decompressed = switch (selectedCompressor) {
            case "bzip2" -> new BZip2CompressorInputStream(pushback);
            case "xz" -> new XZCompressorInputStream(pushback);
            case "zstd" -> new ZstdCompressorInputStream(pushback);
            default -> new GzipCompressorInputStream(pushback);
        };
             SegmentCapturingInputStream segmentStream = new SegmentCapturingInputStream(decompressed, 1024);
             CpioArchiveInputStream cpio = new CpioArchiveInputStream(segmentStream)) {

            int entries = 0;
            long expanded = 0;
            String javaReleaseRoot = null;
            Set<String> javaBinaryRoots = new HashSet<>();
            byte[] buffer = new byte[8192];
            CpioArchiveEntry entry;
            while ((entry = cpio.getNextEntry()) != null) {
                if (++entries > properties.getMaxArchiveEntries()) {
                    throw new PackageValidationException("RPM CPIO payload contains too many entries.");
                }
                rejectUnsafeCpioEntry(entry);
                if (entry.getSize() > properties.getMaxArchiveEntryBytes()) {
                    throw new PackageValidationException("RPM CPIO payload entry exceeds the configured size limit.");
                }

                String entryName = entry.getName();
                String normalizedPath = normalizeCpioPath(entryName);
                boolean isJdkRelease = entry.isRegularFile() && isJdkReleasePath(normalizedPath);
                if (isJdkRelease && javaReleaseRoot != null) {
                    throw new PackageValidationException("Expected one JDK release metadata file in RPM payload.");
                }
                if (entry.isRegularFile() && isJdkBinJavaPath(normalizedPath)
                        && (entry.getMode() & 0111) != 0 && entry.getSize() > 0) {
                    javaBinaryRoots.add(parentPrefix(normalizedPath, "bin/java"));
                }
                ByteArrayOutputStream releaseBytes = isJdkRelease ? new ByteArrayOutputStream() : null;

                int read;
                long entryBytes = 0;
                while ((read = cpio.read(buffer)) != -1) {
                    entryBytes += read;
                    expanded += read;
                    if (entryBytes > properties.getMaxArchiveEntryBytes()
                            || expanded > properties.getMaxArchiveExpandedBytes()) {
                        throw new PackageValidationException("RPM CPIO payload expands beyond the configured size limit.");
                    }
                    long compressed = Math.max(1L, countingIn.getByteCount());
                    if (expanded / compressed > properties.getMaxArchiveCompressionRatio()) {
                        throw new PackageValidationException("RPM payload compression ratio exceeds the configured safety limit.");
                    }
                    if (releaseBytes != null) {
                        if (releaseBytes.size() + read > 16384) {
                            throw new PackageValidationException("RPM JDK release metadata file is unexpectedly large.");
                        }
                        releaseBytes.write(buffer, 0, read);
                    }
                }
                if (entryBytes != entry.getSize()) {
                    throw new PackageValidationException("Truncated RPM CPIO payload entry: " + entryName);
                }

                if (isJdkRelease) {
                    javaReleaseRoot = parentPrefix(normalizedPath, "release");
                    validateRpmReleaseMetadata(releaseBytes == null ? new byte[0] : releaseBytes.toByteArray(), expectedVersion);
                }
                segmentStream.resetSegment();
            }

            if (entries == 0) {
                throw new PackageValidationException("Invalid RPM package: CPIO payload contains no entries.");
            }
            if (!segmentStream.containsCpioTrailer()) {
                throw new PackageValidationException("Invalid RPM package: truncated CPIO payload missing TRAILER!!!.");
            }
            if (javaReleaseRoot == null) {
                throw new PackageValidationException("Invalid RPM package: missing JDK release metadata file in CPIO payload.");
            }
            if (!javaBinaryRoots.contains(javaReleaseRoot)) {
                throw new PackageValidationException("Invalid RPM package: missing executable bin/java binary in JDK directory.");
            }

            // Drain any trailing CPIO block padding so the decompressor verifies trailer checksums/EOF.
            long trailing = 0;
            byte[] drain = new byte[512];
            int n;
            while ((n = decompressed.read(drain)) != -1) {
                trailing += n;
                if (trailing > MAX_CPIO_TRAILING_BYTES) {
                    throw new PackageValidationException("Invalid RPM package: unexpected trailing data after CPIO trailer.");
                }
            }
        }
    }

    private static boolean rpmVersionMatchesExpected(String rpmVersion, String expectedVersion) {
        if (rpmVersion == null || expectedVersion == null) {
            return false;
        }
        String normalizedRpm = normalizeRpmJavaVersion(rpmVersion);
        String normalizedExpected = normalizeRpmJavaVersion(expectedVersion);
        return !normalizedRpm.isEmpty() && normalizedRpm.equals(normalizedExpected);
    }

    private static String normalizeRpmJavaVersion(String rawVersion) {
        String trimmed = rawVersion == null ? "" : rawVersion.trim();
        for (int i = 0; i < trimmed.length(); i++) {
            char c = trimmed.charAt(i);
            if (c == '+' || c == '~' || c == '-' || c == '_') {
                trimmed = trimmed.substring(0, i);
                break;
            }
        }
        return trimmed.trim();
    }

    private static String stripOptionalQuotes(String value) {
        String trimmed = value.trim();
        if (trimmed.length() >= 2 && trimmed.startsWith("\"") && trimmed.endsWith("\"")) {
            return trimmed.substring(1, trimmed.length() - 1).trim();
        }
        return trimmed;
    }

    private static void validateRpmReleaseMetadata(byte[] releaseBytes, String expectedVersion) throws IOException {
        if (releaseBytes.length == 0) {
            throw new PackageValidationException("Invalid RPM package: JDK release metadata file is empty.");
        }
        Properties release = new Properties();
        release.load(new ByteArrayInputStream(releaseBytes));
        String javaVersion = release.getProperty("JAVA_VERSION");
        if (javaVersion == null || javaVersion.isBlank()) {
            throw new PackageValidationException("Invalid RPM JDK release metadata: missing JAVA_VERSION.");
        }
        String cleanJavaVersion = stripOptionalQuotes(javaVersion);
        if (!JAVA_VERSION_PATTERN.matcher(cleanJavaVersion).matches()) {
            throw new PackageValidationException("Invalid RPM JDK release JAVA_VERSION: " + cleanJavaVersion);
        }
        if (!rpmVersionMatchesExpected(cleanJavaVersion, expectedVersion)) {
            throw new PackageValidationException(
                    String.format("RPM JDK release JAVA_VERSION '%s' does not match requested Java version '%s'.",
                            cleanJavaVersion, expectedVersion.trim()));
        }
        String osName = release.getProperty("OS_NAME");
        if (osName != null && !osName.isBlank() && !"linux".equalsIgnoreCase(stripOptionalQuotes(osName))) {
            throw new PackageValidationException("Unsupported OS_NAME in RPM JDK release metadata: " + osName);
        }
        String osArch = release.getProperty("OS_ARCH");
        if (osArch != null && !osArch.isBlank()
                && !SUPPORTED_LINUX_RPM_ARCHES.contains(stripOptionalQuotes(osArch).toLowerCase(Locale.ROOT))) {
            throw new PackageValidationException("Unsupported OS_ARCH in RPM JDK release metadata: " + osArch);
        }
    }

    private static String normalizeCpioPath(String entryName) {
        if (entryName == null) {
            return "";
        }
        String normalized = entryName.trim();
        while (normalized.startsWith("./")) {
            normalized = normalized.substring(2);
        }
        while (normalized.startsWith("/")) {
            normalized = normalized.substring(1);
        }
        return normalized;
    }

    private static boolean isJdkReleasePath(String normalizedPath) {
        return normalizedPath.equals("release") || normalizedPath.endsWith("/release");
    }

    private static boolean isJdkBinJavaPath(String normalizedPath) {
        return normalizedPath.equals("bin/java") || normalizedPath.endsWith("/bin/java");
    }

    private static String parentPrefix(String normalizedPath, String suffix) {
        if (normalizedPath.equals(suffix)) {
            return "";
        }
        return normalizedPath.substring(0, normalizedPath.length() - suffix.length() - 1);
    }

    private static void rejectUnsafeCpioEntry(CpioArchiveEntry entry) {
        String name = entry.getName();
        if (name == null || name.isBlank() || name.contains("\\")
                || name.equals("..") || name.startsWith("../") || name.startsWith("/../") || name.contains("/../")) {
            throw new PackageValidationException("RPM CPIO payload contains an unsafe entry: " + name);
        }
    }

    private RpmHeader readRpmHeader(
            InputStream in, long maxRemainingBytes, int maxEntries, boolean align8Bytes, boolean extractTags) throws IOException {
        byte[] intro = in.readNBytes(RPM_HEADER_INTRO_SIZE);
        if (intro.length < RPM_HEADER_INTRO_SIZE) {
            throw new PackageValidationException("Truncated RPM header section.");
        }
        if (!Arrays.equals(intro, 0, RPM_HEADER_MAGIC.length, RPM_HEADER_MAGIC, 0, RPM_HEADER_MAGIC.length)) {
            throw new PackageValidationException("Invalid RPM header magic bytes.");
        }
        ByteBuffer buf = ByteBuffer.wrap(intro, 8, 8).order(ByteOrder.BIG_ENDIAN);
        long indexCount = Integer.toUnsignedLong(buf.getInt());
        long dataSize = Integer.toUnsignedLong(buf.getInt());
        if (indexCount <= 0 || indexCount > maxEntries) {
            throw new PackageValidationException("RPM header entry count is out of safe bounds: " + indexCount);
        }
        if (dataSize > MAX_RPM_HEADER_STORE_BYTES) {
            throw new PackageValidationException("RPM header data size exceeds safety limit: " + dataSize);
        }
        long indexBytes = indexCount * RPM_INDEX_ENTRY_SIZE;
        long padding = align8Bytes ? (8 - (dataSize % 8)) % 8 : 0;
        long totalBytes = RPM_HEADER_INTRO_SIZE + indexBytes + dataSize + padding;
        if (totalBytes > maxRemainingBytes) {
            throw new PackageValidationException("Corrupt RPM header exceeds package file length.");
        }

        byte[] indexRaw = in.readNBytes((int) indexBytes);
        byte[] storeRaw = in.readNBytes((int) dataSize);
        if (indexRaw.length < indexBytes || storeRaw.length < dataSize) {
            throw new PackageValidationException("Truncated RPM header index or data store.");
        }
        if (padding > 0) {
            byte[] pad = in.readNBytes((int) padding);
            if (pad.length < padding) {
                throw new PackageValidationException("Truncated RPM signature alignment padding.");
            }
        }

        Map<Integer, String> stringTags = new HashMap<>();
        ByteBuffer idxBuf = ByteBuffer.wrap(indexRaw).order(ByteOrder.BIG_ENDIAN);
        for (int i = 0; i < indexCount; i++) {
            int tag = idxBuf.getInt();
            int type = idxBuf.getInt();
            long offset = Integer.toUnsignedLong(idxBuf.getInt());
            idxBuf.getInt(); // count
            if (offset >= dataSize) {
                throw new PackageValidationException("Corrupt RPM header offset out of bounds for tag " + tag);
            }
            if (extractTags && type == RPM_TYPE_STRING
                    && (tag == RPM_TAG_NAME || tag == RPM_TAG_VERSION || tag == RPM_TAG_RELEASE
                    || tag == RPM_TAG_OS || tag == RPM_TAG_ARCH
                    || tag == RPM_TAG_PAYLOADFORMAT || tag == RPM_TAG_PAYLOADCOMPRESSOR)) {
                stringTags.put(tag, readNullTerminatedUtf8(storeRaw, (int) offset));
            }
        }
        return new RpmHeader(totalBytes, stringTags);
    }

    private static String readNullTerminatedAscii(byte[] bytes, int offset, int maxLen) {
        int end = Math.min(bytes.length, offset + maxLen);
        int nul = offset;
        while (nul < end && bytes[nul] != 0) {
            nul++;
        }
        return new String(bytes, offset, nul - offset, StandardCharsets.US_ASCII);
    }

    private static String readNullTerminatedUtf8(byte[] store, int offset) {
        int nul = offset;
        while (nul < store.length && store[nul] != 0) {
            nul++;
        }
        return new String(store, offset, nul - offset, StandardCharsets.UTF_8);
    }

    private record RpmHeader(long totalBytesConsumed, Map<Integer, String> stringTags) {}

    private void validateStructureAndVersion(Path archivePath, ServiceType serviceType, String expectedVersion) {
        boolean isKafka = serviceType == ServiceType.KAFKA;
        boolean foundExpectedVersion = false;
        String javaReleaseRoot = null;
        java.util.Set<String> javaBinaryRoots = new java.util.HashSet<>();
        boolean extractionTestPassed = false;

        try (InputStream magicCheck = Files.newInputStream(archivePath)) {
            byte[] header = magicCheck.readNBytes(4);
            if (header.length == 0) {
                throw new PackageValidationException("Package is empty.");
            }
            if (header.length >= 4 && Arrays.equals(header, 0, 4, RPM_LEAD_MAGIC, 0, 4)) {
                throw new PackageValidationException("Package is an RPM binary; upload it with a .rpm filename instead of .tar.gz/.tgz.");
            }
        } catch (PackageValidationException e) {
            throw e;
        } catch (Exception e) {
            throw new PackageValidationException("Unable to read package header: " + e.getMessage(), e);
        }

        try (CountingInputStream fi = new CountingInputStream(Files.newInputStream(archivePath));
             InputStream bi = new java.io.BufferedInputStream(fi);
             GzipCompressorInputStream gzi = new GzipCompressorInputStream(bi);
             TarArchiveInputStream ti = new TarArchiveInputStream(gzi)) {

            TarArchiveEntry entry;
            int entries = 0;
            long expanded = 0;
            byte[] fileStreamDigest = null;
            String fileStreamName = null;
            byte[] buffer = new byte[8192];
            while ((entry = ti.getNextTarEntry()) != null) {
                if (++entries > properties.getMaxArchiveEntries()) {
                    throw new PackageValidationException("Archive contains too many entries");
                }
                rejectUnsafeEntry(entry, serviceType);
                if (entry.getSize() > properties.getMaxArchiveEntryBytes()) {
                    throw new PackageValidationException("Archive entry exceeds the configured size limit");
                }
                extractionTestPassed = true; // successfully read at least one entry without corruption
                String name = entry.getName();
                
                if (isKafka) {
                    // Check for Kafka jar to verify version
                    if (name.contains("libs/kafka_") && name.endsWith(".jar")) {
                        if (name.contains(expectedVersion)) {
                            foundExpectedVersion = true;
                        }
                    }
                }
                int read;
                long entryBytes = 0;
                if (serviceType == ServiceType.JAVA && entry.isFile()) {
                    String relativeName = name.startsWith("./") ? name.substring(2) : name;
                    String[] parts = relativeName.split("/");
                    if (parts.length == 3 && parts[1].equals("bin") && parts[2].equals("java")) {
                        if ((entry.getMode() & 0111) != 0 && entry.getSize() > 0) {
                            javaBinaryRoots.add(parts[0]);
                        }
                    } else if (parts.length == 2 && parts[1].equals("release")) {
                        if (javaReleaseRoot != null || entry.getSize() > 16384) {
                            throw new PackageValidationException("Expected one JDK release metadata file.");
                        }
                        javaReleaseRoot = parts[0];
                        var release = new java.util.Properties();
                        release.load(new java.io.ByteArrayInputStream(ti.readNBytes((int) entry.getSize())));
                        if (!("\"" + expectedVersion + "\"").equals(release.getProperty("JAVA_VERSION"))
                                || !"\"Linux\"".equals(release.getProperty("OS_NAME"))
                                || !java.util.Set.of("\"x86_64\"", "\"aarch64\"").contains(release.getProperty("OS_ARCH", ""))) {
                            throw new PackageValidationException("JDK metadata must match the selected version and identify a supported Linux architecture.");
                        }
                        expanded += entry.getSize();
                        if (expanded > properties.getMaxArchiveExpandedBytes()) {
                            throw new PackageValidationException("Archive expands beyond the configured size limit");
                        }
                    }
                }
                boolean fileStream = entry.isFile() && Path.of(name).getFileName().toString().startsWith("connect-file-") && name.endsWith(".jar");
                java.security.MessageDigest pluginHash = fileStream ? java.security.MessageDigest.getInstance("SHA-256") : null;
                while ((read = ti.read(buffer)) != -1) {
                    if (pluginHash != null) pluginHash.update(buffer, 0, read);
                    entryBytes += read;
                    expanded += read;
                    if (entryBytes > properties.getMaxArchiveEntryBytes() || expanded > properties.getMaxArchiveExpandedBytes()) {
                        throw new PackageValidationException("Archive expands beyond the configured size limit");
                    }
                    long compressed = Math.max(1L, fi.getByteCount());
                    if (expanded / compressed > properties.getMaxArchiveCompressionRatio()) {
                        throw new PackageValidationException("Archive compression ratio exceeds the configured safety limit");
                    }
                }
                if (pluginHash != null) {
                    byte[] digest = pluginHash.digest();
                    if (fileStreamDigest != null && !java.util.Arrays.equals(fileStreamDigest, digest)) {
                        throw new PackageValidationException("Inconsistent FileStream parcel: " + name + " differs from " + fileStreamName
                                + "; package one runtime-matched FileStream build across libs, share and plugin directories.");
                    }
                    fileStreamDigest = digest;
                    fileStreamName = name;
                }
            }
        } catch (PackageValidationException e) {
            throw e;
        } catch (Exception e) {
            throw new PackageValidationException("Package extraction test failed. The archive may be corrupted: " + e.getMessage(), e);
        }

        if (!extractionTestPassed) {
            throw new PackageValidationException("Package is empty or corrupted.");
        }

        if (serviceType == ServiceType.JAVA && (javaReleaseRoot == null
                || !javaBinaryRoots.equals(java.util.Set.of(javaReleaseRoot)))) {
            throw new PackageValidationException("Expected release metadata and executable bin/java in the same JDK directory.");
        }

        if (isKafka && !foundExpectedVersion) {
            throw new PackageValidationException(
                    String.format("Kafka version detection failed. Expected version '%s' but could not find corresponding kafka jars in the package.", expectedVersion)
            );
        }
        
        log.info("Package structure and version validation passed for {}", archivePath);
    }

    private void rejectUnsafeEntry(TarArchiveEntry entry, ServiceType serviceType) {
        String name = entry.getName();
        if (name == null || name.startsWith("/") || name.startsWith("\\") || name.contains("\\")
                || name.equals("..") || name.startsWith("../") || name.contains("/../")
                || entry.isLink()
                || (entry.isSymbolicLink() && !isJdkLicenseLink(entry, serviceType))
                || !(entry.isFile() || entry.isDirectory() || entry.isSymbolicLink())) {
            throw new PackageValidationException("Archive contains an unsafe entry: " + name);
        }
    }

    private boolean isJdkLicenseLink(TarArchiveEntry entry, ServiceType serviceType) {
        return serviceType == ServiceType.JAVA
                && entry.getName().matches("[A-Za-z0-9.+_-]+/legal/[A-Za-z0-9][A-Za-z0-9._-]*/[A-Za-z0-9][A-Za-z0-9._-]*")
                && entry.getLinkName().matches("\\.\\./[A-Za-z0-9][A-Za-z0-9._-]*/[A-Za-z0-9][A-Za-z0-9._-]*");
    }

    private static final class CountingInputStream extends FilterInputStream {
        private long byteCount;

        private CountingInputStream(InputStream in) { super(in); }

        @Override
        public int read() throws IOException {
            int value = super.read();
            if (value >= 0) byteCount++;
            return value;
        }

        @Override
        public int read(byte[] buffer, int offset, int length) throws IOException {
            int read = super.read(buffer, offset, length);
            if (read > 0) byteCount += read;
            return read;
        }

        private long getByteCount() { return byteCount; }
    }

    private static final class SegmentCapturingInputStream extends FilterInputStream {
        private static final byte[] TRAILER_TOKEN = "TRAILER!!!\0".getBytes(StandardCharsets.US_ASCII);
        private final ByteArrayOutputStream segment = new ByteArrayOutputStream();
        private final int maxCaptureBytes;

        private SegmentCapturingInputStream(InputStream in, int maxCaptureBytes) {
            super(in);
            this.maxCaptureBytes = maxCaptureBytes;
        }

        @Override
        public int read() throws IOException {
            int value = super.read();
            if (value >= 0 && segment.size() < maxCaptureBytes) {
                segment.write(value);
            }
            return value;
        }

        @Override
        public int read(byte[] buffer, int offset, int length) throws IOException {
            int read = super.read(buffer, offset, length);
            if (read > 0 && segment.size() < maxCaptureBytes) {
                int toCopy = Math.min(read, maxCaptureBytes - segment.size());
                segment.write(buffer, offset, toCopy);
            }
            return read;
        }

        private void resetSegment() {
            segment.reset();
        }

        private boolean containsCpioTrailer() {
            byte[] bytes = segment.toByteArray();
            if (bytes.length < 26 + TRAILER_TOKEN.length) {
                return false;
            }
            for (int i = 26; i <= bytes.length - TRAILER_TOKEN.length; i++) {
                if (Arrays.equals(bytes, i, i + TRAILER_TOKEN.length, TRAILER_TOKEN, 0, TRAILER_TOKEN.length)) {
                    return true;
                }
            }
            return false;
        }
    }
}
