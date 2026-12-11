package javaupgrade

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func buildTestRPM(t *testing.T, name, version, osName, arch string, withPayload bool) []byte {
	t.Helper()
	var payload []byte
	if withPayload {
		payload = gzipPayload(t, buildValidJDKCpio(version, arch))
	}
	return buildCustomRPM(t, name, version, "1", osName, arch, "cpio", "gzip", payload)
}

func buildCustomRPM(t *testing.T, name, version, release, osName, arch, payloadFormat, payloadCompressor string, payload []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	lead := make([]byte, rpmLeadSize)
	copy(lead[0:4], rpmLeadMagic)
	lead[4] = 4
	binary.BigEndian.PutUint16(lead[6:8], 0)
	binary.BigEndian.PutUint16(lead[8:10], 1)
	copy(lead[10:76], name+"-"+version)
	binary.BigEndian.PutUint16(lead[76:78], 1)
	binary.BigEndian.PutUint16(lead[78:80], 5)
	buf.Write(lead)

	// Signature header (1 INT32 tag + 4 bytes alignment padding).
	sig := buildRPMHeader([]int{1000}, []int{4}, [][]byte{{0, 0, 0, 64}}, true)
	buf.Write(sig)

	var tags []int
	var types []int
	var vals [][]byte
	addStr := func(tag int, val string, include bool) {
		if !include {
			return
		}
		tags = append(tags, tag)
		types = append(types, rpmTypeString)
		vals = append(vals, append([]byte(val), 0))
	}
	addStr(rpmTagName, name, name != "")
	addStr(rpmTagVersion, version, version != "")
	addStr(rpmTagRelease, release, release != "")
	addStr(rpmTagOS, osName, osName != "")
	addStr(rpmTagArch, arch, arch != "")
	addStr(rpmTagPayloadFormat, payloadFormat, payloadFormat != "")
	addStr(rpmTagPayloadCompressor, payloadCompressor, payloadCompressor != "")

	buf.Write(buildRPMHeader(tags, types, vals, false))
	if len(payload) > 0 {
		buf.Write(payload)
	}
	return buf.Bytes()
}

func buildValidJDKCpio(version, arch string) []byte {
	if arch == "" {
		arch = "x86_64"
	}
	releaseBody := []byte(fmt.Sprintf("JAVA_VERSION=%q\nOS_NAME=\"Linux\"\nOS_ARCH=%q\n", version, arch))
	binBody := []byte("#!/bin/sh\necho java\n")
	var out bytes.Buffer
	writeCpioNewcEntry(&out, fmt.Sprintf("./usr/lib/jvm/jdk-%s/release", version), 0100644, releaseBody)
	writeCpioNewcEntry(&out, fmt.Sprintf("./usr/lib/jvm/jdk-%s/bin/java", version), 0100755, binBody)
	writeCpioNewcEntry(&out, "TRAILER!!!", 0, nil)
	return out.Bytes()
}

func buildTruncatedNoTrailerJDKCpio(version, arch string) []byte {
	if arch == "" {
		arch = "x86_64"
	}
	releaseBody := []byte(fmt.Sprintf("JAVA_VERSION=%q\nOS_NAME=\"Linux\"\nOS_ARCH=%q\n", version, arch))
	var out bytes.Buffer
	writeCpioNewcEntry(&out, fmt.Sprintf("./usr/lib/jvm/jdk-%s/release", version), 0100644, releaseBody)
	return out.Bytes()
}

func writeCpioNewcEntry(buf *bytes.Buffer, name string, mode uint32, data []byte) {
	nameBytes := append([]byte(name), 0)
	hdr := fmt.Sprintf("070701%08X%08X%08X%08X%08X%08X%08X%08X%08X%08X%08X%08X%08X",
		1, mode, 0, 0, 1, 0, len(data), 0, 0, 0, 0, len(nameBytes), 0)
	buf.WriteString(hdr)
	buf.Write(nameBytes)
	if pad := (4 - ((110 + len(nameBytes)) % 4)) % 4; pad > 0 {
		buf.Write(make([]byte, pad))
	}
	if len(data) > 0 {
		buf.Write(data)
		if pad := (4 - (len(data) % 4)) % 4; pad > 0 {
			buf.Write(make([]byte, pad))
		}
	}
}

func gzipPayload(t *testing.T, raw []byte) []byte {
	t.Helper()
	var pz bytes.Buffer
	gz := gzip.NewWriter(&pz)
	if _, err := gz.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	return pz.Bytes()
}

func xzPayload(t *testing.T, raw []byte) []byte {
	t.Helper()
	xzBin, err := exec.LookPath("xz")
	if err != nil {
		t.Skip("xz binary not installed")
	}
	cmd := exec.Command(xzBin, "-c")
	cmd.Stdin = bytes.NewReader(raw)
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("xz compress failed: %v", err)
	}
	return out
}

func buildCustomJDKCpio(version, arch string, includeRelease bool, releaseContent string, includeBinJava bool, binJavaMode uint32) []byte {
	if arch == "" {
		arch = "x86_64"
	}
	var out bytes.Buffer
	if includeRelease {
		writeCpioNewcEntry(&out, fmt.Sprintf("./usr/lib/jvm/jdk-%s/release", version), 0100644, []byte(releaseContent))
	}
	if includeBinJava {
		writeCpioNewcEntry(&out, fmt.Sprintf("./usr/lib/jvm/jdk-%s/bin/java", version), binJavaMode, []byte("#!/bin/sh\necho java\n"))
	}
	writeCpioNewcEntry(&out, "TRAILER!!!", 0, nil)
	return out.Bytes()
}

func buildRPMHeader(tags, types []int, vals [][]byte, pad8 bool) []byte {
	var store bytes.Buffer
	idx := make([]byte, len(tags)*rpmIndexEntrySize)
	for i := range tags {
		off := store.Len()
		store.Write(vals[i])
		base := i * rpmIndexEntrySize
		binary.BigEndian.PutUint32(idx[base:base+4], uint32(tags[i]))
		binary.BigEndian.PutUint32(idx[base+4:base+8], uint32(types[i]))
		binary.BigEndian.PutUint32(idx[base+8:base+12], uint32(off))
		binary.BigEndian.PutUint32(idx[base+12:base+16], 1)
	}
	dataSize := store.Len()
	pad := 0
	if pad8 {
		pad = (8 - (dataSize % 8)) % 8
	}
	var out bytes.Buffer
	out.Write(rpmHeaderMagic)
	var counts [8]byte
	binary.BigEndian.PutUint32(counts[0:4], uint32(len(tags)))
	binary.BigEndian.PutUint32(counts[4:8], uint32(dataSize))
	out.Write(counts[:])
	out.Write(idx)
	out.Write(store.Bytes())
	if pad > 0 {
		out.Write(make([]byte, pad))
	}
	return out.Bytes()
}

func buildTestTarGz(t *testing.T, version string) []byte {
	t.Helper()
	var out bytes.Buffer
	gz := gzip.NewWriter(&out)
	tw := tar.NewWriter(gz)
	arch := map[string]string{"amd64": "x86_64", "arm64": "aarch64"}[runtime.GOARCH]
	if arch == "" {
		arch = "x86_64"
	}
	rel := "JAVA_VERSION=\"" + version + "\"\nOS_NAME=\"Linux\"\nOS_ARCH=\"" + arch + "\"\n"
	for _, entry := range []struct {
		name, body string
		mode       int64
	}{{"jdk/release", rel, 0644}, {"jdk/bin/java", "#!/bin/sh\necho java\n", 0755}} {
		if err := tw.WriteHeader(&tar.Header{Name: entry.name, Size: int64(len(entry.body)), Mode: entry.mode, Typeflag: tar.TypeReg}); err != nil {
			t.Fatal(err)
		}
		if _, err := io.WriteString(tw, entry.body); err != nil {
			t.Fatal(err)
		}
	}
	_ = tw.Close()
	_ = gz.Close()
	return out.Bytes()
}

func TestResolveArchiveSpecAndFormatValidation(t *testing.T) {
	id := "00000000-0000-4000-8000-000000000099"
	base := "/srv/apps/tantor/parcels"

	rpmSpec, err := ResolveArchiveSpec(base, id, "temurin-21-jdk-21.0.13-1.x86_64.rpm", "RPM")
	if err != nil {
		t.Fatalf("unexpected error for RPM: %v", err)
	}
	if rpmSpec.Format != PackageFormatRPM || rpmSpec.Ext != ".rpm" || rpmSpec.Path != base+"/.downloads/java-"+id+".rpm" {
		t.Fatalf("unexpected RPM spec: %+v", rpmSpec)
	}

	tarGzSpec, err := ResolveArchiveSpec(base, id, "jdk-21.0.13.tar.gz", "")
	if err != nil {
		t.Fatalf("unexpected error for tar.gz: %v", err)
	}
	if tarGzSpec.Format != PackageFormatTarGz || tarGzSpec.Ext != ".tar.gz" || tarGzSpec.Path != base+"/.downloads/java-"+id+".tar.gz" {
		t.Fatalf("unexpected TAR_GZ spec: %+v", tarGzSpec)
	}

	tgzSpec, err := ResolveArchiveSpec(base, id, "jdk-21.0.13.tgz", "TAR_GZ")
	if err != nil {
		t.Fatalf("unexpected error for tgz: %v", err)
	}
	if tgzSpec.Format != PackageFormatTarGz || tgzSpec.Ext != ".tgz" || tgzSpec.Path != base+"/.downloads/java-"+id+".tgz" {
		t.Fatalf("unexpected TGZ spec: %+v", tgzSpec)
	}

	legacySpec, err := ResolveArchiveSpec(base, id, "", "")
	if err != nil {
		t.Fatalf("unexpected error for legacy metadata: %v", err)
	}
	if legacySpec.Format != PackageFormatTarGz || legacySpec.Path != base+"/.downloads/java-"+id+".tar.gz" {
		t.Fatalf("unexpected legacy spec: %+v", legacySpec)
	}

	// Mismatches and traversal must be rejected.
	for _, bad := range []struct{ file, format string }{
		{"jdk.rpm", "TAR_GZ"},
		{"jdk.tar.gz", "RPM"},
		{"jdk.zip", ""},
		{"../escape.rpm", "RPM"},
		{"jdk.rpm", "UNKNOWN"},
	} {
		if _, err := ResolveArchiveSpec(base, id, bad.file, bad.format); err == nil {
			t.Fatalf("expected invalid spec (%q, %q) to fail", bad.file, bad.format)
		}
	}
}

func TestValidateStagedPackageRejectsFormatMismatch(t *testing.T) {
	dir := t.TempDir()
	rpmBytes := buildTestRPM(t, "temurin-21-jdk", "21.0.13", "linux", "x86_64", true)
	tarBytes := buildTestTarGz(t, "21.0.13")

	rpmFile := filepath.Join(dir, "java.rpm")
	tarFile := filepath.Join(dir, "java.tar.gz")
	if err := os.WriteFile(rpmFile, rpmBytes, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tarFile, tarBytes, 0600); err != nil {
		t.Fatal(err)
	}

	if err := ValidateStagedPackage(rpmFile, PackageFormatRPM, "21.0.13"); err != nil {
		t.Fatalf("valid RPM rejected: %v", err)
	}
	if err := ValidateStagedPackage(tarFile, PackageFormatTarGz, "21.0.13"); err != nil {
		t.Fatalf("valid TAR_GZ rejected: %v", err)
	}
	if err := ValidateStagedPackage(tarFile, PackageFormatRPM, ""); err == nil || !strings.Contains(err.Error(), "gzip/tar") {
		t.Fatalf("tar.gz accepted/unrecognized as RPM mismatch: %v", err)
	}
	if err := ValidateStagedPackage(rpmFile, PackageFormatTarGz, ""); err == nil || !strings.Contains(err.Error(), "RPM") {
		t.Fatalf("RPM accepted/unrecognized as TAR_GZ mismatch: %v", err)
	}

	emptyFile := filepath.Join(dir, "empty.rpm")
	if err := os.WriteFile(emptyFile, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := ValidateStagedPackage(emptyFile, PackageFormatRPM, ""); err == nil {
		t.Fatal("empty RPM accepted")
	}

	noPayload := filepath.Join(dir, "nopayload.rpm")
	if err := os.WriteFile(noPayload, buildTestRPM(t, "temurin-21-jdk", "21.0.13", "linux", "x86_64", false), 0600); err != nil {
		t.Fatal(err)
	}
	if err := ValidateStagedPackage(noPayload, PackageFormatRPM, ""); err == nil || !strings.Contains(err.Error(), "payload") {
		t.Fatalf("header-only RPM without payload accepted: %v", err)
	}

	// Legitimate RPM version-release convention (21.0.13-1 with unrelated Release 21.0.14.el9) passes.
	convRPM := filepath.Join(dir, "conv.rpm")
	if err := os.WriteFile(convRPM, buildCustomRPM(t, "temurin-21-jdk", "21.0.13-1", "21.0.14.el9", "linux", "x86_64", "cpio", "gzip", gzipPayload(t, buildValidJDKCpio("21.0.13", "x86_64"))), 0600); err != nil {
		t.Fatal(err)
	}
	if err := ValidateStagedPackage(convRPM, PackageFormatRPM, "21.0.13"); err != nil {
		t.Fatalf("valid RPM version-release convention rejected: %v", err)
	}

	// Corrupt non-CPIO payload inside gzip stream.
	corruptPayload := filepath.Join(dir, "corrupt-payload.rpm")
	if err := os.WriteFile(corruptPayload, buildCustomRPM(t, "temurin-21-jdk", "21.0.13", "1", "linux", "x86_64", "cpio", "gzip", gzipPayload(t, []byte("arbitrary-non-cpio-bytes"))), 0600); err != nil {
		t.Fatal(err)
	}
	if err := ValidateStagedPackage(corruptPayload, PackageFormatRPM, "21.0.13"); err == nil {
		t.Fatal("RPM with corrupt non-CPIO payload accepted")
	}

	// Truncated CPIO payload missing TRAILER!!!.
	truncPayload := filepath.Join(dir, "truncated-cpio.rpm")
	if err := os.WriteFile(truncPayload, buildCustomRPM(t, "temurin-21-jdk", "21.0.13", "1", "linux", "x86_64", "cpio", "gzip", gzipPayload(t, buildTruncatedNoTrailerJDKCpio("21.0.13", "x86_64"))), 0600); err != nil {
		t.Fatal(err)
	}
	if err := ValidateStagedPackage(truncPayload, PackageFormatRPM, "21.0.13"); err == nil || !strings.Contains(err.Error(), "TRAILER") {
		t.Fatalf("truncated CPIO RPM accepted without TRAILER!!!: %v", err)
	}

	// Supported XZ compression (used by Temurin/RHEL JDK RPMs).
	if xzBin, _ := exec.LookPath("xz"); xzBin != "" {
		validXzRPM := filepath.Join(dir, "temurin-xz.rpm")
		if err := os.WriteFile(validXzRPM, buildCustomRPM(t, "temurin-21-jdk", "21.0.13", "1.el9", "linux", "x86_64", "cpio", "xz", xzPayload(t, buildValidJDKCpio("21.0.13", "x86_64"))), 0600); err != nil {
			t.Fatal(err)
		}
		if err := ValidateStagedPackage(validXzRPM, PackageFormatRPM, "21.0.13"); err != nil {
			t.Fatalf("valid xz RPM rejected: %v", err)
		}
	}

	// Unsupported LZMA compression, corrupt XZ compression, and corrupt gzip compression.
	lzmaRPM := filepath.Join(dir, "lzma.rpm")
	if err := os.WriteFile(lzmaRPM, buildCustomRPM(t, "temurin-21-jdk", "21.0.13", "1", "linux", "x86_64", "cpio", "lzma", []byte{0x5D, 0x00, 0x00, 0x80, 0x00}), 0600); err != nil {
		t.Fatal(err)
	}
	if err := ValidateStagedPackage(lzmaRPM, PackageFormatRPM, "21.0.13"); err == nil || !strings.Contains(err.Error(), "compression") {
		t.Fatalf("unsupported lzma compression RPM accepted: %v", err)
	}

	corruptXzRPM := filepath.Join(dir, "corrupt-xz.rpm")
	if err := os.WriteFile(corruptXzRPM, buildCustomRPM(t, "temurin-21-jdk", "21.0.13", "1", "linux", "x86_64", "cpio", "xz", []byte{0xFD, 0x37, 0x7A, 0x58, 0x5A, 0x00, 0x01}), 0600); err != nil {
		t.Fatal(err)
	}
	if err := ValidateStagedPackage(corruptXzRPM, PackageFormatRPM, "21.0.13"); err == nil {
		t.Fatal("corrupt xz compression RPM accepted")
	}

	corruptGzRPM := filepath.Join(dir, "corrupt-gz.rpm")
	if err := os.WriteFile(corruptGzRPM, buildCustomRPM(t, "temurin-21-jdk", "21.0.13", "1", "linux", "x86_64", "cpio", "gzip", []byte{0x1F, 0x8B, 0x08, 0x00, 0xFF, 0xFF}), 0600); err != nil {
		t.Fatal(err)
	}
	if err := ValidateStagedPackage(corruptGzRPM, PackageFormatRPM, "21.0.13"); err == nil {
		t.Fatal("corrupt gzip compression RPM accepted")
	}

	// RPM version mismatch and missing RPM version metadata.
	if err := ValidateStagedPackage(rpmFile, PackageFormatRPM, "21.0.14"); err == nil || !strings.Contains(err.Error(), "version mismatch") {
		t.Fatalf("RPM version mismatch not rejected: %v", err)
	}
	missingVerRPM := filepath.Join(dir, "missing-ver.rpm")
	if err := os.WriteFile(missingVerRPM, buildCustomRPM(t, "temurin-21-jdk", "", "1", "linux", "x86_64", "cpio", "gzip", gzipPayload(t, buildValidJDKCpio("21.0.13", "x86_64"))), 0600); err != nil {
		t.Fatal(err)
	}
	if err := ValidateStagedPackage(missingVerRPM, PackageFormatRPM, "21.0.13"); err == nil || !strings.Contains(err.Error(), "version") {
		t.Fatalf("RPM missing version tag accepted: %v", err)
	}

	// Missing release file in RPM CPIO payload.
	missingRelRPM := filepath.Join(dir, "missing-release.rpm")
	if err := os.WriteFile(missingRelRPM, buildCustomRPM(t, "temurin-21-jdk", "21.0.13", "1", "linux", "x86_64", "cpio", "gzip", gzipPayload(t, buildCustomJDKCpio("21.0.13", "x86_64", false, "", true, 0100755))), 0600); err != nil {
		t.Fatal(err)
	}
	if err := ValidateStagedPackage(missingRelRPM, PackageFormatRPM, "21.0.13"); err == nil || !strings.Contains(err.Error(), "release") {
		t.Fatalf("RPM missing release file accepted: %v", err)
	}

	// Missing bin/java in RPM CPIO payload.
	missingBinRPM := filepath.Join(dir, "missing-bin-java.rpm")
	if err := os.WriteFile(missingBinRPM, buildCustomRPM(t, "temurin-21-jdk", "21.0.13", "1", "linux", "x86_64", "cpio", "gzip", gzipPayload(t, buildCustomJDKCpio("21.0.13", "x86_64", true, "JAVA_VERSION=\"21.0.13\"\nOS_NAME=\"Linux\"\nOS_ARCH=\"x86_64\"\n", false, 0100755))), 0600); err != nil {
		t.Fatal(err)
	}
	if err := ValidateStagedPackage(missingBinRPM, PackageFormatRPM, "21.0.13"); err == nil || !strings.Contains(err.Error(), "bin/java") {
		t.Fatalf("RPM missing bin/java accepted: %v", err)
	}

	// Non-executable bin/java in RPM CPIO payload.
	nonExecBinRPM := filepath.Join(dir, "nonexec-bin-java.rpm")
	if err := os.WriteFile(nonExecBinRPM, buildCustomRPM(t, "temurin-21-jdk", "21.0.13", "1", "linux", "x86_64", "cpio", "gzip", gzipPayload(t, buildCustomJDKCpio("21.0.13", "x86_64", true, "JAVA_VERSION=\"21.0.13\"\nOS_NAME=\"Linux\"\nOS_ARCH=\"x86_64\"\n", true, 0100644))), 0600); err != nil {
		t.Fatal(err)
	}
	if err := ValidateStagedPackage(nonExecBinRPM, PackageFormatRPM, "21.0.13"); err == nil || !strings.Contains(err.Error(), "executable bin/java") {
		t.Fatalf("RPM with non-executable bin/java accepted: %v", err)
	}

	// Missing OS metadata tag.
	missingOSRPM := filepath.Join(dir, "missing-os.rpm")
	if err := os.WriteFile(missingOSRPM, buildCustomRPM(t, "temurin-21-jdk", "21.0.13", "1", "", "x86_64", "cpio", "gzip", gzipPayload(t, buildValidJDKCpio("21.0.13", "x86_64"))), 0600); err != nil {
		t.Fatal(err)
	}
	if err := ValidateStagedPackage(missingOSRPM, PackageFormatRPM, "21.0.13"); err == nil || !strings.Contains(err.Error(), "operating system") {
		t.Fatalf("RPM missing OS tag accepted: %v", err)
	}

	// Missing architecture metadata tag.
	missingArchRPM := filepath.Join(dir, "missing-arch.rpm")
	if err := os.WriteFile(missingArchRPM, buildCustomRPM(t, "temurin-21-jdk", "21.0.13", "1", "linux", "", "cpio", "gzip", gzipPayload(t, buildValidJDKCpio("21.0.13", "x86_64"))), 0600); err != nil {
		t.Fatal(err)
	}
	if err := ValidateStagedPackage(missingArchRPM, PackageFormatRPM, "21.0.13"); err == nil || !strings.Contains(err.Error(), "architecture") {
		t.Fatalf("RPM missing arch tag accepted: %v", err)
	}

	// Invalid JAVA_VERSION in release metadata.
	invalidRelVerRPM := filepath.Join(dir, "invalid-rel-ver.rpm")
	if err := os.WriteFile(invalidRelVerRPM, buildCustomRPM(t, "temurin-21-jdk", "21.0.13", "1", "linux", "x86_64", "cpio", "gzip", gzipPayload(t, buildCustomJDKCpio("21.0.13", "x86_64", true, "JAVA_VERSION=\"not-a-java-version\"\nOS_NAME=\"Linux\"\nOS_ARCH=\"x86_64\"\n", true, 0100755))), 0600); err != nil {
		t.Fatal(err)
	}
	if err := ValidateStagedPackage(invalidRelVerRPM, PackageFormatRPM, "21.0.13"); err == nil || !strings.Contains(err.Error(), "JAVA_VERSION") {
		t.Fatalf("RPM with invalid release JAVA_VERSION accepted: %v", err)
	}
}

// The senior engine-specific orchestration fixture is replaced by merge_safety_test.go
// and the existing local preview, separate-service, and durable recovery fixtures.
func TestLegacyStagedTGZFallback(t *testing.T) {
	id := "00000000-0000-4000-8000-000000000001"
	spec, err := ResolveStagedPathForUpgrade("/srv/tantor/parcels", id, "", "", func(path string) bool { return strings.HasSuffix(path, ".tgz") })
	if err != nil || spec.Ext != ".tgz" {
		t.Fatalf("legacy tgz fallback: %+v %v", spec, err)
	}
}

func buildVendorRPM(t *testing.T, name, version, release, vendor, packager, arch, releaseBody string) []byte {
	t.Helper()
	var buf bytes.Buffer
	lead := make([]byte, rpmLeadSize)
	copy(lead[0:4], rpmLeadMagic)
	lead[4] = 4
	binary.BigEndian.PutUint16(lead[6:8], 0)
	binary.BigEndian.PutUint16(lead[8:10], 1)
	copy(lead[10:76], name+"-"+version)
	binary.BigEndian.PutUint16(lead[76:78], 1)
	binary.BigEndian.PutUint16(lead[78:80], 5)
	buf.Write(lead)
	buf.Write(buildRPMHeader([]int{1000}, []int{4}, [][]byte{{0, 0, 0, 64}}, true))

	var tags, types []int
	var vals [][]byte
	addStr := func(tag int, val string) {
		if val == "" {
			return
		}
		tags = append(tags, tag)
		types = append(types, rpmTypeString)
		vals = append(vals, append([]byte(val), 0))
	}
	addStr(rpmTagName, name)
	addStr(rpmTagVersion, version)
	addStr(rpmTagRelease, release)
	addStr(rpmTagVendor, vendor)
	addStr(rpmTagPackager, packager)
	addStr(rpmTagOS, "linux")
	addStr(rpmTagArch, arch)
	addStr(rpmTagPayloadFormat, "cpio")
	addStr(rpmTagPayloadCompressor, "gzip")
	buf.Write(buildRPMHeader(tags, types, vals, false))

	var cpioOut bytes.Buffer
	writeCpioNewcEntry(&cpioOut, fmt.Sprintf("./usr/lib/jvm/jdk-%s/release", version), 0100644, []byte(releaseBody))
	writeCpioNewcEntry(&cpioOut, fmt.Sprintf("./usr/lib/jvm/jdk-%s/bin/java", version), 0100755, []byte("#!/bin/sh\necho java\n"))
	writeCpioNewcEntry(&cpioOut, "TRAILER!!!", 0, nil)
	buf.Write(gzipPayload(t, cpioOut.Bytes()))
	return buf.Bytes()
}

func TestPhase1OracleVendorIdentificationAndPayloadArchConsistency(t *testing.T) {
	dir := t.TempDir()

	oraclePath := filepath.Join(dir, "jdk-21.0.13-oracle.rpm")
	oracleRaw := buildVendorRPM(t, "jdk-21", "21.0.13", "1", "Oracle Corporation", "Oracle Corporation", "x86_64",
		"JAVA_VERSION=\"21.0.13\"\nOS_NAME=\"Linux\"\nOS_ARCH=\"x86_64\"\nIMPLEMENTOR=\"Oracle Corporation\"\n")
	if err := os.WriteFile(oraclePath, oracleRaw, 0600); err != nil {
		t.Fatal(err)
	}
	oracleInfo, err := InspectRPMArchive(oraclePath, "21.0.13")
	if err != nil {
		t.Fatalf("InspectRPMArchive(oracle) failed: %v", err)
	}
	if got := ClassifyRPMJDKVendor(oracleInfo); got != RPMVendorOracle {
		t.Fatalf("expected %s, got %s", RPMVendorOracle, got)
	}
	if err := ValidateRPMVendorPolicy(oracleInfo, "oracle"); err != nil {
		t.Fatalf("expected oracle policy to accept Oracle JDK RPM: %v", err)
	}

	temurinPath := filepath.Join(dir, "temurin.rpm")
	temurinRaw := buildVendorRPM(t, "temurin-21-jdk", "21.0.13", "1.el9", "Eclipse Adoptium", "Eclipse Adoptium", "x86_64",
		"JAVA_VERSION=\"21.0.13\"\nOS_NAME=\"Linux\"\nOS_ARCH=\"x86_64\"\nIMPLEMENTOR=\"Eclipse Adoptium\"\n")
	if err := os.WriteFile(temurinPath, temurinRaw, 0600); err != nil {
		t.Fatal(err)
	}
	temurinInfo, err := InspectRPMArchive(temurinPath, "21.0.13")
	if err != nil {
		t.Fatalf("InspectRPMArchive(temurin) failed: %v", err)
	}
	if got := ClassifyRPMJDKVendor(temurinInfo); got != RPMVendorTemurin {
		t.Fatalf("expected %s, got %s", RPMVendorTemurin, got)
	}
	if err := ValidateRPMVendorPolicy(temurinInfo, "oracle"); err == nil || !strings.Contains(err.Error(), "unapproved RPM JDK vendor") {
		t.Fatalf("expected oracle policy to reject Temurin RPM, got %v", err)
	}
	if err := ValidateRPMVendorPolicy(temurinInfo, "oracle,temurin"); err != nil {
		t.Fatalf("expected multi-vendor policy to accept Temurin RPM: %v", err)
	}

	openJDKPath := filepath.Join(dir, "openjdk.rpm")
	openJDKRaw := buildVendorRPM(t, "java-21-openjdk", "21.0.13", "1.el9", "Red Hat, Inc.", "Red Hat", "x86_64",
		"JAVA_VERSION=\"21.0.13\"\nOS_NAME=\"Linux\"\nOS_ARCH=\"x86_64\"\nIMPLEMENTOR=\"Red Hat, Inc.\"\n")
	if err := os.WriteFile(openJDKPath, openJDKRaw, 0600); err != nil {
		t.Fatal(err)
	}
	openJDKInfo, err := InspectRPMArchive(openJDKPath, "21.0.13")
	if err != nil {
		t.Fatalf("InspectRPMArchive(openjdk) failed: %v", err)
	}
	if got := ClassifyRPMJDKVendor(openJDKInfo); got != RPMVendorOpenJDK {
		t.Fatalf("expected %s, got %s", RPMVendorOpenJDK, got)
	}
	if err := ValidateRPMVendorPolicy(openJDKInfo, "oracle"); err == nil {
		t.Fatalf("expected oracle policy to reject non-Oracle OpenJDK RPM")
	}

	// Missing vendor metadata must never pass an Oracle-only policy.
	unknownPath := filepath.Join(dir, "unknown-vendor.rpm")
	unknownRaw := buildVendorRPM(t, "jdk-21", "21.0.13", "1", "", "", "x86_64",
		"JAVA_VERSION=\"21.0.13\"\nOS_NAME=\"Linux\"\nOS_ARCH=\"x86_64\"\n")
	if err := os.WriteFile(unknownPath, unknownRaw, 0600); err != nil {
		t.Fatal(err)
	}
	unknownInfo, err := InspectRPMArchive(unknownPath, "21.0.13")
	if err != nil {
		t.Fatalf("InspectRPMArchive(unknown) failed: %v", err)
	}
	if err := ValidateRPMVendorPolicy(unknownInfo, "oracle"); err == nil {
		t.Fatalf("expected oracle policy to reject RPM with missing vendor metadata")
	}

	// Wrong package name claiming Oracle vendor must be rejected.
	wrongNamePath := filepath.Join(dir, "wrong-name.rpm")
	wrongNameRaw := buildVendorRPM(t, "custom-app", "21.0.13", "1", "Oracle Corporation", "Oracle Corporation", "x86_64",
		"JAVA_VERSION=\"21.0.13\"\nOS_NAME=\"Linux\"\nOS_ARCH=\"x86_64\"\nIMPLEMENTOR=\"Oracle Corporation\"\n")
	if err := os.WriteFile(wrongNamePath, wrongNameRaw, 0600); err != nil {
		t.Fatal(err)
	}
	wrongNameInfo, err := InspectRPMArchive(wrongNamePath, "21.0.13")
	if err != nil {
		t.Fatalf("InspectRPMArchive(wrong-name) failed: %v", err)
	}
	if err := ValidateRPMVendorPolicy(wrongNameInfo, "oracle"); err == nil || !strings.Contains(err.Error(), "naming policy") {
		t.Fatalf("expected naming policy error, got %v", err)
	}

	// RPM header arch vs JDK payload OS_ARCH mismatch must be rejected.
	archMismatchPath := filepath.Join(dir, "arch-mismatch.rpm")
	archMismatchRaw := buildVendorRPM(t, "jdk-21", "21.0.13", "1", "Oracle Corporation", "Oracle Corporation", "x86_64",
		"JAVA_VERSION=\"21.0.13\"\nOS_NAME=\"Linux\"\nOS_ARCH=\"aarch64\"\nIMPLEMENTOR=\"Oracle Corporation\"\n")
	if err := os.WriteFile(archMismatchPath, archMismatchRaw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := InspectRPMArchive(archMismatchPath, "21.0.13"); err == nil || !strings.Contains(err.Error(), "OS_ARCH") {
		t.Fatalf("expected RPM header vs OS_ARCH mismatch error, got %v", err)
	}
}
