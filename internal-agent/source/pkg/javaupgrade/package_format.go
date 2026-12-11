package javaupgrade

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/bzip2"
	"compress/gzip"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	stdpath "path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"io.translab/tantor-agent/internal/taskvalidate"
)

const (
	PackageFormatRPM   = "RPM"
	PackageFormatTarGz = "TAR_GZ"

	rpmLeadSize             = 96
	rpmHeaderIntroSize      = 16
	rpmIndexEntrySize       = 16
	rpmMaxSigEntries        = 1024
	rpmMaxMainEntries       = 16384
	rpmMaxHeaderStore       = 64 * 1024 * 1024
	rpmMaxPackageBytes      = int64(2 << 30)
	rpmMaxArchiveEntries    = 50000
	rpmMaxArchiveEntryBytes = int64(512 << 20)
	rpmMaxArchiveExpanded   = int64(2 << 30)
	rpmMaxCompressionRatio  = int64(100)
	rpmMaxTrailingBytes     = int64(64 * 1024)
	rpmTagName              = 1000
	rpmTagVersion           = 1001
	rpmTagRelease           = 1002
	rpmTagEpoch             = 1003
	rpmTagVendor            = 1011
	rpmTagPackager          = 1015
	rpmTagOS                = 1021
	rpmTagArch              = 1022
	rpmTagPayloadFormat     = 1124
	rpmTagPayloadCompressor = 1125
	rpmTypeInt32            = 4
	rpmTypeString           = 6
)

var (
	rpmLeadMagic     = []byte{0xED, 0xAB, 0xEE, 0xDB}
	rpmHeaderMagic   = []byte{0x8E, 0xAD, 0xE8, 0x01, 0x00, 0x00, 0x00, 0x00}
	safeFileNameRe   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._+-]{0,254}$`)
	rpmJavaVersionRe = regexp.MustCompile(`^[0-9]+(\.[0-9]+)*([+~_-][A-Za-z0-9._-]+)?$`)
)

// ArchiveSpec describes the verified filename, package format, and canonical
// `.downloads` staging path for a Java artifact.
type ArchiveSpec struct {
	Path     string
	FileName string
	Format   string
	Ext      string
}

// NormalizePackageFormat canonicalizes a declared package format string.
func NormalizePackageFormat(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", nil
	}
	normalized := strings.NewReplacer("-", "_", ".", "_").Replace(strings.ToUpper(trimmed))
	switch normalized {
	case "RPM":
		return PackageFormatRPM, nil
	case "TAR_GZ", "TGZ", "TARGZ":
		return PackageFormatTarGz, nil
	default:
		return "", fmt.Errorf("unsupported Java package format %q", raw)
	}
}

// InferFormatFromFileName infers the Java package format and canonical extension
// from an artifact filename.
func InferFormatFromFileName(fileName string) (format string, ext string, err error) {
	trimmed := strings.TrimSpace(fileName)
	if trimmed == "" {
		return "", "", nil
	}
	if strings.ContainsAny(trimmed, "/\\") || trimmed == "." || trimmed == ".." || !safeFileNameRe.MatchString(trimmed) {
		return "", "", fmt.Errorf("invalid Java artifact filename %q", fileName)
	}
	lower := strings.ToLower(trimmed)
	switch {
	case strings.HasSuffix(lower, ".rpm"):
		return PackageFormatRPM, ".rpm", nil
	case strings.HasSuffix(lower, ".tar.gz"):
		return PackageFormatTarGz, ".tar.gz", nil
	case strings.HasSuffix(lower, ".tgz"):
		return PackageFormatTarGz, ".tgz", nil
	default:
		return "", "", fmt.Errorf("unsupported Java package filename %q: expected .rpm, .tar.gz, or .tgz", fileName)
	}
}

// ResolveArchiveSpec validates the parcel directory, artifact UUID, filename,
// and declared package format, returning the deterministic staging path under
// `<base>/.downloads/`. When filename and packageFormat are omitted (legacy callers),
// it preserves `<base>/.downloads/java-<id>.tar.gz`.
func ResolveArchiveSpec(base, id, fileName, packageFormat string) (ArchiveSpec, error) {
	approvedBase, err := taskvalidate.ApprovedPath(base)
	if err != nil || !javaArtifactPattern.MatchString(id) {
		return ArchiveSpec{}, fmt.Errorf("approved parcel directory and artifact UUID required")
	}

	declaredFmt, err := NormalizePackageFormat(packageFormat)
	if err != nil {
		return ArchiveSpec{}, err
	}
	inferredFmt, ext, err := InferFormatFromFileName(fileName)
	if err != nil {
		return ArchiveSpec{}, err
	}

	if declaredFmt != "" && inferredFmt != "" && declaredFmt != inferredFmt {
		return ArchiveSpec{}, fmt.Errorf("declared package format %s does not match filename %q", declaredFmt, fileName)
	}

	effectiveFmt := declaredFmt
	if effectiveFmt == "" {
		effectiveFmt = inferredFmt
	}
	if effectiveFmt == "" {
		effectiveFmt = PackageFormatTarGz
	}

	if ext == "" {
		if effectiveFmt == PackageFormatRPM {
			ext = ".rpm"
		} else {
			ext = ".tar.gz"
		}
	}

	cleanName := strings.TrimSpace(fileName)
	if cleanName == "" {
		cleanName = "java-" + id + ext
	}

	return ArchiveSpec{
		Path:     stdpath.Join(approvedBase, ".downloads", "java-"+id+ext),
		FileName: cleanName,
		Format:   effectiveFmt,
		Ext:      ext,
	}, nil
}

// ResolveStagedPathForUpgrade resolves the staged Java package path and falls back
// cleanly between `.tar.gz` and `.tgz` when legacy tasks omit filename metadata.
func ResolveStagedPathForUpgrade(base, id, fileName, packageFormat string, exists func(string) bool) (ArchiveSpec, error) {
	spec, err := ResolveArchiveSpec(base, id, fileName, packageFormat)
	if err != nil {
		return ArchiveSpec{}, err
	}
	if strings.TrimSpace(fileName) == "" && spec.Format == PackageFormatTarGz && exists != nil && !exists(spec.Path) {
		tgzPath := stdpath.Join(stdpath.Dir(spec.Path), "java-"+id+".tgz")
		if exists(tgzPath) {
			spec.Path = tgzPath
			spec.Ext = ".tgz"
			spec.FileName = stdpath.Base(tgzPath)
		}
	}
	return spec, nil
}

// LegacyRemovePaths returns all deterministic `.downloads` Java staged filenames for
// an artifact UUID when metadata omits extension details on removal.
func LegacyRemovePaths(base, id string) ([]string, error) {
	approvedBase, err := taskvalidate.ApprovedPath(base)
	if err != nil || !javaArtifactPattern.MatchString(id) {
		return nil, fmt.Errorf("approved parcel directory and artifact UUID required")
	}
	return []string{
		filepath.Join(approvedBase, ".downloads", "java-"+id+".tar.gz"),
		filepath.Join(approvedBase, ".downloads", "java-"+id+".tgz"),
		filepath.Join(approvedBase, ".downloads", "java-"+id+".rpm"),
	}, nil
}

// ValidateStagedPackage checks that path's actual binary contents match expectedFormat.
// When expectedVersion is non-empty, RPM metadata and TAR_GZ JDK contents are verified against it.
func ValidateStagedPackage(path, expectedFormat, expectedVersion string) error {
	format, err := NormalizePackageFormat(expectedFormat)
	if err != nil {
		return err
	}
	if format == "" {
		format = PackageFormatTarGz
	}
	switch format {
	case PackageFormatRPM:
		_, err := InspectRPMArchive(path, expectedVersion)
		return err
	case PackageFormatTarGz:
		if err := validateTarGzHeaderAndEntries(path); err != nil {
			return err
		}
		if expectedVersion != "" {
			return InspectArchive(path, expectedVersion)
		}
		return nil
	default:
		return fmt.Errorf("unsupported Java package format %q", format)
	}
}

func validateTarGzHeaderAndEntries(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	magic := make([]byte, 4)
	n, err := io.ReadFull(f, magic)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return err
	}
	if n == 0 {
		return fmt.Errorf("staged archive is empty")
	}
	if n >= 4 && bytes.Equal(magic[:4], rpmLeadMagic) {
		return fmt.Errorf("package format mismatch: binary is an RPM package, expected TAR_GZ archive")
	}
	if n < 2 || magic[0] != 0x1F || magic[1] != 0x8B {
		return fmt.Errorf("staged archive is not a valid gzip/tar.gz package")
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	gz, err := gzip.NewReader(f)
	if err != nil {
		return fmt.Errorf("invalid gzip archive: %w", err)
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	h, err := tr.Next()
	if err != nil || h == nil {
		return fmt.Errorf("tar.gz archive contains no readable entries: %w", err)
	}
	return nil
}

// RPMPackageInfo describes validated RPM header tags and JDK install paths discovered in the payload.
type RPMPackageInfo struct {
	Name               string
	Epoch              string
	Version            string
	Release            string
	Vendor             string
	Packager           string
	Implementor        string
	OS                 string
	Architecture       string
	ReleaseArch        string
	PayloadFormat      string
	PayloadCompressor  string
	JDKHome            string
	JavaBinary         string
	ReleaseJavaVersion string
}

// RPMJDKVendor classifies the JDK RPM supplier from RPM metadata and release IMPLEMENTOR.
type RPMJDKVendor string

const (
	RPMVendorOracle  RPMJDKVendor = "oracle"
	RPMVendorTemurin RPMJDKVendor = "temurin"
	RPMVendorOpenJDK RPMJDKVendor = "openjdk"
	RPMVendorOther   RPMJDKVendor = "other"
	RPMVendorUnknown RPMJDKVendor = "unknown"
)

type rpmPayloadMetadata struct {
	jdkRoot        string
	releaseJavaVer string
	releaseArch    string
	implementor    string
}

// ValidateRPMFile verifies that path is a genuine Linux binary RPM package before staging.
func ValidateRPMFile(path string) error {
	_, err := InspectRPMArchive(path, "")
	return err
}

// InspectRPMArchive validates a staged RPM package and returns its header metadata and JDK install paths.
func InspectRPMArchive(path, expectedVersion string) (RPMPackageInfo, error) {
	info, err := os.Stat(path)
	if err != nil {
		return RPMPackageInfo{}, err
	}
	size := info.Size()
	if size == 0 {
		return RPMPackageInfo{}, fmt.Errorf("RPM package is empty")
	}
	if size > rpmMaxPackageBytes {
		return RPMPackageInfo{}, fmt.Errorf("RPM package exceeds size limit")
	}
	if size < rpmLeadSize+rpmHeaderIntroSize {
		return RPMPackageInfo{}, fmt.Errorf("invalid or truncated RPM package")
	}

	f, err := os.Open(path)
	if err != nil {
		return RPMPackageInfo{}, err
	}
	defer f.Close()

	lead := make([]byte, rpmLeadSize)
	if _, err := io.ReadFull(f, lead); err != nil {
		return RPMPackageInfo{}, fmt.Errorf("invalid or truncated RPM lead: %w", err)
	}
	if lead[0] == 0x1F && lead[1] == 0x8B {
		return RPMPackageInfo{}, fmt.Errorf("package format mismatch: binary is a gzip/tar archive, expected RPM package")
	}
	if !bytes.Equal(lead[:4], rpmLeadMagic) {
		return RPMPackageInfo{}, fmt.Errorf("invalid RPM package: missing RPM magic bytes")
	}
	if lead[4] != 3 && lead[4] != 4 {
		return RPMPackageInfo{}, fmt.Errorf("unsupported RPM major version %d", lead[4])
	}
	if binary.BigEndian.Uint16(lead[6:8]) != 0 {
		return RPMPackageInfo{}, fmt.Errorf("invalid RPM package type: binary RPM required")
	}
	if binary.BigEndian.Uint16(lead[78:80]) != 5 {
		return RPMPackageInfo{}, fmt.Errorf("unsupported RPM signature header format")
	}
	leadName := readCString(lead[10:76], 0)
	if strings.TrimSpace(leadName) == "" {
		return RPMPackageInfo{}, fmt.Errorf("invalid RPM lead: package name missing")
	}

	sigConsumed, _, err := readRPMHeaderSection(f, size-rpmLeadSize, rpmMaxSigEntries, true, false)
	if err != nil {
		return RPMPackageInfo{}, fmt.Errorf("invalid RPM signature header: %w", err)
	}
	rem := size - rpmLeadSize - sigConsumed
	mainConsumed, tags, err := readRPMHeaderSection(f, rem, rpmMaxMainEntries, false, true)
	if err != nil {
		return RPMPackageInfo{}, fmt.Errorf("invalid RPM main header: %w", err)
	}
	if rem-mainConsumed <= 0 {
		return RPMPackageInfo{}, fmt.Errorf("invalid RPM package: missing payload")
	}
	pkgName := strings.TrimSpace(tags[rpmTagName])
	pkgVersion := strings.TrimSpace(tags[rpmTagVersion])
	if pkgName == "" || pkgVersion == "" {
		return RPMPackageInfo{}, fmt.Errorf("invalid RPM metadata: missing name or version tags")
	}
	if strings.TrimSpace(expectedVersion) != "" && !rpmVersionMatchesExpected(pkgVersion, expectedVersion) {
		return RPMPackageInfo{}, fmt.Errorf("RPM version mismatch: package version %q does not match requested Java version %q", pkgVersion, strings.TrimSpace(expectedVersion))
	}
	osTag := strings.TrimSpace(tags[rpmTagOS])
	if osTag == "" {
		return RPMPackageInfo{}, fmt.Errorf("invalid RPM metadata: missing operating system tag")
	}
	if !strings.EqualFold(osTag, "linux") {
		return RPMPackageInfo{}, fmt.Errorf("unsupported RPM operating system %q", osTag)
	}
	archTag := strings.TrimSpace(tags[rpmTagArch])
	if archTag == "" {
		return RPMPackageInfo{}, fmt.Errorf("invalid RPM metadata: missing architecture tag")
	}
	if !isSupportedLinuxRPMArch(archTag) {
		return RPMPackageInfo{}, fmt.Errorf("unsupported RPM architecture %q", archTag)
	}
	payloadFmt := strings.TrimSpace(tags[rpmTagPayloadFormat])
	if payloadFmt != "" && !strings.EqualFold(payloadFmt, "cpio") {
		return RPMPackageInfo{}, fmt.Errorf("unsupported RPM payload format %q", payloadFmt)
	}
	payloadMeta, err := validateRPMPayload(f, tags[rpmTagPayloadCompressor], expectedVersion)
	if err != nil {
		return RPMPackageInfo{}, err
	}
	if payloadMeta.jdkRoot == "" {
		return RPMPackageInfo{}, fmt.Errorf("invalid RPM package: JDK payload root directory is empty")
	}
	if payloadMeta.releaseArch != "" && !rpmArchMatchesHost(payloadMeta.releaseArch, archTag) {
		return RPMPackageInfo{}, fmt.Errorf("RPM architecture mismatch: package header targets %q, JDK payload OS_ARCH is %q", archTag, payloadMeta.releaseArch)
	}
	jdkHome := "/" + strings.Trim(payloadMeta.jdkRoot, "/")
	return RPMPackageInfo{
		Name:               pkgName,
		Epoch:              normalizeRPMEpoch(tags[rpmTagEpoch]),
		Version:            pkgVersion,
		Release:            strings.TrimSpace(tags[rpmTagRelease]),
		Vendor:             strings.TrimSpace(tags[rpmTagVendor]),
		Packager:           strings.TrimSpace(tags[rpmTagPackager]),
		Implementor:        payloadMeta.implementor,
		OS:                 osTag,
		Architecture:       archTag,
		ReleaseArch:        payloadMeta.releaseArch,
		PayloadFormat:      payloadFmt,
		PayloadCompressor:  strings.TrimSpace(tags[rpmTagPayloadCompressor]),
		JDKHome:            jdkHome,
		JavaBinary:         stdpath.Join(jdkHome, "bin", "java"),
		ReleaseJavaVersion: payloadMeta.releaseJavaVer,
	}, nil
}

func normalizeRPMEpoch(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.EqualFold(trimmed, "(none)") {
		return "0"
	}
	return trimmed
}

func isSupportedLinuxRPMArch(arch string) bool {
	switch strings.ToLower(strings.TrimSpace(arch)) {
	case "x86_64", "amd64", "aarch64", "arm64":
		return true
	default:
		return false
	}
}

type rpmCountingReader struct {
	r io.Reader
	n int64
}

func (c *rpmCountingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

func validateRPMPayload(payload io.Reader, declaredCompressor, expectedVersion string) (rpmPayloadMetadata, error) {
	counter := &rpmCountingReader{r: payload}
	magic := make([]byte, 6)
	n, err := io.ReadFull(counter, magic)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return rpmPayloadMetadata{}, fmt.Errorf("failed reading RPM payload header: %w", err)
	}
	if n == 0 {
		return rpmPayloadMetadata{}, fmt.Errorf("invalid RPM package: empty payload")
	}
	magic = magic[:n]
	stream := io.MultiReader(bytes.NewReader(magic), counter)

	isGzipMagic := len(magic) >= 2 && magic[0] == 0x1F && magic[1] == 0x8B
	isBzip2Magic := len(magic) >= 3 && magic[0] == 'B' && magic[1] == 'Z' && magic[2] == 'h'
	isXzMagic := len(magic) >= 6 && magic[0] == 0xFD && magic[1] == 0x37 && magic[2] == 0x7A && magic[3] == 0x58 && magic[4] == 0x5A && magic[5] == 0x00
	isZstdMagic := len(magic) >= 4 && magic[0] == 0x28 && magic[1] == 0xB5 && magic[2] == 0x2F && magic[3] == 0xFD
	compressor := strings.ToLower(strings.TrimSpace(declaredCompressor))

	var selected string
	switch {
	case compressor != "":
		switch compressor {
		case "gzip":
			if !isGzipMagic {
				return rpmPayloadMetadata{}, fmt.Errorf("invalid RPM payload: payload header does not match declared gzip compression")
			}
			selected = "gzip"
		case "bzip2":
			if !isBzip2Magic {
				return rpmPayloadMetadata{}, fmt.Errorf("invalid RPM payload: payload header does not match declared bzip2 compression")
			}
			selected = "bzip2"
		case "xz":
			if !isXzMagic {
				return rpmPayloadMetadata{}, fmt.Errorf("invalid RPM payload: payload header does not match declared xz compression")
			}
			selected = "xz"
		case "zstd":
			if !isZstdMagic {
				return rpmPayloadMetadata{}, fmt.Errorf("invalid RPM payload: payload header does not match declared zstd compression")
			}
			selected = "zstd"
		default:
			return rpmPayloadMetadata{}, fmt.Errorf("unsupported RPM payload compression format %q", strings.TrimSpace(declaredCompressor))
		}
	case isGzipMagic:
		selected = "gzip"
	case isBzip2Magic:
		selected = "bzip2"
	case isXzMagic:
		selected = "xz"
	case isZstdMagic:
		selected = "zstd"
	default:
		return rpmPayloadMetadata{}, fmt.Errorf("unsupported or corrupt RPM payload compression")
	}

	validateDecompressed := func(decompressed io.Reader) (rpmPayloadMetadata, error) {
		meta, err := validateCPIONewcStream(decompressed, counter, expectedVersion)
		if err != nil {
			return rpmPayloadMetadata{}, err
		}
		trailing, err := io.CopyN(io.Discard, decompressed, rpmMaxTrailingBytes+1)
		if err != nil && !errors.Is(err, io.EOF) {
			return rpmPayloadMetadata{}, fmt.Errorf("corrupt RPM payload trailer: %w", err)
		}
		if trailing > rpmMaxTrailingBytes {
			return rpmPayloadMetadata{}, fmt.Errorf("invalid RPM package: unexpected trailing data after CPIO trailer")
		}
		return meta, nil
	}

	switch selected {
	case "bzip2":
		return validateDecompressed(bzip2.NewReader(stream))
	case "gzip":
		gz, gzErr := gzip.NewReader(stream)
		if gzErr != nil {
			return rpmPayloadMetadata{}, fmt.Errorf("invalid gzip RPM payload: %w", gzErr)
		}
		defer gz.Close()
		return validateDecompressed(gz)
	case "xz", "zstd":
		binPath, lookErr := exec.LookPath(selected)
		if lookErr != nil {
			return rpmPayloadMetadata{}, fmt.Errorf("cannot validate %s-compressed RPM payload: %s binary unavailable: %w", selected, selected, lookErr)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, binPath, "-dc")
		cmd.Stdin = stream
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		stdout, pipeErr := cmd.StdoutPipe()
		if pipeErr != nil {
			return rpmPayloadMetadata{}, fmt.Errorf("failed creating %s stdout pipe: %w", selected, pipeErr)
		}
		if startErr := cmd.Start(); startErr != nil {
			return rpmPayloadMetadata{}, fmt.Errorf("failed starting %s decompressor: %w", selected, startErr)
		}
		meta, err := validateDecompressed(stdout)
		if err != nil {
			cancel()
			_ = stdout.Close()
			_ = cmd.Wait()
			return rpmPayloadMetadata{}, err
		}
		_ = stdout.Close()
		if waitErr := cmd.Wait(); waitErr != nil {
			return rpmPayloadMetadata{}, fmt.Errorf("corrupt %s RPM payload: %v (%s)", selected, waitErr, strings.TrimSpace(stderr.String()))
		}
		return meta, nil
	default:
		return rpmPayloadMetadata{}, fmt.Errorf("unsupported RPM payload compression format %q", selected)
	}
}

func validateCPIONewcStream(r io.Reader, counter *rpmCountingReader, expectedVersion string) (rpmPayloadMetadata, error) {
	const headerLen = 110
	const cpioFileTypeMask = 0170000
	const cpioRegularFile = 0100000
	entries := 0
	var expanded int64
	hasRelease := false
	javaReleaseRoot := ""
	releaseJavaVer := ""
	releaseArch := ""
	releaseImpl := ""
	javaBinaryRoots := map[string]bool{}
	buf := make([]byte, 8192)
	hdr := make([]byte, headerLen)

	for {
		if _, err := io.ReadFull(r, hdr); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return rpmPayloadMetadata{}, fmt.Errorf("truncated RPM CPIO payload: missing TRAILER!!!")
			}
			return rpmPayloadMetadata{}, fmt.Errorf("failed reading RPM CPIO header: %w", err)
		}
		magic := string(hdr[0:6])
		if magic != "070701" && magic != "070702" {
			return rpmPayloadMetadata{}, fmt.Errorf("invalid RPM CPIO payload magic %q", magic)
		}

		modeUint, err := strconv.ParseUint(string(hdr[14:22]), 16, 64)
		if err != nil {
			return rpmPayloadMetadata{}, fmt.Errorf("invalid RPM CPIO mode field: %w", err)
		}
		filesizeUint, err := strconv.ParseUint(string(hdr[54:62]), 16, 64)
		if err != nil {
			return rpmPayloadMetadata{}, fmt.Errorf("invalid RPM CPIO filesize field: %w", err)
		}
		namesizeUint, err := strconv.ParseUint(string(hdr[94:102]), 16, 64)
		if err != nil || namesizeUint == 0 || namesizeUint > 4096 {
			return rpmPayloadMetadata{}, fmt.Errorf("invalid RPM CPIO entry name size")
		}
		if filesizeUint > uint64(rpmMaxArchiveEntryBytes) {
			return rpmPayloadMetadata{}, fmt.Errorf("RPM CPIO payload entry exceeds size limit")
		}
		filesize := int64(filesizeUint)
		namesize := int(namesizeUint)

		nameBuf := make([]byte, namesize)
		if _, err := io.ReadFull(r, nameBuf); err != nil {
			return rpmPayloadMetadata{}, fmt.Errorf("truncated RPM CPIO entry name: %w", err)
		}
		if nameBuf[namesize-1] != 0 {
			return rpmPayloadMetadata{}, fmt.Errorf("invalid RPM CPIO entry name: missing NUL terminator")
		}
		name := string(nameBuf[:namesize-1])

		namePad := (4 - ((headerLen + namesize) % 4)) % 4
		if namePad > 0 {
			var pad [4]byte
			if _, err := io.ReadFull(r, pad[:namePad]); err != nil {
				return rpmPayloadMetadata{}, fmt.Errorf("truncated RPM CPIO entry padding: %w", err)
			}
		}

		if name == "TRAILER!!!" {
			if filesize != 0 {
				return rpmPayloadMetadata{}, fmt.Errorf("invalid RPM CPIO trailer size %d", filesize)
			}
			if entries == 0 {
				return rpmPayloadMetadata{}, fmt.Errorf("invalid RPM package: CPIO payload contains no entries")
			}
			if !hasRelease {
				return rpmPayloadMetadata{}, fmt.Errorf("invalid RPM package: missing JDK release metadata file in CPIO payload")
			}
			if !javaBinaryRoots[javaReleaseRoot] {
				return rpmPayloadMetadata{}, fmt.Errorf("invalid RPM package: missing executable bin/java binary in JDK directory")
			}
			return rpmPayloadMetadata{
				jdkRoot:        javaReleaseRoot,
				releaseJavaVer: releaseJavaVer,
				releaseArch:    releaseArch,
				implementor:    releaseImpl,
			}, nil
		}

		entries++
		if entries > rpmMaxArchiveEntries {
			return rpmPayloadMetadata{}, fmt.Errorf("RPM CPIO payload contains too many entries")
		}
		if err := rejectUnsafeCPIOEntryName(name); err != nil {
			return rpmPayloadMetadata{}, err
		}

		normalizedPath := normalizeRPMCPIOPath(name)
		isRegularFile := (modeUint & cpioFileTypeMask) == cpioRegularFile
		isReleaseFile := isRegularFile && isRPMReleasePath(normalizedPath)
		if isReleaseFile && hasRelease {
			return rpmPayloadMetadata{}, fmt.Errorf("expected one JDK release metadata file in RPM payload")
		}
		if isRegularFile && isRPMBinJavaPath(normalizedPath) && (modeUint&0111) != 0 && filesize > 0 {
			javaBinaryRoots[rpmParentPrefix(normalizedPath, "bin/java")] = true
		}

		var releaseBuf bytes.Buffer
		remaining := filesize
		for remaining > 0 {
			chunk := len(buf)
			if remaining < int64(chunk) {
				chunk = int(remaining)
			}
			n, readErr := io.ReadFull(r, buf[:chunk])
			if readErr != nil {
				return rpmPayloadMetadata{}, fmt.Errorf("truncated RPM CPIO entry data for %q: %w", name, readErr)
			}
			remaining -= int64(n)
			expanded += int64(n)
			if expanded > rpmMaxArchiveExpanded {
				return rpmPayloadMetadata{}, fmt.Errorf("RPM CPIO payload expands beyond size limit")
			}
			compressed := counter.n
			if compressed <= 0 {
				compressed = 1
			}
			if expanded/compressed > rpmMaxCompressionRatio {
				return rpmPayloadMetadata{}, fmt.Errorf("RPM payload compression ratio exceeds safety limit")
			}
			if isReleaseFile {
				if releaseBuf.Len()+n > 16384 {
					return rpmPayloadMetadata{}, fmt.Errorf("RPM JDK release metadata file is unexpectedly large")
				}
				releaseBuf.Write(buf[:n])
			}
		}

		if isReleaseFile {
			hasRelease = true
			javaReleaseRoot = rpmParentPrefix(normalizedPath, "release")
			var relErr error
			releaseJavaVer, releaseArch, releaseImpl, relErr = validateRPMReleaseMetadata(releaseBuf.String(), expectedVersion)
			if relErr != nil {
				return rpmPayloadMetadata{}, relErr
			}
		}

		dataPad := (4 - (int(filesize) % 4)) % 4
		if dataPad > 0 {
			var pad [4]byte
			if _, err := io.ReadFull(r, pad[:dataPad]); err != nil {
				return rpmPayloadMetadata{}, fmt.Errorf("truncated RPM CPIO file data padding: %w", err)
			}
		}
	}
}

func rejectUnsafeCPIOEntryName(name string) error {
	if strings.TrimSpace(name) == "" || strings.Contains(name, "\\") || name == ".." ||
		strings.HasPrefix(name, "../") || strings.HasPrefix(name, "/../") || strings.Contains(name, "/../") {
		return fmt.Errorf("RPM CPIO payload contains unsafe entry %q", name)
	}
	return nil
}

func normalizeRPMCPIOPath(name string) string {
	trimmed := strings.TrimSpace(name)
	for strings.HasPrefix(trimmed, "./") {
		trimmed = strings.TrimPrefix(trimmed, "./")
	}
	return strings.TrimLeft(trimmed, "/")
}

func isRPMReleasePath(normalizedPath string) bool {
	return normalizedPath == "release" || strings.HasSuffix(normalizedPath, "/release")
}

func isRPMBinJavaPath(normalizedPath string) bool {
	return normalizedPath == "bin/java" || strings.HasSuffix(normalizedPath, "/bin/java")
}

func rpmParentPrefix(normalizedPath, suffix string) string {
	if normalizedPath == suffix {
		return ""
	}
	return strings.TrimSuffix(normalizedPath, "/"+suffix)
}

func validateRPMReleaseMetadata(releaseText, expectedVersion string) (string, string, string, error) {
	if strings.TrimSpace(releaseText) == "" {
		return "", "", "", fmt.Errorf("invalid RPM package: JDK release metadata file is empty")
	}
	var javaVersion, osName, osArch, implementor string
	hasJavaVersion := false
	scanner := bufio.NewScanner(strings.NewReader(releaseText))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		switch {
		case strings.HasPrefix(line, "JAVA_VERSION="):
			hasJavaVersion = true
			javaVersion = strings.Trim(strings.TrimSpace(strings.TrimPrefix(line, "JAVA_VERSION=")), `"`)
		case strings.HasPrefix(line, "OS_NAME="):
			osName = strings.Trim(strings.TrimSpace(strings.TrimPrefix(line, "OS_NAME=")), `"`)
		case strings.HasPrefix(line, "OS_ARCH="):
			osArch = strings.Trim(strings.TrimSpace(strings.TrimPrefix(line, "OS_ARCH=")), `"`)
		case strings.HasPrefix(line, "IMPLEMENTOR="):
			implementor = strings.Trim(strings.TrimSpace(strings.TrimPrefix(line, "IMPLEMENTOR=")), `"`)
		}
	}
	if err := scanner.Err(); err != nil {
		return "", "", "", err
	}
	if !hasJavaVersion || strings.TrimSpace(javaVersion) == "" {
		return "", "", "", fmt.Errorf("invalid RPM JDK release metadata: missing JAVA_VERSION")
	}
	if !rpmJavaVersionRe.MatchString(javaVersion) {
		return "", "", "", fmt.Errorf("invalid RPM JDK release JAVA_VERSION %q", javaVersion)
	}
	if strings.TrimSpace(expectedVersion) != "" && !rpmVersionMatchesExpected(javaVersion, expectedVersion) {
		return "", "", "", fmt.Errorf("RPM JDK release JAVA_VERSION %q does not match requested Java version %q", javaVersion, strings.TrimSpace(expectedVersion))
	}
	if strings.TrimSpace(osName) != "" && !strings.EqualFold(strings.TrimSpace(osName), "linux") {
		return "", "", "", fmt.Errorf("unsupported OS_NAME in RPM JDK release metadata %q", osName)
	}
	if strings.TrimSpace(osArch) != "" && !isSupportedLinuxRPMArch(osArch) {
		return "", "", "", fmt.Errorf("unsupported OS_ARCH in RPM JDK release metadata %q", osArch)
	}
	return strings.TrimSpace(javaVersion), strings.TrimSpace(osArch), strings.TrimSpace(implementor), nil
}

func rpmVersionMatchesExpected(rpmVersion, expectedVersion string) bool {
	normRPM := normalizeRPMJavaVersion(rpmVersion)
	normExp := normalizeRPMJavaVersion(expectedVersion)
	return normRPM != "" && normRPM == normExp
}

func normalizeRPMJavaVersion(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if idx := strings.IndexAny(trimmed, "+~-_"); idx >= 0 {
		trimmed = trimmed[:idx]
	}
	return strings.TrimSpace(trimmed)
}

func readRPMHeaderSection(r io.Reader, maxRemaining int64, maxEntries int, align8, extractTags bool) (int64, map[int]string, error) {
	if maxRemaining < rpmHeaderIntroSize {
		return 0, nil, fmt.Errorf("truncated header")
	}
	intro := make([]byte, rpmHeaderIntroSize)
	if _, err := io.ReadFull(r, intro); err != nil {
		return 0, nil, err
	}
	if !bytes.Equal(intro[:8], rpmHeaderMagic) {
		return 0, nil, fmt.Errorf("invalid header magic")
	}
	indexCount := binary.BigEndian.Uint32(intro[8:12])
	dataSize := binary.BigEndian.Uint32(intro[12:16])
	if indexCount == 0 || int(indexCount) > maxEntries {
		return 0, nil, fmt.Errorf("header entry count %d out of bounds", indexCount)
	}
	if dataSize > rpmMaxHeaderStore {
		return 0, nil, fmt.Errorf("header store size %d exceeds bounds", dataSize)
	}
	indexBytes := int64(indexCount) * rpmIndexEntrySize
	padding := int64(0)
	if align8 {
		padding = (8 - (int64(dataSize) % 8)) % 8
	}
	total := int64(rpmHeaderIntroSize) + indexBytes + int64(dataSize) + padding
	if total > maxRemaining {
		return 0, nil, fmt.Errorf("header length %d exceeds remaining bytes %d", total, maxRemaining)
	}

	idxBuf := make([]byte, indexBytes)
	if _, err := io.ReadFull(r, idxBuf); err != nil {
		return 0, nil, err
	}
	storeBuf := make([]byte, dataSize)
	if _, err := io.ReadFull(r, storeBuf); err != nil {
		return 0, nil, err
	}
	if padding > 0 {
		padBuf := make([]byte, padding)
		if _, err := io.ReadFull(r, padBuf); err != nil {
			return 0, nil, err
		}
	}

	tags := map[int]string{}
	for i := 0; i < int(indexCount); i++ {
		off := i * rpmIndexEntrySize
		tag := int(binary.BigEndian.Uint32(idxBuf[off : off+4]))
		typ := int(binary.BigEndian.Uint32(idxBuf[off+4 : off+8]))
		valOff := binary.BigEndian.Uint32(idxBuf[off+8 : off+12])
		if valOff >= dataSize {
			return 0, nil, fmt.Errorf("index offset %d out of store bounds %d", valOff, dataSize)
		}
		if extractTags && typ == rpmTypeString && (tag == rpmTagName || tag == rpmTagVersion || tag == rpmTagRelease || tag == rpmTagVendor || tag == rpmTagPackager || tag == rpmTagOS || tag == rpmTagArch || tag == rpmTagPayloadFormat || tag == rpmTagPayloadCompressor) {
			tags[tag] = readCString(storeBuf, int(valOff))
		}
		if extractTags && typ == rpmTypeInt32 && tag == rpmTagEpoch && valOff+4 <= dataSize {
			tags[tag] = strconv.FormatUint(uint64(binary.BigEndian.Uint32(storeBuf[valOff:valOff+4])), 10)
		}
	}
	return total, tags, nil
}

func readCString(buf []byte, start int) string {
	if start < 0 || start >= len(buf) {
		return ""
	}
	if nul := bytes.IndexByte(buf[start:], 0); nul >= 0 {
		return string(buf[start : start+nul])
	}
	return string(buf[start:])
}

// ClassifyRPMJDKVendor classifies the JDK supplier using RPM Vendor/Packager tags,
// release IMPLEMENTOR, and package name. Missing vendor/implementor metadata yields RPMVendorUnknown.
func ClassifyRPMJDKVendor(info RPMPackageInfo) RPMJDKVendor {
	combined := strings.ToLower(strings.TrimSpace(info.Vendor + " " + info.Packager + " " + info.Implementor))
	nameLower := strings.ToLower(strings.TrimSpace(info.Name))

	switch {
	case strings.Contains(combined, "temurin") || strings.Contains(combined, "adoptium") || strings.Contains(nameLower, "temurin"):
		return RPMVendorTemurin
	case strings.Contains(combined, "oracle"):
		return RPMVendorOracle
	case strings.Contains(combined, "red hat") || strings.Contains(combined, "openjdk") || strings.Contains(nameLower, "openjdk"):
		return RPMVendorOpenJDK
	case strings.TrimSpace(info.Vendor) != "" || strings.TrimSpace(info.Packager) != "" || strings.TrimSpace(info.Implementor) != "":
		return RPMVendorOther
	default:
		return RPMVendorUnknown
	}
}

// ValidateRPMVendorPolicy enforces an explicit approved JDK vendor allowlist (e.g., "oracle")
// when configured. Empty policy permits any structurally valid JDK RPM for backward compatibility.
func ValidateRPMVendorPolicy(info RPMPackageInfo, allowedVendorsRaw string) error {
	trimmed := strings.TrimSpace(allowedVendorsRaw)
	if trimmed == "" {
		return nil
	}
	tokens := strings.FieldsFunc(trimmed, func(r rune) bool {
		return r == ',' || r == ';' || r == ' ' || r == '\t' || r == '\n' || r == '\r'
	})
	var allowed []string
	for _, tok := range tokens {
		norm := strings.ToLower(strings.TrimSpace(tok))
		if norm != "" {
			allowed = append(allowed, norm)
		}
	}
	if len(allowed) == 0 {
		return nil
	}

	vendorClass := ClassifyRPMJDKVendor(info)
	vendorLower := strings.ToLower(strings.TrimSpace(info.Vendor))
	packagerLower := strings.ToLower(strings.TrimSpace(info.Packager))
	implLower := strings.ToLower(strings.TrimSpace(info.Implementor))

	for _, policy := range allowed {
		switch policy {
		case string(RPMVendorOracle), "oracle_jdk", "oracle-jdk", "oracle corporation":
			if vendorClass == RPMVendorOracle {
				// Also reject generic/non-Oracle package names claiming Oracle vendor accidentally.
				if strings.HasPrefix(strings.ToLower(strings.TrimSpace(info.Name)), "jdk") ||
					strings.Contains(strings.ToLower(strings.TrimSpace(info.Name)), "oracle") {
					return nil
				}
				return fmt.Errorf("RPM package name %q does not match Oracle JDK naming policy (vendor=%q, implementor=%q)",
					info.Name, info.Vendor, info.Implementor)
			}
		case string(RPMVendorTemurin), "adoptium", "eclipse adoptium":
			if vendorClass == RPMVendorTemurin {
				return nil
			}
		case string(RPMVendorOpenJDK), "red hat", "redhat":
			if vendorClass == RPMVendorOpenJDK {
				return nil
			}
		default:
			if vendorLower == policy || implLower == policy || packagerLower == policy {
				return nil
			}
		}
	}

	return fmt.Errorf(
		"unapproved RPM JDK vendor %q (class=%s, name=%s, vendor=%q, packager=%q, implementor=%q): allowed vendors=%q",
		info.Vendor, vendorClass, info.Name, info.Vendor, info.Packager, info.Implementor, trimmed,
	)
}

func CanonicalHostArch(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "x86_64", "amd64":
		return "x86_64", nil
	case "aarch64", "arm64":
		return "aarch64", nil
	default:
		return "", fmt.Errorf("unsupported Linux architecture %q for Java RPM installation", strings.TrimSpace(raw))
	}
}

func rpmArchMatchesHost(rpmArch, hostArch string) bool {
	canonRPM, err1 := CanonicalHostArch(rpmArch)
	canonHost, err2 := CanonicalHostArch(hostArch)
	return err1 == nil && err2 == nil && canonRPM == canonHost
}
