package javaupgrade

// RPM transactions deliberately use install-only semantics. No package script,
// trigger, replacement, repository, or dependency download is permitted.
import (
	"context"
	"fmt"
	"io"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

var rpmTrustedKeysPath = "/etc/tantor/rpm-trusted-keys"
var rpmHexKeyIDPattern = regexp.MustCompile(`^[0-9a-fA-F]{8,40}$`)
var rpmSignatureAnyPattern = regexp.MustCompile(`(?i)\bsignature,\s*key id\s+([0-9a-f]{8,40}):\s*(.+)$`)
var rpmIdentityToken = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._+~:-]*$`)
var inspectTransactionRPM = InspectRPMArchive
var pinRPMForAssessment = pinRPMArchive

type rpmTransaction struct {
	Info                                 RPMPackageInfo
	Manager, Archive, Digest, SigningKey string
	Before                               []string
	Files                                string
}

const rpmDBFormat = "%{NAME}\t%{EPOCHNUM}\t%{VERSION}\t%{RELEASE}\t%{ARCH}\n"

func rpmSnapshot(ctx context.Context, run javaRunner) ([]string, error) {
	out, err := run(ctx, "rpm", "-qa", "--queryformat", rpmDBFormat)
	if err != nil {
		return nil, fmt.Errorf("capture RPM database: %w", err)
	}
	var rows []string
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		if line == "" {
			continue
		}
		parts := strings.Split(line, "\t")
		if len(parts) != 5 {
			return nil, fmt.Errorf("invalid RPM database identity row")
		}
		for i, p := range parts {
			if i == 4 && parts[0] == "gpg-pubkey" && p == "(none)" {
				continue
			}
			if !rpmIdentityToken.MatchString(p) {
				return nil, fmt.Errorf("invalid RPM database identity")
			}
		}
		rows = append(rows, line)
	}
	sort.Strings(rows)
	return rows, nil
}

func (p *rpmTransaction) row() string {
	return strings.Join([]string{p.Info.Name, normalizeRPMEpoch(p.Info.Epoch), p.Info.Version, p.Info.Release, p.Info.Architecture}, "\t")
}
func (p *rpmTransaction) nevra() string {
	return p.Info.Name + "-" + p.Info.Version + "-" + p.Info.Release + "." + p.Info.Architecture
}
func sameRPMRows(a, b []string) bool { return strings.Join(a, "\n") == strings.Join(b, "\n") }

func validateParallelRPMLayout(info RPMPackageInfo, files, originalHome string) error {
	home := info.JDKHome
	if !filepath.IsAbs(home) || filepath.Clean(home) != home || info.JavaBinary != filepath.Join(home, "bin/java") {
		return fmt.Errorf("invalid RPM JDK layout")
	}
	approved := false
	for _, root := range []string{"/usr/lib/jvm/", "/usr/java/", "/opt/jdks/", "/opt/java/"} {
		approved = approved || strings.HasPrefix(home, root)
	}
	if !approved || !strings.Contains(filepath.Base(home), info.ReleaseJavaVersion) {
		return fmt.Errorf("RPM must install to a separate version-specific JDK directory under an approved Java root")
	}
	if originalHome != "" && (home == originalHome || strings.HasPrefix(home, originalHome+"/") || strings.HasPrefix(originalHome, home+"/")) {
		return fmt.Errorf("RPM would replace or overlap the original Java installation")
	}
	count := 0
	for _, line := range strings.Split(strings.TrimSpace(files), "\n") {
		v := strings.Split(line, "\t")
		if len(v) == 3 && strings.HasSuffix(v[2], "|") {
			v[2] = strings.TrimSuffix(v[2], "|")
		} else {
			return fmt.Errorf("invalid RPM manifest terminator")
		}
		if len(v) != 3 {
			return fmt.Errorf("cannot verify RPM file manifest")
		}
		path := v[0]
		if filepath.Clean(path) != path || (path != home && !strings.HasPrefix(path, home+"/")) {
			return fmt.Errorf("RPM payload writes outside its exclusive JDK directory: %s", path)
		}
		mode, e := strconv.ParseUint(v[1], 8, 32)
		if e != nil || mode&06000 != 0 {
			return fmt.Errorf("unsafe RPM file permissions: %s", path)
		}
		switch mode & 0170000 {
		case 0100000, 0040000:
		case 0120000:
			target := v[2]
			if target == "" || filepath.IsAbs(target) {
				return fmt.Errorf("unsafe RPM symbolic link: %s", path)
			}
			resolved := filepath.Clean(filepath.Join(filepath.Dir(path), target))
			if resolved != home && !strings.HasPrefix(resolved, home+"/") {
				return fmt.Errorf("RPM symbolic link escapes target JDK")
			}
		default:
			return fmt.Errorf("unsupported RPM payload file type: %s", path)
		}
		count++
	}
	if count < 2 {
		return fmt.Errorf("RPM JDK payload is incomplete")
	}
	return nil
}

// Read-only approval inputs: actual package bytes, trusted signing key, complete
// rpmdb state and file layout are all bound into the preview fingerprint.
func assessRPMTransaction(ctx context.Context, run javaRunner, archive, version, digest, originalHome string) (*rpmTransaction, error) {
	if !javaChecksumPattern.MatchString(digest) {
		return nil, fmt.Errorf("RPM catalog checksum required")
	}
	pinned, closePin, pinErr := pinRPMForAssessment(archive)
	if pinErr != nil {
		return nil, pinErr
	}
	defer closePin()
	if err := verifyFileSHA256(ctx, run, pinned, digest); err != nil {
		return nil, err
	}
	policy, meta, err := captureJavaFile(ctx, run, rpmTrustedKeysPath)
	if err != nil {
		return nil, err
	}
	if meta == nil || meta.UID != "0" || (meta.Mode != "0600" && meta.Mode != "0400" && meta.Mode != "0644") {
		return nil, fmt.Errorf("root-owned RPM signing-key policy required at %s", rpmTrustedKeysPath)
	}
	keys, err := parseTrustedRPMKeyIDs(string(policy))
	if err != nil || len(keys) == 0 {
		return nil, fmt.Errorf("approved RPM signing keys required: %v", err)
	}
	installed, err := queryInstalledRPMKeys(ctx, run)
	if err != nil {
		return nil, err
	}
	key, err := verifyRPMSignature(ctx, run, pinned, keys, installed)
	if err != nil {
		return nil, err
	}
	info, err := inspectTransactionRPM(pinned, version)
	if err != nil {
		return nil, err
	}
	for _, v := range []string{info.Name, normalizeRPMEpoch(info.Epoch), info.Version, info.Release, info.Architecture} {
		if !rpmIdentityToken.MatchString(v) {
			return nil, fmt.Errorf("invalid RPM identity")
		}
	}
	arch, err := run(ctx, "uname", "-m")
	if err != nil || !rpmArchMatchesHost(info.Architecture, arch) {
		return nil, fmt.Errorf("RPM does not match host architecture")
	}
	files, err := run(ctx, "rpm", "-qp", "--queryformat", "[%{FILENAMES}\t%{FILEMODES:octal}\t%{FILELINKTOS}|\n]", "--", pinned)
	if err != nil {
		return nil, err
	}
	if err = validateParallelRPMLayout(info, files, originalHome); err != nil {
		return nil, err
	}
	// Follow no existing target, including dangling symlinks. Parent must be a
	// physical directory, not an administrator alias into the original JDK.
	if _, e := run(ctx, "test", "!", "-e", info.JDKHome); e != nil {
		return nil, fmt.Errorf("RPM target already exists; original installations are never reused")
	}
	if _, e := run(ctx, "test", "!", "-L", info.JDKHome); e != nil {
		return nil, fmt.Errorf("RPM target is a symbolic link")
	}
	parent, e := run(ctx, "readlink", "-f", "--", filepath.Dir(info.JDKHome))
	if e != nil || parent != filepath.Dir(info.JDKHome) {
		return nil, fmt.Errorf("RPM installation parent must exist and contain no symbolic links")
	}
	parentMeta, e := run(ctx, "stat", "-c", "%F:%a:%u", "--", parent)
	if e != nil {
		return nil, e
	}
	parts := strings.Split(parentMeta, ":")
	if len(parts) != 3 || parts[0] != "directory" || parts[2] != "0" {
		return nil, fmt.Errorf("RPM parent must be root-owned")
	}
	permissions, e := strconv.ParseUint(parts[1], 8, 32)
	if e != nil || permissions&0022 != 0 {
		return nil, fmt.Errorf("RPM parent must not be group/world writable")
	}
	if err = verifyFileSHA256(ctx, run, pinned, digest); err != nil {
		return nil, err
	}
	before, err := rpmSnapshot(ctx, run)
	if err != nil {
		return nil, err
	}
	p := &rpmTransaction{Info: info, Archive: archive, Digest: digest, SigningKey: key, Before: before, Files: files}
	for _, row := range before {
		if row == p.row() {
			return nil, fmt.Errorf("target RPM is already installed; inspect it instead of replacing it")
		}
	}
	for _, manager := range []string{"dnf", "yum"} {
		out, e := run(ctx, manager, "--version")
		if e == nil && regexp.MustCompile(`(?m)^4\.[0-9]`).MatchString(out) {
			p.Manager = manager
			break
		}
	}
	if p.Manager == "" {
		return nil, fmt.Errorf("parallel-safe RPM installation requires DNF 4 (dnf or yum compatibility command)")
	}
	return p, nil
}

func (p *rpmTransaction) installArgs(test bool) []string {
	flags := "noscripts,notriggers"
	if test {
		flags = "test," + flags
	}
	return []string{"install", "-y", "--disablerepo=*", "--disableplugin=*", "--setopt=installonlypkgs=" + p.Info.Name, "--setopt=installonly_limit=0", "--setopt=obsoletes=False", "--setopt=install_weak_deps=False", "--setopt=localpkg_gpgcheck=True", "--setopt=tsflags=" + flags, "--", p.Archive}
}

func (p *rpmTransaction) verifyDB(ctx context.Context, run javaRunner, installed bool) error {
	rows, err := rpmSnapshot(ctx, run)
	if err != nil {
		return err
	}
	expected := append([]string{}, p.Before...)
	if installed {
		expected = append(expected, p.row())
		sort.Strings(expected)
	}
	if !sameRPMRows(rows, expected) {
		return fmt.Errorf("RPM transaction changed packages beyond the recorded target; recovery requires review")
	}
	return nil
}

func (p *rpmTransaction) install(ctx context.Context, run javaRunner, log io.Writer) error {
	if err := p.verifyDB(ctx, run, false); err != nil {
		return err
	}
	if err := verifyFileSHA256(ctx, run, p.Archive, p.Digest); err != nil {
		return err
	}
	if _, err := run(ctx, p.Manager, p.installArgs(true)...); err != nil {
		return fmt.Errorf("offline parallel RPM preflight: %w", err)
	}
	if err := p.verifyDB(ctx, run, false); err != nil {
		return err
	}
	if _, e := run(ctx, "test", "!", "-e", p.Info.JDKHome); e != nil {
		return fmt.Errorf("RPM target appeared during preflight; refusing replacement")
	}
	if _, e := run(ctx, "test", "!", "-L", p.Info.JDKHome); e != nil {
		return fmt.Errorf("RPM target became a symbolic link during preflight")
	}
	fmt.Fprintln(log, "Offline RPM dependency/conflict transaction test passed; existing package set unchanged")
	fmt.Fprintf(log, "Installing local signed RPM %s in parallel; repositories, scripts and triggers disabled; previous packages retained\n", p.nevra())
	if _, err := run(ctx, p.Manager, p.installArgs(false)...); err != nil {
		return fmt.Errorf("offline parallel RPM install: %w", err)
	}
	return p.verify(ctx, run)
}

func (p *rpmTransaction) verify(ctx context.Context, run javaRunner) error {
	if err := p.verifyDB(ctx, run, true); err != nil {
		return err
	}
	out, err := run(ctx, "rpm", "-V", "--noscripts", "--", p.nevra())
	if err != nil || strings.TrimSpace(out) != "" {
		return fmt.Errorf("installed RPM files failed integrity validation: %s (%v)", out, err)
	}
	actual, err := run(ctx, "readlink", "-f", "--", p.Info.JavaBinary)
	if err != nil || actual != p.Info.JavaBinary {
		return fmt.Errorf("RPM Java executable path is not physical or changed")
	}
	return nil
}

func (p *rpmTransaction) rollback(ctx context.Context, run javaRunner, log io.Writer) error {
	rows, err := rpmSnapshot(ctx, run)
	if err != nil {
		return err
	}
	if sameRPMRows(rows, p.Before) {
		return nil
	}
	if err = p.verifyDB(ctx, run, true); err != nil {
		return err
	}
	// Native RPM erase has dependency checks and cannot silently remove a second
	// package like a dependency-solving 'dnf remove' transaction could.
	if _, err = run(ctx, "rpm", "-e", "--test", "--noscripts", "--notriggers", "--", p.nevra()); err != nil {
		return fmt.Errorf("RPM rollback dependency preflight: %w", err)
	}
	if _, err = run(ctx, "rpm", "-e", "--noscripts", "--notriggers", "--", p.nevra()); err != nil {
		return fmt.Errorf("RPM rollback erase: %w", err)
	}
	if err = p.verifyDB(ctx, run, false); err != nil {
		return err
	}
	fmt.Fprintf(log, "Removed only target RPM %s; previous RPM database state restored\n", p.nevra())
	return nil
}
