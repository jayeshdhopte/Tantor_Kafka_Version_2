package javaupgrade

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"io.translab/tantor-agent/internal/taskvalidate"
	"io.translab/tantor-agent/pkg/api"
)

// Executor is supplied by the enrolled internal or external agent.
type Executor interface {
	Run(context.Context, string, ...string) (string, string, error)
	RunSudo(context.Context, string, ...string) (string, string, error)
}

var javaUpgradeLock sync.Mutex
var javaVersionPattern = regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+(?:\.[0-9]+)?$`)
var javaReportPattern = regexp.MustCompile(`^(?:openjdk|java) ([0-9]+\.[0-9]+\.[0-9]+(?:\.[0-9]+)?)(?:\s|$)`)

var javaArtifactPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}$`)
var javaChecksumPattern = regexp.MustCompile(`^[0-9a-fA-F]{64}$`)

func Run(ctx context.Context, executor Executor, task *api.Task, log *strings.Builder) error {
	return run(ctx, executor, task, log, "")
}

// RunDiscoveredService is for a locally verified and allowlisted external systemd unit.
// The external adapter must verify its ExecStart/config binding before calling this.
func RunDiscoveredService(ctx context.Context, executor Executor, task *api.Task, log *strings.Builder, unit string) error {
	if !regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.@:-]{0,199}\.service$`).MatchString(unit) || strings.TrimSuffix(unit, ".service") != task.Parameters["service_name"] {
		return fmt.Errorf("invalid discovered Kafka service identity")
	}
	return run(ctx, executor, task, log, unit)
}

func run(ctx context.Context, executor Executor, task *api.Task, output *strings.Builder, discoveredUnit string) (err error) {
	if task.Parameters["operation"] == "ROLLBACK" {
		return rollbackHost(ctx, executor, task, output, discoveredUnit)
	}
	previewOnly := task.Parameters["operation"] == "PREVIEW"
	if task.Parameters["operation"] != "" && !previewOnly {
		return fmt.Errorf("unsupported Java operation")
	}
	log, finishProgress := wrapProgress(ctx, output)
	defer finishProgress()
	recoverySafe := false
	defer func() {
		if err != nil && recoverySafe && task.Parameters["cross_host_rollback"] == "true" {
			fmt.Fprintln(log, "JAVA_CROSS_FAILURE_SAFE "+task.TaskID)
		}
	}()
	if runtime.GOOS != "linux" {
		return fmt.Errorf("Java upgrade requires Linux")
	}
	if !javaUpgradeLock.TryLock() {
		return fmt.Errorf("another Java upgrade is running on this host")
	}
	defer javaUpgradeLock.Unlock()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	p := task.Parameters
	version, id := p["target_version"], p["artifact_id"]
	digest := task.Checksum
	if !javaVersionPattern.MatchString(version) || !javaArtifactPattern.MatchString(id) || !javaChecksumPattern.MatchString(digest) {
		return fmt.Errorf("exact Java version, artifact UUID and catalog SHA-256 are required")
	}
	spec, specErr := ResolveArchiveSpec(p["parcel_dir"], id, p["file_name"], p["package_format"])
	if specErr != nil {
		return specErr
	}
	if spec.Format == PackageFormatRPM && os.Geteuid() != 0 {
		return fmt.Errorf("RPM Java transactions require a root-backed agent")
	}
	if spec.Format == PackageFormatRPM && !previewOnly && (p["cross_host_rollback"] != "true" || !javaArtifactPattern.MatchString(task.TaskID)) {
		return fmt.Errorf("RPM upgrade requires a durable task recovery checkpoint")
	}
	unit := discoveredUnit
	if unit == "" {
		unit, err = taskvalidate.KafkaServiceName(p["service_name"], "service_name")
		if err != nil || unit == "zookeeper" {
			return fmt.Errorf("a Kafka systemd service is required")
		}
		unit += ".service"
	}
	_, err = taskvalidate.ApprovedPath(p["parcel_dir"])
	if err != nil {
		return err
	}
	run := func(c context.Context, cmd string, args ...string) (string, error) {
		if cmd == "systemctl" && len(args) > 0 && (args[0] == "start" || args[0] == "stop") {
			fmt.Fprintf(log, "Service %s: %s\n", args[0], strings.Join(args[1:], " "))
		}
		out, stderr, runErr := executor.RunSudo(c, cmd, args...)
		if runErr != nil {
			return "", fmt.Errorf("%s: %w: %s", cmd, runErr, stderr)
		}
		return strings.TrimSpace(out), nil
	}
	services := []ServiceTarget{{Name: unit, Role: p["service_role"], KafkaHome: p["kafka_home"], Endpoint: p["health_endpoint"]}}
	if raw := p["separate_services"]; raw != "" {
		if err := json.Unmarshal([]byte(raw), &services); err != nil {
			return fmt.Errorf("invalid separate Kafka services: %w", err)
		}
		if err := validateSeparateServices(services, unit); err != nil {
			return err
		}
	}
	activeUnits := []ServiceTarget{}
	inactiveUnits := []ServiceTarget{}
	allowedPIDs := map[string]bool{}
	previousJVMs := map[string]string{}
	previousVersions := map[string]string{}
	for _, service := range services {
		if err := validateServiceTarget(service); err != nil {
			return err
		}
		loaded, e := run(ctx, "systemctl", "show", "--property=LoadState", "--value", "--", service.Name)
		if e != nil || loaded != "loaded" {
			return fmt.Errorf("Kafka service %s is not loaded", service.Name)
		}
		state, e := run(ctx, "systemctl", "show", "--property=ActiveState", "--value", "--", service.Name)
		if e != nil || (state != "active" && state != "inactive") {
			return fmt.Errorf("cannot establish stable Kafka service state for %s", service.Name)
		}
		if state == "active" {
			pid, e := run(ctx, "systemctl", "show", "--property=MainPID", "--value", "--", service.Name)
			if e != nil || !regexp.MustCompile(`^[1-9][0-9]*$`).MatchString(pid) || allowedPIDs[pid] {
				return fmt.Errorf("Kafka MainPID is unavailable or duplicated for %s", service.Name)
			}
			allowedPIDs[pid] = true
			binary, e := run(ctx, "readlink", "-f", "--", "/proc/"+pid+"/exe")
			if e != nil || !filepath.IsAbs(binary) || filepath.Base(binary) != "java" {
				return fmt.Errorf("cannot preserve running Kafka JVM for %s: %q (%v)", service.Name, binary, e)
			}
			previousJVMs[service.Name] = binary
			fmt.Fprintf(log, "Captured original JVM for %s: %s\n", service.Name, binary)
			report, stderr, reportErr := executor.Run(ctx, binary, "--version")
			match := javaReportPattern.FindStringSubmatch(strings.TrimSpace(report + "\n" + stderr))
			if reportErr != nil || len(match) != 2 {
				return fmt.Errorf("cannot verify original Java version for %s at %s", service.Name, binary)
			}
			if match[1] != version && !Allowed(match[1], version) {
				return fmt.Errorf("unsupported Java upgrade for %s from %s to %s", service.Name, match[1], version)
			}
			previousVersions[service.Name] = match[1]
			fmt.Fprintf(log, "Original Java version for %s: %s\n", service.Name, match[1])
			activeUnits = append(activeUnits, service)
		} else {
			if err := verifyStoppedService(ctx, run, service.Name); err != nil {
				return err
			}
			inactiveUnits = append(inactiveUnits, service)
		}
	}
	processes, err := run(ctx, "ps", "-eo", "pid=,comm=")
	if err != nil {
		return err
	}
	decision, modeErr := SelectUpgradeMode(ctx, run, processes, allowedPIDs)
	if modeErr != nil {
		return fmt.Errorf("system Java upgrade blocked before changes: %w", modeErr)
	}
	fmt.Fprintf(log, "Java upgrade mode assessment: %s; reason: %s\n", decision.Mode, decision.Reason)
	if previewOnly || p["preview_fingerprint"] != "" {
		preview, e := buildUpgradePreview(ctx, run, task, decision, services, activeUnits, previousJVMs, previousVersions)
		if e != nil {
			return e
		}
		if previewOnly {
			data, e := json.Marshal(preview)
			if e != nil {
				return e
			}
			fmt.Fprintln(log, "JAVA_UPGRADE_PREVIEW "+string(data))
			return nil
		}
		if e = verifyPreviewFingerprint(preview, p["preview_fingerprint"]); e != nil {
			return e
		}
	}
	if err = validateApprovedMode(decision, p["upgrade_mode"]); err != nil {
		return err
	}
	if decision.Mode == KafkaOnlyMode {
		if p["upgrade_mode"] != string(KafkaOnlyMode) {
			return fmt.Errorf("KAFKA_ONLY requires explicit mode confirmation before execution; system Java and Kafka unchanged")
		}
	}
	kafkaOnly := decision.Mode == KafkaOnlyMode
	active := len(activeUnits) > 0
	// Inactive units have no JVM to probe. Preserve their state and report
	// configuration validation separately from running-runtime validation.
	verifyInactive := func(c context.Context) error {
		for _, service := range inactiveUnits {
			if e := verifyStoppedService(c, run, service.Name); e != nil {
				return e
			}
		}
		return nil
	}
	reportInactive := func() {
		for _, service := range inactiveUnits {
			fmt.Fprintf(log, "CONFIGURED_PENDING_START_VERIFICATION: %s remains stopped; running JVM and Kafka health were not tested. Verify after its next approved start.\n", service.Name)
		}
	}
	probeService := func(c context.Context, service ServiceTarget) error { return probeKafkaService(c, executor, service) }
	for _, service := range activeUnits {
		if err := probeService(ctx, service); err != nil {
			return fmt.Errorf("pre-upgrade health for %s: %w", service.Name, err)
		}
	}
	waitAll := func(c context.Context, binary string) error {
		for _, service := range activeUnits {
			expected := binary
			if expected == "" {
				expected = previousJVMs[service.Name]
			}
			if err := waitForJavaService(c, run, service.Name, expected, func(pc context.Context) error { return probeService(pc, service) }); err != nil {
				return fmt.Errorf("%s: %w", service.Name, err)
			}
			wanted := version
			if binary == "" {
				wanted = previousVersions[service.Name]
			}
			if err := verifyJavaVersion(c, executor, expected, wanted); err != nil {
				return fmt.Errorf("%s: %w", service.Name, err)
			}
		}
		return nil
	}
	const javaLink = "/usr/bin/java"
	previous, err := run(ctx, "readlink", "--", javaLink)
	if err != nil || previous == "" {
		return fmt.Errorf("cannot preserve current Java default: expected %s to be a symbolic link", javaLink)
	}
	previousReal, err := run(ctx, "readlink", "-f", "--", javaLink)
	if err != nil {
		return err
	}
	oldReport, _, reportErr := executor.Run(ctx, javaLink, "--version")
	oldMatch := javaReportPattern.FindStringSubmatch(strings.TrimSpace(oldReport))
	if reportErr != nil || len(oldMatch) != 2 {
		return fmt.Errorf("current VM Java version could not be verified")
	}
	oldVersion := oldMatch[1]
	runtimeMatchesDefault := true
	for _, binary := range previousJVMs {
		runtimeMatchesDefault = runtimeMatchesDefault && binary == previousReal
	}
	var profile javaProfile
	profile, err = captureJavaProfileContext(ctx, run, javaProfilePath)
	if err != nil {
		return err
	}
	installationProfile, err := originalInstallationProfile(ctx, run, services, profile, previousReal)
	if err != nil {
		return err
	}
	home, err := discoverJavaHome(previousReal, installationProfile)
	if err != nil {
		return err
	}
	if e := rejectSharedJava(ctx, run, processes, allowedPIDs, home, previousReal); !kafkaOnly && e != nil {
		return fmt.Errorf("system Java upgrade blocked before changes: %w; no Kafka-only fallback is permitted", e)
	}
	if !kafkaOnly && strings.Contains(previous, "/alternatives/") && previousReal != filepath.Join(home, "bin", "java") {
		return fmt.Errorf("alternatives-managed system Java differs from configured JAVA_HOME; review alternatives selection before upgrade")
	}
	alternatives, err := captureJavaAlternatives(ctx, run, previous, previousReal)
	if err != nil {
		return err
	}
	if !kafkaOnly {
		alternatives, err = prepareSystemAlternatives(ctx, run, previous, previousReal, alternatives)
		if err != nil {
			return err
		}
	}
	if alternatives != nil {
		fmt.Fprintf(log, "Captured Java alternatives: mode=%s selection=%s; existing registration and priorities will be preserved\n", alternatives.Mode, alternatives.Value)
	}
	// This filesystem lock also excludes an external agent in another process.
	// A lock left by a crashed upgrade requires recovery review, not blind retry.
	lockPath := filepath.Join(filepath.Dir(home), "."+filepath.Base(home)+".tantor-upgrade.lock")
	if _, err = run(ctx, "mkdir", "--", lockPath); err != nil {
		return fmt.Errorf("cannot acquire system Java upgrade lock %s: %w", lockPath, err)
	}
	retainLock := false
	defer func() {
		if !retainLock {
			_, _ = run(context.WithoutCancel(ctx), "rmdir", "--", lockPath)
		}
	}()
	lockedDefault, lockErr := run(ctx, "readlink", "-f", "--", javaLink)
	if lockErr != nil || lockedDefault != previousReal {
		return fmt.Errorf("system Java changed before upgrade lock was acquired")
	}
	if err = alternatives.verify(ctx, run, previous, previousReal); err != nil {
		return err
	}
	if err = verifyJavaVersion(ctx, executor, javaLink, oldVersion); err != nil {
		return err
	}
	recoverySafe = true // Only after owning the host lock and verifying its baseline.
	serviceFiles, err := planJavaConfiguration(ctx, run, services, home)
	if kafkaOnly {
		// Use selected-unit-local configuration. Never rewrite an EnvironmentFile
		// or administrator fragment that may be shared with another application.
		serviceFiles, err = nil, nil
	}
	if err != nil {
		return err
	}
	runtimeSaved, err := captureRuntimeOverridesContext(ctx, run, services)
	if err != nil {
		return err
	}
	hasOverrides := false
	for _, saved := range runtimeSaved {
		hasOverrides = hasOverrides || saved.existed || saved.envExisted
	}
	if spec.Format != PackageFormatRPM && !kafkaOnly && !alternatives.Bootstrap && oldVersion == version && runtimeMatchesDefault && profile.home == home && len(serviceFiles) == 0 && !hasOverrides {
		if err = verifySystemJava(ctx, executor, run, home, version); err != nil {
			return err
		}
		if active {
			if err := waitAll(ctx, previousReal); err != nil {
				return err
			}
		}
		fmt.Fprintf(log, "VM default Java is already %s. Kafka service state preserved.\n", version)
		if err = verifyInactive(ctx); err != nil {
			return err
		}
		if err = alternatives.verify(ctx, run, previous, previousReal); err != nil {
			return err
		}
		reportInactive()
		if p["cross_host_rollback"] == "true" {
			fmt.Fprintln(log, "JAVA_CROSS_NOOP "+task.TaskID)
		}
		return nil
	}
	if !kafkaOnly && oldVersion != version && !Allowed(oldVersion, version) {
		return fmt.Errorf("unsupported Java upgrade from %s to %s", oldVersion, version)
	}
	fmt.Fprintf(log, "System Java preflight: default=%s version=%s; preserving original installation %s\n", previousReal, oldVersion, home)
	parent := filepath.Dir(home)
	work, err := run(ctx, "mktemp", "-d", filepath.Join(parent, ".tantor-java-stage-XXXXXXXX"))
	if err != nil {
		return err
	}
	if filepath.Dir(work) != parent || !regexp.MustCompile(`^\.tantor-java-stage-[A-Za-z0-9]+$`).MatchString(filepath.Base(work)) {
		return fmt.Errorf("unexpected JDK work directory")
	}
	keepWork := false
	defer func() {
		if !keepWork {
			cleanCtx, done := context.WithTimeout(context.Background(), 30*time.Second)
			defer done()
			if _, cleanErr := run(cleanCtx, "rm", "-rf", "--", work); cleanErr != nil {
				fmt.Fprintf(log, "JDK work directory cleanup failed: %v\n", cleanErr)
			}
		}
	}()
	archive := filepath.Join(work, "jdk"+spec.Ext)
	staged := spec.Path
	if _, err = run(ctx, "install", "-m", "0600", "--", staged, archive); err != nil {
		return err
	}
	actual, err := run(ctx, "sha256sum", "--", archive)
	if err != nil {
		return err
	}
	fields := strings.Fields(actual)
	if len(fields) == 0 || !strings.EqualFold(fields[0], digest) {
		return fmt.Errorf("staged JDK checksum mismatch")
	}
	var rpmPlan *rpmTransaction
	var jdk, binary string
	if spec.Format == PackageFormatRPM {
		if _, err = run(ctx, "chmod", "0400", "--", archive); err != nil {
			return err
		}
		rpmPlan, err = assessRPMTransaction(ctx, run, archive, version, digest, home)
		if err != nil {
			return fmt.Errorf("RPM installation preflight: %w", err)
		}
		jdk, binary = rpmPlan.Info.JDKHome, rpmPlan.Info.JavaBinary
		fmt.Fprintf(log, "Verified RPM checksum, approved signing key %s, architecture %s and exclusive install path %s; offline manager %s\n", rpmPlan.SigningKey, rpmPlan.Info.Architecture, jdk, rpmPlan.Manager)
	} else {
		// Validate the archive before using privileged extraction. Permit the supplied JDK license links.
		if _, err = run(ctx, "chmod", "0644", "--", archive); err != nil {
			return err
		}
		if _, err = run(ctx, "chmod", "0755", "--", work); err != nil {
			return err
		}
		if err = InspectArchive(archive, version); err != nil {
			return err
		}
		// Reserve a new version-specific destination. Never reuse or overwrite an
		// existing installation, including directories owned by a package manager.
		jdk = filepath.Join(parent, "jdk-"+version+"-"+strings.ToLower(digest[:12]))
		if _, err = run(ctx, "mkdir", "--", jdk); err != nil {
			return fmt.Errorf("reserve separate target JDK %s (existing paths are never overwritten): %w", jdk, err)
		}
		defer func() {
			if err != nil {
				fmt.Fprintf(log, "Separate target installation retained for inspection at %s; original JDK remains at %s\n", jdk, home)
			}
		}()
		if _, err = run(ctx, "tar", "--extract", "--gzip", "--file", archive, "--directory", jdk, "--strip-components=1", "--no-same-owner", "--no-same-permissions"); err != nil {
			return err
		}
		if _, err = run(ctx, "rm", "-f", "--", archive); err != nil {
			return err
		}
		binary = filepath.Join(jdk, "bin", "java")
		if err = verifyJavaVersion(ctx, executor, binary, version); err != nil {
			return fmt.Errorf("staged JDK: %w", err)
		}
	}
	fmt.Fprintf(log, "Verified and prepared Java %s from %s package; original JDK retained\n", version, spec.Format)
	slog.Info("Java upgrade package verified", "taskId", task.TaskID, "version", version)

	runtimeChanged := false
	serviceFilesChanged := false
	profileChanged := false
	// The previous installation stays in its original location throughout.
	backup := home
	targetAlternatives := alternatives
	serviceFiles, err = planJavaConfiguration(ctx, run, services, jdk)
	if kafkaOnly {
		serviceFiles, err = nil, nil
	}
	if err != nil {
		return err
	}
	// Durable recovery evidence records the untouched original JDK. Restrict
	// these files because unit configuration can contain sensitive settings.
	var recoveryFiles []map[string]any
	for _, file := range serviceFiles {
		recoveryFiles = append(recoveryFiles, map[string]any{"path": file.path, "existed": true, "original_base64": file.before, "metadata": file.metadata})
	}
	for _, file := range runtimeSaved {
		recoveryFiles = append(recoveryFiles, map[string]any{"path": file.path, "existed": file.existed, "original_base64": file.original, "metadata": file.metadata}, map[string]any{"path": file.path + ".env", "existed": file.envExisted, "original_base64": file.envOriginal, "metadata": file.envMetadata})
	}
	recoveryData, marshalErr := json.MarshalIndent(map[string]any{"original_java_link": previous, "original_java_binary": previousReal, "java_alternatives": alternatives, "installation_home": home, "previous_jdks": previousJVMs, "profile_existed": profile.existed, "profile_path": profile.path, "profile_metadata": profile.metadata, "files": recoveryFiles}, "", "  ")
	if marshalErr != nil {
		return marshalErr
	}
	if err = writeJavaFile(ctx, run, filepath.Join(work, "recovery.json"), recoveryData, "0600"); err != nil {
		return err
	}
	if profile.existed {
		if err = writeJavaFile(ctx, run, filepath.Join(work, "profile.before"), profile.original, "0600"); err != nil {
			return err
		}
	}
	for i, file := range serviceFiles {
		if err = writeJavaFile(ctx, run, filepath.Join(work, fmt.Sprintf("service-%d.before", i)), file.before, "0600"); err != nil {
			return err
		}
	}
	hostCheckpoint, checkpointErr := checkpointHost(ctx, run, task, work, home, oldVersion, previous, previousReal, alternatives, activeUnits, inactiveUnits, previousJVMs, previousVersions, profile, serviceFiles, runtimeSaved)
	if hostCheckpoint != nil {
		hostCheckpoint.TargetHome = jdk
		hostCheckpoint.Mode = string(decision.Mode)
		hostCheckpoint.RPM = rpmPlan
	}
	if checkpointErr != nil {
		return checkpointErr
	}
	if rpmPlan != nil {
		if err = saveHostRecovery(ctx, run, hostCheckpoint); err != nil {
			return err
		}
	}
	switched, stopped, defaultSwitched := false, false, false
	rpmStarted := false
	if err = verifyConfigurationUnchanged(ctx, run, profile, serviceFiles); err != nil {
		return err
	}
	for _, saved := range runtimeSaved {
		if err = verifyCapturedJavaFile(ctx, run, saved.path, saved.original, saved.metadata); err != nil {
			return err
		}
		if err = verifyCapturedJavaFile(ctx, run, saved.path+".env", saved.envOriginal, saved.envMetadata); err != nil {
			return err
		}
	}
	if err = alternatives.verify(ctx, run, previous, previousReal); err != nil {
		return err
	}
	defer func() {
		if err == nil || (!switched && !stopped && !rpmStarted) {
			return
		}
		recoverCtx, done := context.WithTimeout(context.Background(), 2*time.Minute)
		defer done()
		var recovery []string
		fmt.Fprintf(log, "Java upgrade failed; restoring previous JVMs and service configuration: %v\n", err)
		slog.Warn("Java upgrade rollback started", "taskId", task.TaskID, "error", err)
		if switched {
			if active {
				if x := transitionServices(recoverCtx, run, activeUnits, "stop"); x != nil {
					recovery = append(recovery, x.Error())
				}
			}
		}
		if switched && len(recovery) == 0 {
			for _, service := range services {
				if x := verifyStoppedService(recoverCtx, run, service.Name); x != nil {
					recovery = append(recovery, x.Error())
				}
			}
		}
		if defaultSwitched && alternatives == nil {
			if x := switchJavaLink(recoverCtx, run, previous); x != nil {
				recovery = append(recovery, x.Error())
				keepWork = true
			}
		}
		if serviceFilesChanged {
			if x := applyServiceJava(recoverCtx, run, serviceFiles, true); x != nil {
				recovery = append(recovery, x.Error())
			}
		}
		if runtimeChanged {
			if x := restoreRuntimeOverrides(recoverCtx, run, runtimeSaved); x != nil {
				recovery = append(recovery, x.Error())
				keepWork = true
			}
		}
		if profileChanged {
			if x := profile.restore(recoverCtx, run); x != nil {
				recovery = append(recovery, fmt.Sprintf("restore system Java profile: %v", x))
				keepWork = true
			}
		}
		if _, x := run(recoverCtx, "systemctl", "daemon-reload"); x != nil {
			recovery = append(recovery, x.Error())
		}
		if len(recovery) == 0 && !kafkaOnly {
			if x := alternatives.restore(recoverCtx, run, previous, previousReal); x != nil {
				recovery = append(recovery, x.Error())
			} else if alternatives != nil {
				fmt.Fprintf(log, "Verified restored Java alternatives: mode=%s selection=%s\n", alternatives.Mode, alternatives.Value)
			}
		}
		if len(recovery) == 0 {
			resolved, x := run(recoverCtx, "readlink", "-f", "--", javaLink)
			if x != nil || resolved != previousReal {
				recovery = append(recovery, "previous system Java path was not restored")
			} else if x = verifyJavaVersion(recoverCtx, executor, javaLink, oldVersion); x != nil {
				recovery = append(recovery, x.Error())
			}
		}
		if rpmStarted && len(recovery) == 0 {
			ps, pe := run(recoverCtx, "ps", "-eo", "pid=,comm=")
			if pe == nil {
				pe = rejectSharedJava(recoverCtx, run, ps, map[string]bool{}, jdk, binary)
			}
			if pe != nil {
				recovery = append(recovery, pe.Error())
			} else if x := rpmPlan.rollback(recoverCtx, run, log); x != nil {
				recovery = append(recovery, x.Error())
			}
		}
		if stopped && len(recovery) == 0 {
			if x := transitionServices(recoverCtx, run, activeUnits, "start"); x != nil {
				recovery = append(recovery, x.Error())
			}
			if len(recovery) == 0 {
				verifyCtx, verifyDone := context.WithTimeout(recoverCtx, 90*time.Second)
				if x := waitAll(verifyCtx, ""); x != nil {
					recovery = append(recovery, x.Error())
				}
				verifyDone()
			}
		}
		if x := verifyInactive(recoverCtx); x != nil {
			recovery = append(recovery, "originally inactive service state not preserved: "+x.Error())
		}
		if len(recovery) > 0 {
			// Recovery may have left a service using this JDK. Never delete it
			// merely because rollback could not be fully verified.
			keepWork = true
			retainLock = true
			err = fmt.Errorf("%w; recovery requires review: %s", err, strings.Join(recovery, "; "))
			fmt.Fprintf(log, "Java rollback requires review: %s\n", strings.Join(recovery, "; "))
			slog.Error("Java upgrade rollback requires review", "taskId", task.TaskID, "error", err)
		} else {
			recoverySafe = true
			slog.Info("Java upgrade rollback verified", "taskId", task.TaskID)
			fmt.Fprintln(log, "Restored previous Java default and Kafka service state")
			for _, service := range activeUnits {
				fmt.Fprintf(log, "Verified restored JVM and Kafka health for %s: %s\n", service.Name, previousJVMs[service.Name])
			}
		}
	}()
	if p["preview_fingerprint"] != "" {
		fresh, e := buildUpgradePreview(ctx, run, task, decision, services, activeUnits, previousJVMs, previousVersions)
		if e != nil {
			return e
		}
		if e = verifyPreviewFingerprint(fresh, p["preview_fingerprint"]); e != nil {
			return e
		}
	}
	recoverySafe = false
	if active {
		stopped = true
		if err = transitionServices(ctx, run, activeUnits, "stop"); err != nil {
			return err
		}
	}
	for _, service := range services {
		if err = verifyStoppedService(ctx, run, service.Name); err != nil {
			return err
		}
	}
	processes, err = run(ctx, "ps", "-eo", "pid=,comm=")
	if err != nil {
		return err
	}
	rechecked, modeErr := SelectUpgradeMode(ctx, run, processes, map[string]bool{})
	if modeErr != nil {
		return modeErr
	}
	if !kafkaOnly && rechecked.Mode != decision.Mode {
		return fmt.Errorf("Java upgrade mode changed after service stop; original Kafka state will be restored; refresh preview before retry")
	}
	if err = rejectSharedJava(ctx, run, processes, map[string]bool{}, home, previousReal); !kafkaOnly && err != nil {
		return err
	}
	current, err := run(ctx, "readlink", "--", javaLink)
	if err != nil || current != previous {
		return fmt.Errorf("Java default changed during the upgrade")
	}
	if rpmPlan != nil {
		hostCheckpoint.Phase = "RPM_INSTALLING"
		if err = saveHostRecovery(ctx, run, hostCheckpoint); err != nil {
			return err
		}
		rpmStarted = true
		keepWork = true // Preserve the journal and protected RPM if interrupted.
		if err = rpmPlan.install(ctx, run, log); err != nil {
			return err
		}
		if err = verifyJavaVersion(ctx, executor, binary, version); err != nil {
			return err
		}
		if !kafkaOnly {
			latest, e := run(ctx, "ps", "-eo", "pid=,comm=")
			if e != nil {
				return e
			}
			mode, e := SelectUpgradeMode(ctx, run, latest, map[string]bool{})
			if e != nil || mode.Mode != decision.Mode {
				return fmt.Errorf("Java usage changed during RPM install; refusing to change approved mode")
			}
			if e = rejectSharedJava(ctx, run, latest, map[string]bool{}, home, previousReal); e != nil {
				return e
			}
		}
		// Scripts/triggers were disabled: host defaults must still match preview.
		if err = alternatives.verify(ctx, run, previous, previousReal); err != nil {
			return err
		}
		if err = verifyCapturedJavaFile(ctx, run, profile.path, profile.original, profile.metadata); err != nil {
			return err
		}
	}
	switched = true
	fmt.Fprintf(log, "Selecting Java %s at separate installation %s; original JDK untouched at %s\n", version, jdk, home)
	binary = filepath.Join(jdk, "bin", "java")
	if !kafkaOnly {
		if previousReal != binary {
			defaultSwitched = true
			if targetAlternatives, err = alternatives.selectTarget(ctx, run, binary); err != nil {
				return err
			}
		}
		resolved, resolveErr := run(ctx, "readlink", "-f", "--", javaLink)
		if resolveErr != nil || resolved != binary {
			return fmt.Errorf("Java default does not point to the target JDK")
		}
		profileChanged = true
		if err = profile.apply(ctx, run, jdk); err != nil {
			return fmt.Errorf("configure system Java profile: %w", err)
		}
		fmt.Fprintln(log, "System Java login profile updated; existing shells require a fresh login")
	}
	runtimeChanged = true
	if kafkaOnly {
		if err = applyRuntimeOverrides(ctx, run, runtimeSaved, jdk); err != nil {
			return err
		}
		fmt.Fprintln(log, "KAFKA_ONLY: selected-unit Java overrides configured; system Java, alternatives and login profile preserved")
	} else {
		// Retire only our previous generated overrides. Keep administrator unit
		// settings, changing existing JAVA_HOME/JRE_HOME assignments in place.
		for _, saved := range runtimeSaved {
			for _, path := range []string{saved.path, saved.path + ".env"} {
				if _, err = run(ctx, "rm", "-f", "--", path); err != nil {
					return err
				}
			}
		}
		serviceFilesChanged = true
		if err = applyServiceJava(ctx, run, serviceFiles, false); err != nil {
			return err
		}
	}
	if _, err = run(ctx, "systemctl", "daemon-reload"); err != nil {
		return err
	}
	if kafkaOnly {
		fmt.Fprintf(log, "Selected Kafka services pinned to %s using unit-local overrides; administrator fragments unchanged\n", jdk)
	} else {
		fmt.Fprintf(log, "Existing Kafka service configuration aligned with %s; no additional systemd overrides created\n", jdk)
	}
	verifyDefault := func(c context.Context) error {
		if !kafkaOnly {
			return verifySystemJava(c, executor, run, jdk, version)
		}
		link, e := run(c, "readlink", "--", javaLink)
		real, re := run(c, "readlink", "-f", "--", javaLink)
		if e != nil || re != nil || link != previous || real != previousReal {
			return fmt.Errorf("KAFKA_ONLY system Java changed unexpectedly")
		}
		if e = verifyCapturedJavaFile(c, run, profile.path, profile.original, profile.metadata); e != nil {
			return e
		}
		if e = alternatives.verify(c, run, previous, previousReal); e != nil {
			return e
		}
		return verifyJavaVersion(c, executor, javaLink, oldVersion)
	}
	if err = verifyDefault(ctx); err != nil {
		return err
	}
	expectedDefault := binary
	if kafkaOnly {
		expectedDefault = previousReal
	}
	if err = targetAlternatives.verify(ctx, run, previous, expectedDefault); err != nil {
		return err
	}
	if active {
		if err = transitionServices(ctx, run, activeUnits, "start"); err != nil {
			return err
		}
		verifyCtx, done := context.WithTimeout(ctx, 90*time.Second)
		defer done()
		if err = waitAll(verifyCtx, binary); err != nil {
			return fmt.Errorf("Kafka did not verify on target Java %s: %w", version, err)
		}
		fmt.Fprintf(log, "Kafka is running on Java %s and health checks passed\n", version)
	} else {
		fmt.Fprintln(log, "Kafka remains stopped. Verify the running JVM after the next start.")
	}
	if err = verifyDefault(ctx); err != nil {
		return err
	}
	if err = verifyInactive(ctx); err != nil {
		return err
	}
	if err = targetAlternatives.verify(ctx, run, previous, expectedDefault); err != nil {
		return err
	}
	if alternatives != nil {
		fmt.Fprintf(log, "Verified target Java alternatives: mode=%s selection=%s\n", targetAlternatives.Mode, targetAlternatives.Value)
	}
	// Confirm the existing supported unit configuration is still aligned after
	// reload. A concurrent configuration change must not be reported successful.
	remaining, configErr := planJavaConfiguration(ctx, run, services, jdk)
	if kafkaOnly {
		remaining, configErr = nil, verifyKafkaOverrides(ctx, run, runtimeSaved, jdk)
	}
	if configErr != nil || len(remaining) != 0 {
		return fmt.Errorf("Kafka Java configuration validation failed after upgrade: %v (unaligned files: %d)", configErr, len(remaining))
	}
	fmt.Fprintf(log, "Verified upgrade mode %s, system Java invariants and selected Kafka target Java %s\n", decision.Mode, version)
	reportInactive()
	if hostCheckpoint != nil {
		hostCheckpoint.TargetAlternatives = targetAlternatives
	}
	if rpmPlan != nil {
		if err = rpmPlan.verify(ctx, run); err != nil {
			return err
		}
	}
	if err = completeHostCheckpoint(ctx, run, hostCheckpoint, log); err != nil {
		return fmt.Errorf("persist completed cross-host recovery checkpoint: %w", err)
	}
	keepWork = true
	fmt.Fprintf(log, "Upgrade mode %s verified; %d active Kafka service(s) runtime-verified, %d stopped service(s) pending start verification; target path %s; previous JDK retained at %s\n", decision.Mode, len(activeUnits), len(inactiveUnits), jdk, backup)
	return nil
}

// systemctl start returns before Kafka finishes starting. Require both the
// expected running JVM and Kafka health, including after restoring the old JDK.
func waitForJavaService(ctx context.Context, run func(context.Context, string, ...string) (string, error), unit, binary string, probe func(context.Context) error) error {
	last := "verification has not completed"
	failure := func() error {
		return fmt.Errorf("Kafka JVM and health verification: %w; last observation: %s", ctx.Err(), last)
	}
	for {
		if ctx.Err() != nil {
			return failure()
		}
		pid, pidErr := run(ctx, "systemctl", "show", "--property=MainPID", "--value", "--", unit)
		if pidErr != nil {
			last = fmt.Sprintf("MainPID query failed: %v", pidErr)
		} else if !regexp.MustCompile(`^[1-9][0-9]*$`).MatchString(pid) {
			last = fmt.Sprintf("no running main process (MainPID=%q)", pid)
		} else {
			exe, exeErr := run(ctx, "readlink", "-f", "--", "/proc/"+pid+"/exe")
			if exeErr != nil {
				last = fmt.Sprintf("cannot resolve JVM for PID %s: %v", pid, exeErr)
			} else if exe != binary {
				last = fmt.Sprintf("PID %s runs %s; expected %s; check service JAVA_HOME or explicit Java path", pid, exe, binary)
			} else if probeErr := probe(ctx); probeErr != nil {
				last = fmt.Sprintf("target JVM verified but Kafka health failed: %v", probeErr)
			} else {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return failure()
		case <-time.After(2 * time.Second):
		}
	}
}

func switchJavaLink(ctx context.Context, run func(context.Context, string, ...string) (string, error), target string) error {
	dir, err := run(ctx, "mktemp", "-d", "/usr/bin/.tantor-java-XXXXXXXX")
	if err != nil {
		return err
	}
	if !regexp.MustCompile(`^/usr/bin/\.tantor-java-[A-Za-z0-9]+$`).MatchString(dir) {
		return fmt.Errorf("unexpected Java link work directory")
	}
	defer func() { _, _ = run(context.WithoutCancel(ctx), "rm", "-rf", "--", dir) }()
	link := filepath.Join(dir, "java")
	if _, err = run(ctx, "ln", "-s", "--", target, link); err != nil {
		return err
	}
	_, err = run(ctx, "mv", "-Tf", "--", link, "/usr/bin/java")
	return err
}

func InspectArchive(path, version string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	gz, err := gzip.NewReader(file)
	if err != nil {
		return err
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	var root string
	var release, binary bool
	var bytes int64
	seen := map[string]bool{}
	segment := regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.+-]*$`)
	licenseTarget := regexp.MustCompile(`^\.\./[A-Za-z0-9][A-Za-z0-9_.-]*/[A-Za-z0-9][A-Za-z0-9_.-]*$`)
	arch := map[string]string{"amd64": "x86_64", "arm64": "aarch64"}[runtime.GOARCH]
	for count := 0; ; count++ {
		h, readErr := tr.Next()
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return readErr
		}
		name := strings.TrimSuffix(strings.TrimPrefix(h.Name, "./"), "/")
		parts := strings.Split(name, "/")
		bytes += h.Size
		if count >= 10000 || h.Size < 0 || bytes > 2<<30 || seen[name] {
			return fmt.Errorf("JDK archive exceeds limits or contains duplicate entries")
		}
		seen[name] = true
		for _, part := range parts {
			if !segment.MatchString(part) {
				return fmt.Errorf("invalid JDK archive entry %q", h.Name)
			}
		}
		if root == "" {
			root = parts[0]
		}
		if parts[0] != root || (len(parts) == 1 && h.Typeflag != tar.TypeDir) || h.Mode&07000 != 0 {
			return fmt.Errorf("unexpected JDK archive entry %q", h.Name)
		}
		switch h.Typeflag {
		case tar.TypeDir, tar.TypeReg:
		case tar.TypeSymlink:
			if len(parts) != 4 || parts[1] != "legal" || !licenseTarget.MatchString(h.Linkname) {
				return fmt.Errorf("unexpected JDK archive link %q", h.Name)
			}
		default:
			return fmt.Errorf("unsupported JDK archive entry %q", h.Name)
		}
		switch strings.Join(parts[1:], "/") {
		case "release":
			if h.Typeflag != tar.TypeReg || h.Size > 16384 {
				return fmt.Errorf("invalid JDK release metadata")
			}
			data, readErr := io.ReadAll(tr)
			if readErr != nil {
				return readErr
			}
			props := map[string]string{}
			for _, line := range strings.Split(string(data), "\n") {
				if k, v, ok := strings.Cut(line, "="); ok {
					props[k] = strings.Trim(strings.TrimSpace(v), "\"")
				}
			}
			release = arch != "" && props["OS_NAME"] == "Linux" && props["OS_ARCH"] == arch && props["JAVA_VERSION"] == version
		case "bin/java":
			binary = h.Typeflag == tar.TypeReg && h.Mode&0111 != 0 && h.Size > 0
		}
	}
	if !release || !binary {
		return fmt.Errorf("JDK does not match Linux architecture, exact version or executable layout")
	}
	return nil
}

// ValidVersion accepts exact numeric release versions, including vendor patch releases.
// Archive metadata and the extracted executable must still report this exact value.
func ValidVersion(version string) bool {
	return javaVersionPattern.MatchString(version)
}

func Allowed(oldVersion, target string) bool {
	if !javaVersionPattern.MatchString(oldVersion) || !javaVersionPattern.MatchString(target) {
		return false
	}
	old, next := strings.Split(oldVersion, "."), strings.Split(target, ".")
	if old[0] == "17" && next[0] == "25" {
		return false
	}
	for i := 0; i < 4; i++ {
		a, b := "0", "0"
		if i < len(old) {
			a = old[i]
		}
		if i < len(next) {
			b = next[i]
		}
		x, err1 := strconv.Atoi(a)
		y, err2 := strconv.Atoi(b)
		if err1 != nil || err2 != nil {
			return false
		}
		if y != x {
			return y > x
		}
	}
	return false
}

// ArchivePath accepts only an approved absolute parcel directory and artifact UUID.
func ArchivePath(base, id string) (string, error) {
	base, err := taskvalidate.ApprovedPath(base)
	if err != nil || !javaArtifactPattern.MatchString(id) {
		return "", fmt.Errorf("approved parcel directory and artifact UUID required")
	}
	return filepath.Join(base, ".downloads", "java-"+id+".tar.gz"), nil
}
