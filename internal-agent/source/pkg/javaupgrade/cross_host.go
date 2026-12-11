package javaupgrade

// Cross-host recovery deliberately does not invoke the normal upgrade path:
// only the root-owned checkpoint of this exact completed task can restore a JDK.
import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"time"

	"io.translab/tantor-agent/pkg/api"
)

type recoveryFile struct {
	Path                          string
	Before, After                 []byte
	BeforeMetadata, AfterMetadata *javaFileMetadata
}
type hostRecovery struct {
	RPM *rpmTransaction

	TaskID, Version, OldVersion, Home, Work, OriginalLink, OriginalBinary, Phase string
	TargetHome                                                                   string
	Mode                                                                         string
	ProfilePath                                                                  string
	TargetAlternatives                                                           *javaAlternatives
	Parameters                                                                   map[string]string
	Active, Inactive                                                             []ServiceTarget
	PreviousJVMs, PreviousVersions, Units                                        map[string]string
	Alternatives                                                                 *javaAlternatives
	Files                                                                        []recoveryFile
}

func saveHostRecovery(ctx context.Context, run javaRunner, r *hostRecovery) error {
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	// Write a sibling then rename: an interrupted write must never publish half JSON.
	path := filepath.Join(r.Work, "cross-host-recovery.json")
	if err = writeJavaFile(ctx, run, path+".new", data, "0600"); err != nil {
		return err
	}
	_, err = run(ctx, "mv", "-Tf", "--", path+".new", path)
	return err
}

func checkpointHost(ctx context.Context, run javaRunner, task *api.Task, work, home, oldVersion, link, binary string, alternatives *javaAlternatives, active, inactive []ServiceTarget, previousJVMs, previousVersions map[string]string, profile javaProfile, files []serviceJavaFile, overrides []runtimeOverride) (*hostRecovery, error) {
	if task.Parameters["cross_host_rollback"] != "true" {
		return nil, nil
	}
	if !javaArtifactPattern.MatchString(task.TaskID) {
		return nil, fmt.Errorf("cross-host recovery requires the original task UUID")
	}
	r := &hostRecovery{TaskID: task.TaskID, Version: task.Parameters["target_version"], OldVersion: oldVersion, Home: home, Work: work, OriginalLink: link, OriginalBinary: binary, Phase: "PREPARED", Parameters: task.Parameters, Active: active, Inactive: inactive, PreviousJVMs: previousJVMs, PreviousVersions: previousVersions, Alternatives: alternatives, Units: map[string]string{}}
	r.ProfilePath = profile.path
	paths := map[string]bool{profile.path: true}
	for _, f := range files {
		paths[f.path] = true
	}
	for _, f := range overrides {
		paths[f.path] = true
		paths[f.path+".env"] = true
	}
	for path := range paths {
		data, meta, err := captureJavaFile(ctx, run, path)
		if err != nil {
			return nil, err
		}
		r.Files = append(r.Files, recoveryFile{Path: path, Before: data, BeforeMetadata: meta})
	}
	for _, s := range append(append([]ServiceTarget{}, active...), inactive...) {
		text, err := run(ctx, "systemctl", "cat", "--", s.Name)
		if err != nil {
			return nil, err
		}
		r.Units[s.Name] = text
	}
	return r, saveHostRecovery(ctx, run, r)
}

func completeHostCheckpoint(ctx context.Context, run javaRunner, r *hostRecovery, log io.Writer) error {
	if r == nil {
		return nil
	}
	for i := range r.Files {
		data, meta, err := captureJavaFile(ctx, run, r.Files[i].Path)
		if err != nil {
			return err
		}
		r.Files[i].After = data
		r.Files[i].AfterMetadata = meta
	}
	for unit := range r.Units {
		text, err := run(ctx, "systemctl", "cat", "--", unit)
		if err != nil {
			return err
		}
		r.Units[unit] = text
	}
	r.Phase = "COMPLETED"
	if err := saveHostRecovery(ctx, run, r); err != nil {
		return err
	}
	fmt.Fprintf(log, "JAVA_CROSS_RECOVERY %s %s\n", r.TaskID, r.Work)
	return nil
}

func loadHostRecovery(ctx context.Context, run javaRunner, p map[string]string) (*hostRecovery, error) {
	work := p["recovery_work"]
	if !filepath.IsAbs(work) || filepath.Clean(work) != work || !regexp.MustCompile(`^\.tantor-java-stage-[A-Za-z0-9]+$`).MatchString(filepath.Base(work)) {
		return nil, fmt.Errorf("invalid Java recovery directory")
	}
	real, err := run(ctx, "readlink", "-f", "--", work)
	if err != nil || real != work {
		return nil, fmt.Errorf("Java recovery directory changed or is symlinked")
	}
	data, meta, err := captureJavaFile(ctx, run, filepath.Join(work, "cross-host-recovery.json"))
	if err != nil {
		return nil, err
	}
	if meta == nil || meta.Mode != "0600" || meta.UID != "0" {
		return nil, fmt.Errorf("a root-owned private Java recovery receipt is required")
	}
	var r hostRecovery
	if err = json.Unmarshal(data, &r); err != nil {
		return nil, fmt.Errorf("invalid Java recovery receipt: %w", err)
	}
	if !javaArtifactPattern.MatchString(p["recovery_task_id"]) || r.TaskID != p["recovery_task_id"] || r.Work != work || filepath.Dir(r.Home) != filepath.Dir(work) || filepath.Clean(r.Home) != r.Home || r.Home == work {
		return nil, fmt.Errorf("Java recovery task/path binding differs")
	}
	for _, key := range []string{"service_name", "service_role", "artifact_id", "target_version", "kafka_home", "health_endpoint", "parcel_dir", "agent_id", "kafka_cluster_id", "node_id", "config_path", "file_name", "package_format"} {
		if p[key] != r.Parameters[key] {
			return nil, fmt.Errorf("Java recovery binding differs: %s", key)
		}
	}
	return &r, nil
}

func rollbackHost(ctx context.Context, executor Executor, task *api.Task, output *strings.Builder, discoveredUnit string) (err error) {
	if runtime.GOOS != "linux" {
		return fmt.Errorf("Java recovery requires Linux")
	}
	log, finish := wrapProgress(ctx, output)
	defer finish()
	if !javaUpgradeLock.TryLock() {
		return fmt.Errorf("another Java operation is running")
	}
	defer javaUpgradeLock.Unlock()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	run := func(c context.Context, cmd string, args ...string) (string, error) {
		out, stderr, e := executor.RunSudo(c, cmd, args...)
		if e != nil {
			return "", fmt.Errorf("%s: %w: %s", cmd, e, stderr)
		}
		return strings.TrimSpace(out), nil
	}
	r, err := loadHostRecovery(ctx, run, task.Parameters)
	if err != nil {
		return err
	}
	if r.RPM != nil && (r.RPM.Archive != filepath.Join(r.Work, "jdk.rpm") || r.RPM.Info.ReleaseJavaVersion != r.Version || (r.RPM.Manager != "dnf" && r.RPM.Manager != "yum")) {
		return fmt.Errorf("invalid durable RPM recovery binding")
	}
	services := append(append([]ServiceTarget{}, r.Active...), r.Inactive...)
	if len(services) == 0 || len(services) > 2 {
		return fmt.Errorf("invalid recovery services")
	}
	found := false
	for _, s := range services {
		if e := validateServiceTarget(s); e != nil {
			return e
		}
		if strings.TrimSuffix(s.Name, ".service") == task.Parameters["service_name"] {
			found = true
		}
	}
	if len(services) == 2 {
		copyServices := append([]ServiceTarget{}, services...)
		if e := validateSeparateServices(copyServices, task.Parameters["service_name"]+".service"); e != nil {
			return e
		}
	}
	if !found || (discoveredUnit != "" && strings.TrimSuffix(discoveredUnit, ".service") != task.Parameters["service_name"]) {
		return fmt.Errorf("Java recovery service binding differs")
	}
	verifyOriginal := func(c context.Context) error {
		resolved, e := run(c, "readlink", "-f", "--", "/usr/bin/java")
		if e != nil || resolved != r.OriginalBinary {
			return fmt.Errorf("original system Java path was not restored")
		}
		if e = verifyJavaVersion(c, executor, "/usr/bin/java", r.OldVersion); e != nil {
			return e
		}
		if e = r.Alternatives.verify(c, run, r.OriginalLink, r.OriginalBinary); e != nil {
			return e
		}
		for _, f := range r.Files {
			if e = verifyCapturedJavaFile(c, run, f.Path, f.Before, f.BeforeMetadata); e != nil {
				return e
			}
		}
		for _, s := range r.Active {
			binary := r.PreviousJVMs[s.Name]
			if e = waitForJavaService(c, run, s.Name, binary, func(pc context.Context) error { return probeKafkaService(pc, executor, s) }); e != nil {
				return e
			}
			if e = verifyJavaVersion(c, executor, binary, r.PreviousVersions[s.Name]); e != nil {
				return e
			}
		}
		for _, s := range r.Inactive {
			if e = verifyStoppedService(c, run, s.Name); e != nil {
				return e
			}
		}
		return nil
	}
	if r.Phase == "ROLLED_BACK" {
		if err = verifyOriginal(ctx); err == nil {
			fmt.Fprintln(log, "JAVA_CROSS_ROLLBACK_VERIFIED "+r.TaskID)
		}
		return err
	}
	if r.Phase != "COMPLETED" {
		return fmt.Errorf("Java recovery phase %s requires inspection; no blind replay", r.Phase)
	}
	lock := filepath.Join(filepath.Dir(r.Home), "."+filepath.Base(r.Home)+".tantor-upgrade.lock")
	if _, err = run(ctx, "mkdir", "--", lock); err != nil {
		return fmt.Errorf("Java recovery lock unavailable: %w", err)
	}
	retain := false
	defer func() {
		if !retain {
			_, _ = run(context.WithoutCancel(ctx), "rmdir", "--", lock)
		}
	}()
	// Refuse a stale checkpoint after another upgrade, an administrator edit, or
	// a newly running application sharing the JDK. All checks precede service stops.
	real, e := run(ctx, "readlink", "-f", "--", r.Home)
	if e != nil || real != r.Home {
		return fmt.Errorf("Java home changed before recovery")
	}
	kafkaOnly := r.Mode == string(KafkaOnlyMode)
	if r.Mode != "" && r.Mode != string(SystemLevelMode) && !kafkaOnly {
		return fmt.Errorf("unsupported recovery upgrade mode")
	}
	expectedSystemVersion := r.Version
	if kafkaOnly {
		expectedSystemVersion = r.OldVersion
	}
	if err = verifyJavaVersion(ctx, executor, "/usr/bin/java", expectedSystemVersion); err != nil {
		return err
	}
	targetHome := r.Home
	selectedAlternatives := r.Alternatives
	if r.TargetHome != "" {
		targetHome = r.TargetHome
		selectedAlternatives = r.TargetAlternatives
		if r.RPM != nil {
			if targetHome != r.RPM.Info.JDKHome || validateParallelRPMLayout(r.RPM.Info, r.RPM.Files, r.Home) != nil {
				return fmt.Errorf("invalid RPM target installation binding")
			}
			if err = r.RPM.verify(ctx, run); err != nil {
				return err
			}
		} else if filepath.Dir(targetHome) != filepath.Dir(r.Home) || targetHome == r.Home || !strings.HasPrefix(filepath.Base(targetHome), "jdk-"+r.Version+"-") {
			return fmt.Errorf("invalid target installation binding")
		}
	}
	resolved, e := run(ctx, "readlink", "-f", "--", "/usr/bin/java")
	expectedSystemBinary := filepath.Join(targetHome, "bin", "java")
	if kafkaOnly {
		expectedSystemBinary = r.OriginalBinary
	}
	if e != nil || resolved != expectedSystemBinary {
		return fmt.Errorf("system Java drifted before recovery")
	}
	if err = selectedAlternatives.verify(ctx, run, r.OriginalLink, resolved); err != nil {
		return err
	}
	for _, f := range r.Files {
		if err = verifyCapturedJavaFile(ctx, run, f.Path, f.After, f.AfterMetadata); err != nil {
			return err
		}
	}
	allowed := map[string]bool{}
	for _, s := range r.Active {
		text, e := run(ctx, "systemctl", "cat", "--", s.Name)
		if e != nil || text != r.Units[s.Name] {
			return fmt.Errorf("service configuration drifted: %s", s.Name)
		}
		pid, e := run(ctx, "systemctl", "show", "--property=MainPID", "--value", "--", s.Name)
		if e != nil || !regexp.MustCompile(`^[1-9][0-9]*$`).MatchString(pid) {
			return fmt.Errorf("Kafka is not running before recovery: %s", s.Name)
		}
		exe, e := run(ctx, "readlink", "-f", "--", "/proc/"+pid+"/exe")
		if e != nil || exe != filepath.Join(targetHome, "bin", "java") {
			return fmt.Errorf("Kafka JVM drifted: %s", s.Name)
		}
		allowed[pid] = true
		if err = probeKafkaService(ctx, executor, s); err != nil {
			return err
		}
	}
	for _, s := range r.Inactive {
		text, e := run(ctx, "systemctl", "cat", "--", s.Name)
		if e != nil || text != r.Units[s.Name] {
			return fmt.Errorf("service configuration drifted: %s", s.Name)
		}
		if err = verifyStoppedService(ctx, run, s.Name); err != nil {
			return err
		}
	}
	processes, e := run(ctx, "ps", "-eo", "pid=,comm=")
	if e != nil {
		return e
	}
	if err = rejectSharedJava(ctx, run, processes, allowed, targetHome, filepath.Join(targetHome, "bin", "java")); err != nil {
		return err
	}
	backup := filepath.Join(r.Work, "previous-jdk")
	if r.TargetHome != "" {
		backup = r.Home
	}
	previousBinary := filepath.Join(backup, "bin", "java")
	if r.TargetHome != "" {
		previousBinary = r.OriginalBinary
	}
	if err = verifyJavaVersion(ctx, executor, previousBinary, r.OldVersion); err != nil {
		return fmt.Errorf("previous JDK backup cannot be verified: %w", err)
	}
	r.Phase = "RESTORING"
	if err = saveHostRecovery(ctx, run, r); err != nil {
		return err
	}
	retain = true // Any interruption from here requires inspection, never automatic replay.
	fmt.Fprintln(log, "Cross-host recovery: stopping previously active Kafka services and restoring verified original JDK/configuration")
	if err = transitionServices(ctx, run, r.Active, "stop"); err != nil {
		return err
	}
	for _, s := range services {
		if err = verifyStoppedService(ctx, run, s.Name); err != nil {
			return err
		}
	}
	processes, err = run(ctx, "ps", "-eo", "pid=,comm=")
	if err != nil {
		return err
	}
	if err = rejectSharedJava(ctx, run, processes, map[string]bool{}, targetHome, filepath.Join(targetHome, "bin", "java")); err != nil {
		return err
	}
	if r.TargetHome == "" {
		if _, err = run(ctx, "mv", "-T", "--", r.Home, filepath.Join(r.Work, "rolled-back-target-jdk")); err != nil {
			return err
		}
		if _, err = run(ctx, "mv", "-T", "--", backup, r.Home); err != nil {
			return err
		}
	}
	if !kafkaOnly && r.Alternatives == nil {
		if err = switchJavaLink(ctx, run, r.OriginalLink); err != nil {
			return err
		}
	}
	for _, f := range r.Files {
		if kafkaOnly && f.Path == r.ProfilePath {
			continue
		}
		if f.BeforeMetadata == nil {
			_, err = run(ctx, "rm", "-f", "--", f.Path)
		} else {
			err = writeCapturedJavaFile(ctx, run, f.Path, f.Before, f.BeforeMetadata)
		}
		if err != nil {
			return err
		}
	}
	if _, err = run(ctx, "systemctl", "daemon-reload"); err != nil {
		return err
	}
	if !kafkaOnly {
		if err = r.Alternatives.restore(ctx, run, r.OriginalLink, r.OriginalBinary); err != nil {
			return err
		}
	}
	if r.RPM != nil {
		if err = r.RPM.rollback(ctx, run, log); err != nil {
			return err
		}
	}
	if err = transitionServices(ctx, run, r.Active, "start"); err != nil {
		return err
	}
	verifyCtx, done := context.WithTimeout(ctx, 90*time.Second)
	defer done()
	if err = verifyOriginal(verifyCtx); err != nil {
		return err
	}
	r.Phase = "ROLLED_BACK"
	if err = saveHostRecovery(ctx, run, r); err != nil {
		return err
	}
	retain = false
	fmt.Fprintln(log, "JAVA_CROSS_ROLLBACK_VERIFIED "+r.TaskID)
	return nil
}
