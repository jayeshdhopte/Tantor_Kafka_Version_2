//go:build linux

package javaupgrade

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"io.translab/tantor-agent/pkg/api"
)

func TestMain(m *testing.M) {
	// No regression test may inspect or rewrite the host's login configuration.
	systemJavaEnvironmentPaths, systemJavaProfileGlob = nil, ""
	os.Exit(m.Run())
}

type environmentExecutor struct {
	crossExecutor
	files map[string]bool
}

func (f environmentExecutor) RunSudo(c context.Context, cmd string, args ...string) (string, string, error) {
	if cmd == "install" && f.files[args[len(args)-1]] {
		out, e := localJavaFileCommand(c, cmd, args...)
		return out, "", e
	}
	return f.crossExecutor.RunSudo(c, cmd, args...)
}

func TestEnvironmentUpgradeAndFailureRollbackEndToEndFixture(t *testing.T) {
	for _, failure := range []bool{false, true} {
		t.Run(map[bool]string{false: "success", true: "startFailure"}[failure], func(t *testing.T) {
			base, task := crossFixture(t)
			env, global := filepath.Join(base.unitDir, "kafka.env"), filepath.Join(base.unitDir, "login.sh")
			content := "JAVA_HOME=" + base.originalHome + "\nPATH=" + base.originalHome + "/bin:/usr/bin\nKEEP=unchanged\n"
			for _, p := range []string{env, global} {
				if e := os.WriteFile(p, []byte(content), 0600); e != nil {
					t.Fatal(e)
				}
			}
			for _, name := range []string{"broker.service", "controller.service"} {
				if e := os.WriteFile(filepath.Join(base.unitDir, name), []byte("[Service]\nEnvironmentFile="+env+"\nExecStart=/opt/kafka/bin/kafka-server-start.sh\n"), 0644); e != nil {
					t.Fatal(e)
				}
			}
			previous := systemJavaEnvironmentPaths
			systemJavaEnvironmentPaths = []string{global}
			defer func() { systemJavaEnvironmentPaths = previous }()
			base.failStart = failure
			f := environmentExecutor{base, map[string]bool{env: true, global: true}}
			var out strings.Builder
			err := Run(context.Background(), f, task, &out)
			if failure {
				if err == nil || !strings.Contains(out.String(), "Restored previous Java default") {
					t.Fatalf("rollback missing: %v %s", err, out.String())
				}
			} else {
				if err != nil {
					t.Fatal(err, out.String())
				}
				for _, p := range []string{env, global} {
					data, _ := os.ReadFile(p)
					if !strings.Contains(string(data), "JAVA_HOME="+f.runtimeTarget) || !strings.Contains(string(data), "PATH="+f.runtimeTarget+"/bin:/usr/bin") {
						t.Fatal(string(data))
					}
				}
				params := map[string]string{}
				for k, v := range task.Parameters {
					params[k] = v
				}
				params["operation"] = "ROLLBACK"
				params["recovery_task_id"] = task.TaskID
				params["recovery_work"] = f.work
				if err = Run(context.Background(), f, &api.Task{TaskID: "00000000-0000-4000-8000-000000000011", Parameters: params}, &out); err != nil {
					t.Fatal(err, out.String())
				}
			}
			for _, p := range []string{env, global} {
				data, _ := os.ReadFile(p)
				if string(data) != content {
					t.Fatalf("not restored %s: %s", p, data)
				}
				info, _ := os.Stat(p)
				if info.Mode().Perm() != 0600 {
					t.Fatal("permissions changed")
				}
			}
			if !f.active["broker.service"] || f.active["controller.service"] {
				t.Fatal("service states not restored")
			}
		})
	}
}

func TestLiteralJavaEnvironmentAndServicePATH(t *testing.T) {
	root := t.TempDir()
	old, target := filepath.Join(root, "old"), filepath.Join(root, "new")
	if err := os.MkdirAll(filepath.Join(old, "bin"), 0755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"release", "bin/java"} {
		if err := os.WriteFile(filepath.Join(old, name), []byte("fixture"), 0644); err != nil {
			t.Fatal(err)
		}
	}
	text := "# keep\nJAVA_HOME=\"" + old + "\"\nPATH=" + old + "/bin:/usr/bin:/custom/tools\nOTHER=keep\n"
	got, err := rewriteJavaEnvironment(text, target)
	if err != nil || !strings.Contains(got, "PATH="+target+"/bin:/usr/bin:/custom/tools") || !strings.Contains(got, "OTHER=keep") {
		t.Fatalf("%s %v", got, err)
	}
	unit, err := rewriteServiceJava("[Service]\nEnvironment=\"PATH="+old+"/bin:/usr/bin\"\n", target)
	if err != nil || !strings.Contains(unit, "PATH="+target+"/bin:/usr/bin") || strings.Contains(unit, "JAVA_HOME=") {
		t.Fatalf("%s %v", unit, err)
	}
	for _, unsafe := range []string{"JAVA_HOME=$(evil)", "if true; then JAVA_HOME=/old; fi", "PATH=$UNKNOWN/bin:/usr/bin"} {
		if _, err := rewriteJavaEnvironment(unsafe, target); err == nil {
			t.Fatalf("accepted %s", unsafe)
		}
	}
	for _, unsafe := range []string{"export JAVA_HOME=/old/jdk", "PATH=$JAVA_HOME/bin:/usr/bin"} {
		if _, err := rewriteLiteralEnvironmentFile(unsafe, target); err == nil {
			t.Fatalf("accepted shell syntax in systemd environment file: %s", unsafe)
		}
	}
}

func TestEnvironmentFileResetDoesNotModifyUnusedFile(t *testing.T) {
	root := t.TempDir()
	unit, drop, unused := filepath.Join(root, "kafka.service"), filepath.Join(root, "10-reset.conf"), filepath.Join(root, "unused.env")
	for p, text := range map[string]string{unit: "[Service]\nEnvironmentFile=" + unused + "\n", drop: "[Service]\nEnvironmentFile=\n", unused: "JAVA_HOME=/leave/unchanged\n"} {
		if err := os.WriteFile(p, []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	previous := serviceUnitRoots
	serviceUnitRoots = []string{root + "/"}
	defer func() { serviceUnitRoots = previous }()
	run := func(c context.Context, cmd string, args ...string) (string, error) {
		if cmd == "systemctl" {
			if args[1] == "--property=FragmentPath" {
				return unit, nil
			}
			return drop, nil
		}
		return localJavaFileCommand(c, cmd, args...)
	}
	files, err := planServiceJava(context.Background(), run, []ServiceTarget{{Name: "kafka.service"}}, "/new/jdk")
	if err != nil || len(files) != 0 {
		t.Fatalf("reset environment file should not be changed: %+v %v", files, err)
	}
}

func TestPreviewRejectsChangedEnvironmentFile(t *testing.T) {
	f, task := crossFixture(t)
	file := filepath.Join(f.unitDir, "kafka.env")
	if err := os.WriteFile(file, []byte("JAVA_HOME="+f.originalHome+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	unit := filepath.Join(f.unitDir, "broker.service")
	data, _ := os.ReadFile(unit)
	data = append(data, []byte("EnvironmentFile="+file+"\n")...)
	if err := os.WriteFile(unit, data, 0644); err != nil {
		t.Fatal(err)
	}
	run := func(c context.Context, cmd string, args ...string) (string, error) {
		out, _, e := f.RunSudo(c, cmd, args...)
		return strings.TrimSpace(out), e
	}
	decision := ModeDecision{Mode: SystemLevelMode, Reason: "test"}
	one, err := buildUpgradePreview(context.Background(), run, task, decision, []ServiceTarget{{Name: "broker.service"}}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(file, []byte("JAVA_HOME=/other/jdk\n"), 0600); err != nil {
		t.Fatal(err)
	}
	two, err := buildUpgradePreview(context.Background(), run, task, decision, []ServiceTarget{{Name: "broker.service"}}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = verifyPreviewFingerprint(two, one.Fingerprint); err == nil {
		t.Fatal("changed EnvironmentFile did not invalidate preview")
	}
}

func TestEnvironmentFileAndGlobalConfigurationRestore(t *testing.T) {
	root := t.TempDir()
	unit, env, global := filepath.Join(root, "kafka.service"), filepath.Join(root, "kafka.env"), filepath.Join(root, "environment")
	for p, text := range map[string]string{unit: "[Service]\nEnvironmentFile=" + env + "\nExecStart=/opt/kafka/bin/kafka-server-start.sh\n", env: "JAVA_HOME=/old/jdk\nSECRET=unchanged\n", global: "JAVA_HOME=/old/jdk\n"} {
		if err := os.WriteFile(p, []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	previousRoots, previousPaths := serviceUnitRoots, systemJavaEnvironmentPaths
	serviceUnitRoots, systemJavaEnvironmentPaths = []string{root + "/"}, []string{global}
	defer func() { serviceUnitRoots, systemJavaEnvironmentPaths = previousRoots, previousPaths }()
	run := func(c context.Context, cmd string, args ...string) (string, error) {
		if cmd == "systemctl" {
			if args[1] == "--property=FragmentPath" {
				return unit, nil
			}
			return "", nil
		}
		return localJavaFileCommand(c, cmd, args...)
	}
	files, err := planJavaConfiguration(context.Background(), run, []ServiceTarget{{Name: "kafka.service"}}, "/new/jdk")
	if err != nil || len(files) != 2 {
		t.Fatalf("files=%d %v", len(files), err)
	}
	if err = applyServiceJava(context.Background(), run, files, false); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(env)
	if string(data) != "JAVA_HOME=/new/jdk\nSECRET=unchanged\n" {
		t.Fatal(string(data))
	}
	if err = applyServiceJava(context.Background(), run, files, true); err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if err := verifyCapturedJavaFile(context.Background(), run, f.path, f.before, f.metadata); err != nil {
			t.Fatal(err)
		}
	}
	// No JAVA_HOME was injected into the system-default service fragment.
	data, _ = os.ReadFile(unit)
	if strings.Contains(string(data), "JAVA_HOME=") {
		t.Fatal(string(data))
	}
}
