//go:build linux

package javaupgrade

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"io.translab/tantor-agent/pkg/api"
)

// All system commands are simulated. Unit-local files live only in t.TempDir.
type kafkaOnlyExecutor struct {
	crossExecutor
	forbidden  []string
	failTarget bool
	failHealth bool
	cancel     context.CancelFunc
}

func (f *kafkaOnlyExecutor) Run(c context.Context, cmd string, args ...string) (string, string, error) {
	if f.failHealth && f.runtimeTarget != "" && strings.HasSuffix(cmd, "kafka-topics.sh") {
		f.cancel()
		return "", "", fmt.Errorf("injected Kafka-only target health failure")
	}
	return f.crossExecutor.Run(c, cmd, args...)
}

func (f *kafkaOnlyExecutor) RunSudo(c context.Context, cmd string, args ...string) (string, string, error) {
	dest := ""
	if len(args) > 0 {
		dest = args[len(args)-1]
	}
	if cmd == "readlink" && dest == "/proc/1734/exe" {
		return "/usr/share/elasticsearch/jdk/bin/java", "", nil
	}
	if cmd == "readlink" && strings.HasPrefix(dest, "/proc/") {
		if f.runtimeTarget != "" {
			return filepath.Join(f.runtimeTarget, "bin/java"), "", nil
		}
		return filepath.Join(f.originalHome, "bin/java"), "", nil
	}
	if cmd == "ln" || (cmd == "install" && dest == javaProfilePath) || (cmd == "env" && len(args) > 2 && args[2] != "--query" && args[2] != "--display") {
		f.forbidden = append(f.forbidden, cmd+" "+strings.Join(args, " "))
		return "", "", fmt.Errorf("forbidden global mutation")
	}
	if cmd == "systemctl" && args[0] == "start" && f.failTarget && f.runtimeTarget != "" {
		f.failTarget = false
		return "", "", fmt.Errorf("injected Kafka-only target start failure")
	}
	if (cmd == "install" || cmd == "rm") && strings.HasPrefix(dest, runtimeUnitRoot+"/") {
		if cmd == "rm" {
			e := os.Remove(dest)
			if os.IsNotExist(e) {
				e = nil
			}
			if strings.HasSuffix(dest, ".env") {
				f.runtimeTarget = ""
			}
			return "", "", e
		}
		data, e := os.ReadFile(args[len(args)-2])
		if e != nil {
			return "", "", e
		}
		e = os.WriteFile(dest, data, 0644)
		if strings.HasSuffix(dest, ".env") {
			for _, line := range strings.Split(string(data), "\n") {
				if strings.HasPrefix(line, "JAVA_HOME=") {
					f.runtimeTarget = strings.TrimPrefix(line, "JAVA_HOME=")
				}
			}
		}
		return "", "", e
	}
	return f.crossExecutor.RunSudo(c, cmd, args...)
}

func TestKafkaOnlyUpgradeAndRecoveryPreserveSystemJava(t *testing.T) {
	for _, scenario := range []string{"success", "startFailure", "healthFailure"} {
		t.Run(scenario, func(t *testing.T) {
			failure := scenario != "success"
			base, task := crossFixture(t)
			oldRoot := runtimeUnitRoot
			runtimeUnitRoot = filepath.Join(filepath.Dir(base.originalHome), "overrides")
			t.Cleanup(func() { runtimeUnitRoot = oldRoot })
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			f := &kafkaOnlyExecutor{crossExecutor: base, failTarget: scenario == "startFailure", failHealth: scenario == "healthFailure", cancel: cancel}
			f.unrelated = true
			task.Parameters["upgrade_mode"] = string(KafkaOnlyMode)
			original := f.current
			profile, _ := os.ReadFile(javaProfilePath)
			profileInfo, _ := os.Stat(javaProfilePath)
			unit, _ := os.ReadFile(filepath.Join(f.unitDir, "broker.service"))
			var logs strings.Builder
			err := Run(ctx, f, task, &logs)
			if failure {
				if err == nil || !strings.Contains(logs.String(), "Restored previous Java default") {
					t.Fatalf("expected verified rollback: %v %s", err, logs.String())
				}
			} else {
				if err != nil {
					t.Fatal(err, logs.String())
				}
				if f.runtimeTarget == "" || f.current != original {
					t.Fatal("Kafka target not selected independently of system Java")
				}
				line := ""
				for _, s := range strings.Split(logs.String(), "\n") {
					if strings.HasPrefix(s, "JAVA_CROSS_RECOVERY ") {
						line = s
					}
				}
				fields := strings.Fields(line)
				if len(fields) != 3 {
					t.Fatal("missing durable recovery receipt", logs.String())
				}
				params := map[string]string{}
				for k, v := range task.Parameters {
					params[k] = v
				}
				params["operation"] = "ROLLBACK"
				params["recovery_task_id"] = task.TaskID
				params["recovery_work"] = fields[2]
				logs.Reset()
				if e := Run(context.Background(), f, &api.Task{TaskID: "00000000-0000-4000-8000-000000000007", Parameters: params}, &logs); e != nil {
					t.Fatal(e, logs.String())
				}
				if !strings.Contains(logs.String(), "JAVA_CROSS_ROLLBACK_VERIFIED") {
					t.Fatal(logs.String())
				}
			}
			currentProfile, _ := os.ReadFile(javaProfilePath)
			afterInfo, _ := os.Stat(javaProfilePath)
			currentUnit, _ := os.ReadFile(filepath.Join(f.unitDir, "broker.service"))
			if len(f.forbidden) != 0 || f.current != original || string(profile) != string(currentProfile) || !profileInfo.ModTime().Equal(afterInfo.ModTime()) || string(unit) != string(currentUnit) {
				t.Fatalf("global/admin configuration mutated: %v", f.forbidden)
			}
			if !f.active["broker.service"] || f.active["controller.service"] || f.runtimeTarget != "" {
				t.Fatalf("original Kafka state not restored: %v %s", f.active, f.runtimeTarget)
			}
		})
	}
}
