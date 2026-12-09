package javaupgrade

import (
	"context"
	"errors"
	"io.translab/tantor-agent/pkg/api"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestVersionAndArtifactGuards(t *testing.T) {
	for _, pair := range []struct {
		old, target string
		allow       bool
	}{{"17.0.21", "21.0.13", true}, {"21.0.13", "25.0.5", true}, {"17.0.21", "25.0.5", false}, {"21.0.13", "17.0.21", false}, {"21.0.13", "21.0.13", false},
		{"17.0.21", "17.0.21.1", true}, {"17.0.21.1", "17.0.21", false}, {"17.0.21.1", "17.0.21.2", true},
		{"17.0.21.1", "21.0.13", true}, {"17.0.21.1", "25.0.5", false}, {"17.0.21", "17.0.21.0", false},
		{"17.0.21.1", "17.0.21.1", false}, {"17.0.21.2", "17.0.21.1", false}} {
		if Allowed(pair.old, pair.target) != pair.allow {
			t.Fatalf("bad policy %v", pair)
		}
	}
	for _, base := range []string{"/etc/cron.d", "/srv/tantor/../../etc", "relative/path"} {
		if _, err := ArchivePath(base, "00000000-0000-4000-8000-000000000001"); err == nil {
			t.Fatalf("unsafe path accepted: %s", base)
		}
	}
	if _, err := ArchivePath("/srv/tantor/parcels", "../../java"); err == nil {
		t.Fatal("unsafe artifact identifier accepted")
	}
	if err := RunDiscoveredService(context.Background(), nil, &api.Task{Parameters: map[string]string{"service_name": "different"}}, &strings.Builder{}, "custom.service"); err == nil {
		t.Fatal("unbound service accepted")
	}
}

func TestInstalledRuntime(t *testing.T) {
	for _, test := range []struct{ name, vendor, want string }{
		{"OpenJDK Runtime Environment", "Eclipse Adoptium", "17.0.21 · OpenJDK (Eclipse Adoptium)"},
		{"OpenJDK Runtime Environment", "Oracle Corporation", "17.0.21 · OpenJDK (Oracle Corporation)"},
		{"Java(TM) SE Runtime Environment", "Oracle Corporation", "17.0.21 · Oracle JDK"},
	} {
		run := func(_ context.Context, command string, args ...string) (string, string, error) {
			wantCommand := "java"
			if runtime.GOOS == "linux" {
				wantCommand = "/usr/bin/java"
			}
			if command != wantCommand || !reflect.DeepEqual(args, []string{"-XshowSettings:properties", "-version"}) {
				t.Fatalf("unexpected Java inventory command: %s %v", command, args)
			}
			return "", "    java.runtime.name = " + test.name + "\n    java.vendor = " + test.vendor + "\n    java.version = 17.0.21\n", nil
		}
		if got := InstalledRuntime(context.Background(), run); got != test.want {
			t.Errorf("InstalledRuntime() = %q, want %q", got, test.want)
		}
	}
}

func TestInstalledRuntimeIgnoresAgentPathJava(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux system Java selection")
	}
	calls := 0
	run := func(ctx context.Context, command string, args ...string) (string, string, error) {
		calls++
		if command == "java" {
			return "java.version = 17.0.21", "", nil
		}
		if command != "/usr/bin/java" {
			t.Fatalf("unexpected command: %s", command)
		}
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) > 5*time.Second {
			t.Fatal("inventory must have bounded execution")
		}
		return "java.version = 21.0.13\njava.runtime.name = OpenJDK Runtime Environment\njava.vendor = Eclipse Adoptium\n", "", nil
	}
	if got := InstalledRuntime(context.Background(), run); got != "21.0.13 · OpenJDK (Eclipse Adoptium)" || calls != 1 {
		t.Fatalf("wrong system inventory: %q calls=%d", got, calls)
	}
}

func TestInstalledRuntimeDoesNotFallbackOnSystemJavaFailure(t *testing.T) {
	for _, failure := range []error{errors.New("system Java missing"), errors.New("permission denied"), context.DeadlineExceeded} {
		calls := 0
		run := func(context.Context, string, ...string) (string, string, error) { calls++; return "", "", failure }
		if got := InstalledRuntime(context.Background(), run); got != "Unknown/Not Installed" || calls != 1 {
			t.Fatalf("must not invent inventory using PATH fallback: %q calls=%d", got, calls)
		}
	}
}

func TestInstalledRuntimeMissingVersionIsUnknown(t *testing.T) {
	run := func(context.Context, string, ...string) (string, string, error) {
		return "java.vendor = Eclipse Adoptium", "", nil
	}
	if got := InstalledRuntime(context.Background(), run); got != "Unknown" {
		t.Fatalf("unexpected missing-version inventory: %q", got)
	}
}

func TestExactJavaVersionValidation(t *testing.T) {
	for _, version := range []string{"17.0.21", "17.0.21.1", "21.0.13"} {
		if !ValidVersion(version) {
			t.Fatalf("valid release rejected: %s", version)
		}
	}
	for _, version := range []string{"", "17", "17.0", "17.0.21.1.2", "17.0.21-ea", "17.0.21;id", "17.0.21\n"} {
		if ValidVersion(version) {
			t.Fatalf("invalid release accepted: %q", version)
		}
	}
}

func TestServiceVerificationWaitsForKafkaHealth(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	run := func(_ context.Context, command string, _ ...string) (string, error) {
		if command == "systemctl" {
			return "42", nil
		}
		return "/old-jdk/bin/java", nil
	}
	probes := 0
	probe := func(context.Context) error {
		probes++
		if probes == 1 {
			return errors.New("Kafka is still starting")
		}
		return nil
	}
	if err := waitForJavaService(ctx, run, "kafka.service", "/old-jdk/bin/java", probe); err != nil {
		t.Fatalf("restored service should be allowed to become healthy: %v", err)
	}
	if probes != 2 {
		t.Fatalf("expected health to be retried, got %d calls", probes)
	}
}

func TestServiceVerificationRejectsWrongJvm(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	run := func(_ context.Context, command string, _ ...string) (string, error) {
		if command == "systemctl" {
			return "42", nil
		}
		return "/different-jdk/bin/java", nil
	}
	probe := func(context.Context) error {
		t.Fatal("Kafka health must not bypass the JVM identity check")
		return nil
	}
	if err := waitForJavaService(ctx, run, "kafka.service", "/old-jdk/bin/java", probe); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("wrong JVM must not verify successfully: %v", err)
	}
}

func TestVerificationTimeoutRetainsUnderlyingCause(t *testing.T) {
	for _, healthFailure := range []bool{false, true} {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		run := func(_ context.Context, cmd string, _ ...string) (string, error) {
			if cmd == "systemctl" {
				return "42", nil
			}
			if healthFailure {
				return "/target/bin/java", nil
			}
			return "/pinned/jdk/bin/java", nil
		}
		err := waitForJavaService(ctx, run, "custom-controller.service", "/target/bin/java", func(context.Context) error { return errors.New("quorum connection refused") })
		cancel()
		expected := "/pinned/jdk/bin/java"
		if healthFailure {
			expected = "quorum connection refused"
		}
		if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), expected) {
			t.Fatalf("lost verification cause: %v", err)
		}
	}
}
