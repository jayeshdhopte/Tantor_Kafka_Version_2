package javaupgrade

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRewriteExistingServiceJavaPreservesOtherSettings(t *testing.T) {
	input := "[Unit]\nDescription=Java\n[Service]\nEnvironment=\"JAVA_HOME=/old/jdk\" \"JRE_HOME=/old/jre\" \"OTHER_JAVA_HOME=/unrelated\"\nEnvironment=KAFKA_OPTS=-DJAVA_HOME=/unrelated\nUser=kafka\nExecStart=/opt/kafka/bin/kafka-server-start.sh /opt/kafka/config/broker.properties\n"
	out, e := rewriteServiceJava(input, "/srv/java/jdk-current")
	if e != nil {
		t.Fatal(e)
	}
	for _, want := range []string{`"JAVA_HOME=/srv/java/jdk-current"`, `"JRE_HOME=/srv/java/jdk-current"`, `"OTHER_JAVA_HOME=/unrelated"`, `KAFKA_OPTS=-DJAVA_HOME=/unrelated`, `User=kafka`, `ExecStart=/opt/kafka/bin/kafka-server-start.sh /opt/kafka/config/broker.properties`} {
		if !strings.Contains(out, want) {
			t.Fatalf("setting lost: %s\n%s", want, out)
		}
	}
	noHome := "[Service]\nUser=kafka\nExecStart=/opt/kafka/bin/kafka-server-start.sh\n"
	out, e = rewriteServiceJava(noHome, "/target/jdk")
	if e != nil || out != noHome {
		t.Fatalf("default-system unit unnecessarily modified: %q %v", out, e)
	}
}

func TestCustomServiceJavaFailsBeforeMutation(t *testing.T) {
	for _, line := range []string{"EnvironmentFile=/etc/custom-java.env", "ExecStart=/custom/jdk/bin/java -jar kafka.jar", "Environment=JAVA_HOME=/old \\"} {
		if _, e := rewriteServiceJava("[Service]\n"+line, "/target/jdk"); e == nil {
			t.Fatalf("unsafe layout accepted: %s", line)
		}
	}
}

func TestRewriteUnquotedServiceJava(t *testing.T) {
	input := "[Service]\nEnvironment=JAVA_HOME=/old/jdk JRE_HOME=/old/jre OTHER_JAVA_HOME=/keep\n  Environment=JAVA_HOME=/old/jdk\nEnvironment=KAFKA_OPTS=-DJAVA_HOME=/keep\n# Environment=JAVA_HOME=/comment\n[Install]\nEnvironment=JAVA_HOME=/keep\n"
	want := "[Service]\nEnvironment=JAVA_HOME=/target/jdk JRE_HOME=/target/jdk OTHER_JAVA_HOME=/keep\n  Environment=JAVA_HOME=/target/jdk\nEnvironment=KAFKA_OPTS=-DJAVA_HOME=/keep\n# Environment=JAVA_HOME=/comment\n[Install]\nEnvironment=JAVA_HOME=/keep\n"
	got, err := rewriteServiceJava(input, "/target/jdk")
	if err != nil || got != want {
		t.Fatalf("unquoted service environment mismatch: err=%v\ngot: %s\nwant: %s", err, got, want)
	}
}

func TestDiscoverJavaHomePreservesExistingSymlinkTarget(t *testing.T) {
	home := filepath.Join(t.TempDir(), "jdk-current")
	if e := os.MkdirAll(filepath.Join(home, "bin"), 0755); e != nil {
		t.Fatal(e)
	}
	for _, name := range []string{"release", "bin/java"} {
		if e := os.WriteFile(filepath.Join(home, name), []byte("fixture"), 0644); e != nil {
			t.Fatal(e)
		}
	}
	if filepath.Separator != '/' {
		t.Skip("Linux installation path")
	}
	alias := filepath.Join(filepath.Dir(home), "java")
	if e := os.Symlink(home, alias); e != nil {
		t.Fatal(e)
	}
	got, e := discoverJavaHome("/some-other-default/bin/java", javaProfile{home: alias})
	if e != nil || got != home {
		t.Fatalf("existing layout not preserved: %s %v", got, e)
	}
	if _, e := discoverJavaHome("/usr/bin/java", javaProfile{}); e == nil {
		t.Fatal("non-JDK system tree accepted")
	}
}

func TestOriginalInstallationFindsPinnedDropIn(t *testing.T) {
	if filepath.Separator != '/' {
		t.Skip("Linux paths")
	}
	root := t.TempDir()
	oldRoots := serviceUnitRoots
	serviceUnitRoots = []string{root + "/"}
	defer func() { serviceUnitRoots = oldRoots }()
	home := filepath.Join(root, "jdk17")
	if err := os.MkdirAll(home, 0755); err != nil {
		t.Fatal(err)
	}
	unit := filepath.Join(root, "kafka.service")
	pin := filepath.Join(root, "10-local-lab-pinned-java.conf")
	legacy := filepath.Join(root, "zzzz-tantor-java-upgrade.conf")
	for path, content := range map[string]string{
		unit:   "[Service]\nUnsetEnvironment=JAVA_HOME JRE_HOME\n",
		pin:    "[Service]\nEnvironment=\"JAVA_HOME=" + home + "\"\n",
		legacy: "[Service]\nEnvironmentFile=/legacy/generated.env\n",
	} {
		if err := os.WriteFile(path, []byte(content), 0644); err != nil {
			t.Fatal(err)
		}
	}
	run := func(ctx context.Context, command string, args ...string) (string, error) {
		if command == "sh" || command == "base64" {
			return localJavaFileCommand(ctx, command, args...)
		}
		if args[1] == "--property=FragmentPath" {
			return unit, nil
		}
		return pin + " " + legacy, nil
	}
	got, err := originalInstallationProfile(context.Background(), run, []ServiceTarget{{Name: "kafka.service"}}, javaProfile{}, "/usr/lib/jvm/.tantor-java-old/jdk/bin/java")
	if err != nil || got.home != home {
		t.Fatalf("pinned drop-in missed: home=%q err=%v", got.home, err)
	}
	other := filepath.Join(root, "other-jdk")
	if err := os.MkdirAll(other, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(unit, []byte("[Service]\nEnvironment=JAVA_HOME="+other+"\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := originalInstallationProfile(context.Background(), run, []ServiceTarget{{Name: "kafka.service"}}, javaProfile{}, "/usr/lib/jvm/.tantor-java-old/jdk/bin/java"); err == nil {
		t.Fatal("ambiguous original homes accepted")
	}
}
