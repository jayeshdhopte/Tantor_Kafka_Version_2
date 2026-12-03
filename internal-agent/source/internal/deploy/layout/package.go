package layout

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"io.translab/tantor-agent/pkg/logrotation"
)

// PackageOwner is recorded outside the Kafka installation, in the root-owned
// operation state. An absent record identifies pre-upgrade additions.
type PackageOwner struct {
	Digest   string
	UID, GID int
}

type AddedSupport struct {
	LogConfig, LogContents string
	JmxJar, JmxConfig      string
}

// CheckPackageTarget protects existing installs and service/agent state before
// a new operation claims an installation for its runtime account.
func CheckPackageTarget(install, config string, protected ...string) error {
	for _, location := range []string{install, config} {
		if !Approved(location) {
			return fmt.Errorf("unapproved Kafka install or configuration directory")
		}
		if err := CheckDirectory(location); err != nil {
			return err
		}
		for _, root := range protected {
			if Overlap(location, root) {
				return fmt.Errorf("Kafka installation or configuration overlaps protected path %s", root)
			}
		}
	}
	entries, err := os.ReadDir(install)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	if len(entries) != 0 {
		return fmt.Errorf("new Kafka installation directory must be empty: %s", install)
	}
	return nil
}

// AddedSupportFiles keeps the service layout recorded by older additions.
func AddedSupportFiles(config, home, unit, role, logs string, expansion, full bool) AddedSupport {
	configDir := filepath.Dir(config)
	service := strings.TrimSuffix(unit, ".service")
	if full {
		jmxDir := filepath.Join(home, "jmx")
		body := logrotation.KafkaLog4j2(logs, service+".log")
		if role == "broker" {
			body = logrotation.KafkaBrokerLog4j2(logs, service+".log")
		}
		return AddedSupport{
			filepath.Join(configDir, "tantor-"+service+"-log4j2.xml"), body,
			filepath.Join(jmxDir, "jmx_prometheus_javaagent.jar"), filepath.Join(jmxDir, "jmx_config.yml"),
		}
	}
	prefix, logName := "", service+".log"
	if expansion {
		prefix, logName = role+"-", unit+".log"
	}
	return AddedSupport{filepath.Join(configDir, prefix+"log4j2.xml"), logrotation.KafkaLog4j2(logs, logName),
		filepath.Join(configDir, prefix+"jmx.jar"), filepath.Join(configDir, prefix+"jmx.yml")}
}
