//go:build linux

package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"io.translab/tantor-agent/internal/config"
	"io.translab/tantor-agent/internal/deploy/layout"
	"io.translab/tantor-agent/pkg/api"
)

type addedCleanupExecutor struct {
	commands   []string
	failReload bool
}

func (e *addedCleanupExecutor) Run(ctx context.Context, name string, args ...string) (string, string, error) {
	return e.RunSudo(ctx, name, args...)
}
func (e *addedCleanupExecutor) RunSudo(_ context.Context, name string, args ...string) (string, string, error) {
	command := name + " " + strings.Join(args, " ")
	e.commands = append(e.commands, command)
	if e.failReload && strings.Contains(command, "daemon-reload") {
		return "", "", fmt.Errorf("simulated lost daemon reload")
	}
	if strings.Contains(command, "--property=MainPID") {
		return "0\n", "", nil
	}
	return "", "", nil
}
func TestAddedCleanupOwnsBothRolesAndRecoversAfterPartialCompletion(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("root receipt ownership required")
	}
	t.Setenv("TMPDIR", "/var/tmp")
	for _, variant := range []string{"add-broker", "add-expansion", "standard-broker", "standard-expansion", "full-broker", "full-expansion"} {
		full := strings.HasPrefix(variant, "full-")
		standard := full || strings.HasPrefix(variant, "standard-")
		family := "add-" + strings.SplitN(variant, "-", 2)[1]
		t.Run(variant, func(t *testing.T) {
			root := t.TempDir()
			configs := filepath.Join(root, "config")
			units := filepath.Join(root, "units")
			state := filepath.Join(root, "state")
			parcel := filepath.Join(root, "parcel")
			cluster := "12345678-1234-1234-1234-123456789abd"
			op := "12345678-1234-1234-1234-123456789abc"
			kafkaID := "abcdefghijklmnopqrstuv"
			write := func(path, content string) {
				t.Helper()
				if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte(content), 0600); err != nil {
					t.Fatal(err)
				}
			}
			write(filepath.Join(parcel, "shared.jar"), "must remain")
			write(filepath.Join(parcel, "bin", "kafka-server-start.sh"), "approved script")
			write(filepath.Join(parcel, "libs", "kafka.jar"), "approved Kafka jar")
			install := ""
			home := parcel
			if standard {
				install = filepath.Join(root, "active")
				home = install
				write(filepath.Join(install, "bin", "kafka-server-start.sh"), "approved script")
				write(filepath.Join(install, "libs", "kafka.jar"), "approved Kafka jar")
			}
			digest := strings.Repeat("a", 64)
			if full {
				for _, path := range []string{"shared.jar", "LICENSE", "config/producer.properties", "connect-plugins/sample/README"} {
					write(filepath.Join(parcel, path), "approved package content")
					write(filepath.Join(install, path), "approved package content")
				}
			}
			retained := ""
			if variant == "full-expansion" {
				retained = filepath.Join(install, "config", "config-backup", "controller.properties", "backup")
				write(retained, "retained configuration backup")
			}
			roles := []string{"broker"}
			if family == "add-expansion" {
				roles = append(roles, "controller")
			}
			plan := addedCleanupPlan{SchemaVersion: "add-node-cleanup/v2", ClusterID: cluster, HostID: "host-a"}
			var generated []string
			for index, role := range roles {
				nodeID := 3 + index
				unit := "tantor-kafka-" + role + "-" + strconv.Itoa(nodeID) + ".service"
				if standard {
					unit = role + ".service"
				}
				data := filepath.Join(root, role, "data")
				logs := filepath.Join(root, role, "logs")
				cfg := filepath.Join(configs, family, op, role+".properties")
				if standard {
					cfg = filepath.Join(install, "config", role+".properties")
				}
				directory := strings.Repeat("a", 21) + strconv.Itoa(index+1)
				write(filepath.Join(data, "meta.properties"), "cluster.id="+kafkaID+"\nnode.id="+strconv.Itoa(nodeID)+"\ndirectory.id="+directory+"\n")
				write(filepath.Join(data, "000000.log"), "owned data")
				write(filepath.Join(logs, "app.log"), "owned log")
				write(cfg, "node.id="+strconv.Itoa(nodeID)+"\nprocess.roles="+role+"\nlog.dirs="+data+"\n")
				header := "# Tantor Add Broker operation " + op
				receiptPath := filepath.Join(state, "broker-addition", op, "receipt.json")
				schema := "add-broker/v1"
				if family == "add-expansion" {
					header = "# Tantor quorum expansion " + op
					receiptPath = filepath.Join(state, "quorum-expansion", op, role+".json")
					schema = "add-quorum-candidate/v1"
				}
				write(filepath.Join(units, unit), header+"\n[Service]\nEnvironment=LOG_DIR="+logs+"\nExecStart="+home+"/bin/kafka-server-start.sh "+cfg+"\n")
				support := layout.AddedSupportFiles(cfg, home, unit, role, logs, family == "add-expansion", full)
				for path, body := range map[string]string{
					support.LogConfig: support.LogContents,
					support.JmxJar:    "approved exporter",
					support.JmxConfig: JmxConfigTemplate,
				} {
					write(path, body)
					generated = append(generated, path)
				}
				receipt := map[string]interface{}{"schemaVersion": schema, "operationId": op, "hostId": "host-a", "planDigest": strings.Repeat("a", 64), "phase": "STARTED", "kafkaClusterId": kafkaID, "nodeId": nodeID, "role": role, "serviceName": strings.TrimSuffix(unit, ".service"), "unit": unit, "configPath": cfg}
				if family == "add-expansion" {
					receipt["directoryIds"] = map[string]string{data: directory}
				}
				body, _ := json.Marshal(receipt)
				write(receiptPath, string(body))
				if full {
					if index == 0 {
						if _, err := layout.ClaimPackage(filepath.Dir(receiptPath), digest, "nobody"); err != nil {
							t.Fatal(err)
						}
					}
					owner, err := layout.ReadPackageOwner(filepath.Dir(receiptPath), digest)
					if err != nil {
						t.Fatal(err)
					}
					for _, file := range []string{cfg, support.LogConfig, support.JmxJar, support.JmxConfig} {
						if err := owner.File(file); err != nil {
							t.Fatal(err)
						}
					}
				}
				plan.Processes = append(plan.Processes, addedCleanupProcess{OperationID: op, PlanDigest: strings.Repeat("a", 64), HostID: "host-a", Role: role, NodeID: nodeID, Unit: unit, ConfigPath: cfg, KafkaClusterID: kafkaID, DataPaths: []string{data}, LogPath: logs, RuntimeHome: parcel, InstallPath: install, JmxChecksum: cleanupHash([]byte("approved exporter"))})
			}
			cfg := &config.Config{}
			cfg.Agent.HostID = "host-a"
			cfg.Paths.DataDir = state
			executor := &addedCleanupExecutor{failReload: true}
			deployer := &Deployer{cfg: cfg, exec: executor}
			raw, _ := json.Marshal(plan)
			task := &api.Task{ClusterID: cluster, Parameters: map[string]string{"add_node_cleanup": string(raw)}}
			// A foreign metadata identity must reject the whole request before either unit stops.
			meta := filepath.Join(plan.Processes[0].DataPaths[0], "meta.properties")
			original, _ := os.ReadFile(meta)
			write(meta, strings.ReplaceAll(string(original), kafkaID, strings.Repeat("z", 22)))
			if _, err := deployer.cleanAddedNodesAt(context.Background(), task, configs, units); err == nil {
				t.Fatal("foreign storage accepted")
			}
			if len(executor.commands) != 0 {
				t.Fatal("preflight failure stopped a unit")
			}
			write(meta, string(original))
			if full {
				write(filepath.Join(install, "LICENSE"), "modified")
				if _, err := deployer.cleanAddedNodesAt(context.Background(), task, configs, units); err == nil || !strings.Contains(err.Error(), "package file changed") || len(executor.commands) != 0 {
					t.Fatalf("changed full package did not block cleanup: %v", err)
				}
				write(filepath.Join(install, "LICENSE"), "approved package content")
			} else if standard {
				foreign := filepath.Join(install, "libs", "foreign.jar")
				write(foreign, "unowned")
				if _, err := deployer.cleanAddedNodesAt(context.Background(), task, configs, units); err == nil || !strings.Contains(err.Error(), "unexpected installed runtime entry") || len(executor.commands) != 0 {
					t.Fatalf("runtime ownership failure did not block cleanup: %v", err)
				}
				if err := os.Remove(foreign); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := deployer.cleanAddedNodesAt(context.Background(), task, configs, units); err == nil {
				t.Fatal("injected late failure was not propagated")
			}
			for _, process := range plan.Processes {
				if _, err := os.Stat(process.DataPaths[0]); !os.IsNotExist(err) {
					t.Fatal("owned storage was not removed")
				}
				if _, err := os.Stat(filepath.Join(units, process.Unit)); !os.IsNotExist(err) {
					t.Fatal("owned unit was not removed")
				}
			}
			for _, path := range generated {
				if _, err := os.Lstat(path); !os.IsNotExist(err) {
					t.Fatalf("generated file remains: %s", path)
				}
			}
			if retained != "" {
				if body, err := os.ReadFile(retained); err != nil || string(body) != "retained configuration backup" {
					t.Fatalf("configuration backup was removed: %v", err)
				}
				if _, err := os.Lstat(filepath.Join(install, "LICENSE")); !os.IsNotExist(err) {
					t.Fatal("packaged license was left behind")
				}
			} else if standard {
				if _, err := os.Lstat(install); !os.IsNotExist(err) {
					t.Fatalf("owned installation remains: %s", install)
				}
			}
			executor.failReload = false
			if _, err := deployer.cleanAddedNodesAt(context.Background(), task, configs, units); err != nil {
				t.Fatal("partial completion did not resume", err)
			}
			before := len(executor.commands)
			if _, err := deployer.cleanAddedNodesAt(context.Background(), task, configs, units); err != nil {
				t.Fatal(err)
			}
			if len(executor.commands) != before {
				t.Fatal("completed cleanup repeated service actions")
			}
			if _, err := os.Stat(filepath.Join(parcel, "bin", "kafka-server-start.sh")); err != nil {
				t.Fatal("shared runtime was deleted")
			}
			plan.HostID = "another-host"
			raw, _ = json.Marshal(plan)
			task.Parameters["add_node_cleanup"] = string(raw)
			if _, err := deployer.cleanAddedNodesAt(context.Background(), task, configs, units); err == nil {
				t.Fatal("foreign host accepted")
			}
		})
	}
}
