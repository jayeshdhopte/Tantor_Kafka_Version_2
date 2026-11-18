# Personal version_2 integration - 18 November 2026

Merged `jayeshdhopte/Tantor_Kafka_Version_2:version_2` at `d7aeb7283f6a4b961cc5f46ec0b21559443e80b4` into `Translabtechnologies/Tantor_kafka:version2_db_mapping`, based on organization tip `d7da00805eeda8aa2f5b5ec1eeff7b161aba6c99`.

This is a history-preserving merge. The four coworker commits retain their original IDs, author metadata and parent history:

- `35a10c80` - Integrate offline Java upgrades into Tantor
- `a293fd74` - Integrate offline Java upgrade into internal agent
- `ad54027c` - Package internal agent Java upgrade release for Linux
- `d7aeb728` - Refine cluster actions and live logs UI

The organization's external Add Node Phase 7 audit/recovery/release work is retained. Both branches introduced a different V113 migration. The organization's existing `V113__external_add_node_lifecycle_audit.sql` remains unchanged; the incoming Java-artifact migration is integrated as `V114__allow_java_artifacts.sql`. Migration versions are unique. This rename is an integration change in the merge commit, not a rewrite of the coworker's commits.

## Validation

- Selected backend tests: 557 total, 490 passed, 67 explicit opt-in skips, zero failures/errors. New Java upgrade/parcel tests and existing Add Node, restart/config, Schema/Connect and multi-instance tests were included. External PostgreSQL readiness, reservation, publication and audit checks were enabled in the dedicated loopback test database.
- Artifact-repository tests: 30 total, 26 passed, four explicit opt-in skips, zero failures/errors.
- React/TypeScript production build passed. External Add Node browser fixtures for broker/controller/separate/recovery/audit and the internal separate-process browser regression passed.
- Linux internal-agent deploy/Java version policy, parcel compilation, expansion/broker/readiness/layout/client/facade tests, external-agent tests and Go vet passed in an isolated directory on 191. Supplied-JDK archive/live Java upgrade tests require their explicit test inputs; no real JVM/Kafka upgrade was performed.
- V114 was executed against an isolated temporary PostgreSQL schema inside a rolled-back transaction: existing KAFKA rows remained valid, JAVA was admitted and unknown service types remained rejected. No application database was migrated.
- Incoming amd64/arm64 agent binaries and source archive match their supplied SHA-256 manifest. The 176 archived source files match the merged Git source after CRLF/LF normalization. No incoming release metadata or binaries were rewritten.

## Deployment status

Not deployed to 194. No running Kafka/agent/platform service was replaced or restarted. The merged organization branch is the source for a subsequent coordinated build/rollout. Offline Java upgrades require the matching artifact repository, backend/UI and Java-upgrade-capable internal agents described in `internal-agent/INSTALL.md`. Existing external Add Node live acceptance remains pending; this merge does not enable its execution gates or certify a live Java upgrade.
