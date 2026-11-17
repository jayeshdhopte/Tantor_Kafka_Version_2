# External Add Node - Phase 7 release validation and runbook

17 November 2026. This is the **external-agent** release candidate. Automated checks and checksum-bound build preparation do not mark live acceptance complete. A fresh read-only query of 194 found **zero external clusters**. The user will provision Kafka; no platform, agent or Kafka service is deployed or restarted by this work.

## Supported first release

| Layout | Supported scope | Candidate opt-in |
| --- | --- | --- |
| Broker | Existing supported external KRaft cluster; unchanged cluster ID and exact approved Kafka version | enable-add-node-execution |
| Controller | Finalized dynamic KRaft quorum; observer/catch-up/voter sequence | enable-controller-addition |
| Broker + Controller | One fresh host, two separate JVMs; controller verified before broker starts; atomic publication | enable-separate-addition |

Broker-only uses the existing supported static/dynamic discovery adapter; adding a controller or separate processes to a static quorum is **not enabled** by this external release. ZooKeeper, secure-profile inheritance (SSL/SASL), occupied candidates, implicit migration and combined-role JVM additions are rejected. The supported native Kafka versions remain 4.1.0, 4.1.1, 4.1.2 and 4.3.0; the exact connected version/checksum is inherited. Runtime validation on each advertised version is a separate live acceptance requirement, not implied by the allowlist.

External an.5 supports all three layouts. Tested broker compatibility remains an.3/an.4/an.5; controller compatibility an.4/an.5; separate-process work requires an.5 on the candidate and selected participants. Older, future-unrecognized, stale, unscoped, non-root or opted-out agents cannot authorize mutation. The three mutation opt-ins are independent. No internal-agent rollout is required by this external release.

## Phase 7 hardening

V113 adds transactional lifecycle audit events for both external ledgers:

- EXTERNAL_ADD_NODE_ACCEPTED
- EXTERNAL_ADD_NODE_RECOVERY_REQUIRED
- EXTERNAL_ADD_NODE_RESUME_REQUESTED
- EXTERNAL_ADD_NODE_VERIFIED
- EXTERNAL_ADD_NODE_CANCELLED_SAFE

New operations capture an immutable original requester at acceptance; existing operations retain the honest system default and receive no fabricated historical events. Resume/cancel capture their authenticated actor. Background failure/completion retains the original requester. Stable operation/generation/action event identities avoid duplicate rows on repeated delivery. Audit success commits in the same transaction as inventory, final step and job success; rollback leaves neither a successful publication nor its successful audit. Audit storage failure prevents the parent transaction from committing. No separate best-effort delivery can lose a committed acceptance/publication event.

Details contain only the external flag, layout, operation/job/agent IDs, proposed node IDs, state, generation and requester. Authorization headers, tokens, passwords, raw parameters, properties and deployment profiles are excluded. The existing **Audit** screen renders these events; search for the parent operation ID to correlate lifecycle records. The parent ID is also the audit resource ID, so backend audit search can find older operations beyond the UI's current page. Audit history is not cryptographically signed.

Controller/separate publication also requires an independent native inspection for every role and health sample, with corresponding timestamps. Reusing one inspection three times cannot prove stability. Broker directory identities must remain unchanged across all three samples.

Real private PostgreSQL tests exercise simultaneous broker/controller/separate requests for the same cluster/candidate, cross-cluster candidate contention, rejection rollback, frozen requester/IDs, lease/token/generation boundaries and atomic publication/audit rollback. Compatibility tests cover exact versions, independent/revoked opt-ins, stale evidence, unsupported modes/security. Typed monitoring tests require the exact unfenced broker, endpoint/rack, both new assignments and complete live health checks; startup alone cannot publish inventory.

## Build and verify a candidate

`tools/build-external-add-node-release.py` builds from one **committed Git snapshot**, never from uncommitted working files. It creates a new output directory and refuses to overwrite a release. It does not connect to any host. `--platform` also builds the matching Spring backend and locked React UI from that snapshot. Backend tests must already have passed; packaging skips rerunning them. Agents are Linux ELF builds for amd64/arm64 with the exact source commit embedded in `--version`.

Example on a Linux build workstation (use corresponding absolute tool paths on Windows):

```bash
python3 tools/build-external-add-node-release.py \
  --source-commit FULL_GIT_COMMIT --output /path/to/new-release \
  --go /usr/local/go/bin/go --platform \
  --java-home /path/to/jdk-21 --maven-home /path/to/apache-maven \
  --node /path/to/node --npm-cli /path/to/npm/bin/npm-cli.js
python3 tools/verify-external-add-node-release.py /path/to/new-release/Tantor_external_Add_Node_COMMIT.zip
```

The ZIP contains two external-agent binaries, a credential-free environment example, a service example, this runbook, BUILD.json, SHA256SUMS and (with --platform) backend/UI artifacts, including the DNS-resolver classifier JAR used by the existing deployment. Preserve its reviewed JVM/startup configuration. BUILD.json binds source commit, capability version, migration floor V113, file hashes and explicit HELD_NOT_INSTALLED/liveAcceptance=false/default-off execution metadata. The ZIP's adjacent .sha256 hashes the ZIP itself. Verify the archive and then its extracted SHA256SUMS before use. Hashes detect corruption; they do not replace a trusted source/release channel.

No actual tokens, host enrollment files, .env files or existing deployment configuration are copied into the agent kit. The UI's bundled runtime configuration is renamed to an example: **supply the target deployment's runtime-config.js before using the UI**, preserving its public origin, API and Keycloak settings. Preserve backend datasource/auth/artifact settings too. Review configuration separately from binaries.

## Run an external agent on a desired Linux node

These are operator instructions, not actions performed by this release build. Preserve an existing node's stable host ID, token, service configuration and private recovery journals. Run one external-agent instance per enrolled host ID. Updating an external agent does not require stopping Kafka. A fresh Add Node candidate must have no foreign Kafka JVM/unit/storage ownership.

1. Match `uname -m`: x86_64 uses amd64; aarch64 uses arm64. Verify checksums and select that binary.
2. Place it under `/opt/tantor-discovery-agent/tantor-discovery-agent`, set executable permissions, and run `--version`. Confirm both an.5 and BUILD.json's full source commit.
3. Copy agent.env.example to an operator-owned `/etc/tantor-discovery-agent/agent.env`; replace server URL, enrolled host ID and scan roots. Preserve the enrolled identity on upgrades; new hosts may use the agent's documented generated identity instead of a placeholder. Use the existing authenticated enrollment/token process.
4. Store the bearer token in the referenced token file with root-only permissions. The example contains no token. Keep root execution, tasks and Add Node inspection enabled for Add Node observations. Existing participants need inspection; candidates additionally need only the selected layout's explicit mutation opt-in when its live acceptance run is authorized. Keep unrelated config-write/restart/service-deployment permissions as currently approved.
5. Adapt the supplied service example to the actual binary/config locations. For an existing installation, update its existing external-agent service rather than creating a duplicate. Preserve receipt/journal directories such as `/var/lib/tantor-discovery-agent/add-node` and existing broker journals. Start/restart only the reviewed external-agent service during the approved test rollout.
6. Check service status, agent logs, a fresh Hosts heartbeat, exact version/commit and capability observations. Do not use `--once` with mutation-enabled task polling as a substitute for a running daemon.

Review commands after configuring the chosen external-agent service:

```bash
/opt/tantor-discovery-agent/tantor-discovery-agent --version
systemctl status YOUR_EXTERNAL_AGENT_SERVICE --no-pager
journalctl -u YOUR_EXTERNAL_AGENT_SERVICE -n 100 --no-pager
```

Do not run the agent binary without configuration merely to inspect its version; use --version. This release does not create a Kafka cluster or install the agent automatically.

## Matching platform rollout (not performed)

Back up deployment binaries/configuration and the application database. Coordinate backend/UI and an.5 external agents; apply normal Flyway migrations through V113 before admitting operations from the new release. Keep deployment-specific datasource/security/runtime settings. Preserve existing operations, resources, native journals and all formatted storage. Check health, auth/permissions, artifact catalog, agent heartbeats and enrolled scope before testing.

All gates remain false by default:

```properties
tantor.external-add-node.execution-enabled=false
tantor.external-add-node.phase2-accepted=false
tantor.external-add-node.phase4-accepted=false
tantor.external-add-node.controller-execution-enabled=false
tantor.external-add-node.phase5-accepted=false
tantor.external-add-node.separate-execution-enabled=false
```

The existing phase gates are promoted only as their required live evidence is recorded. Preparing this candidate does not change any gate on 194. After an operation exists, do not downgrade to code that cannot read its ledger, tasks, audit migration or native receipts. Recover using a compatible build and the original operation's Resume endpoint; never delete reservations, reformat uncertain storage or remove a possible voter automatically.

## Live testing from the wizard

Provision and connect the designated external Kafka cluster, then enroll a separate fresh candidate. Populate the approved matching Kafka parcel, runtime user/Java and persistent writable storage mounts. Use actual approved service/config references for existing participants. A candidate formerly used for Kafka is not clean merely because the service is stopped.

For each layout, open External Cluster > Nodes > Add Node. Select the real host, review the profile and run readiness. Confirm actual cluster ID, exact version/checksum, sequential IDs, standard service/config paths, rack, resources, ports and storage. Run selected-layout checks; a PASS plus the required test gates/agent opt-ins is necessary for submission. Submit once, retain the parent operation/job IDs, and track checkpoints in Jobs. Confirm no inventory publication until verified success.

Use `external-add-node-phase7-acceptance.json` as the live evidence template. Record real platform cluster IDs, operation/job IDs, source/binary hashes, voter/directory identities, stable health samples, actor/audit events and invocation counts. Capture evidence of broker continuity during dynamic controller work.

Required live cases include normal broker/controller/separate additions; connection/backend/agent interruption before and after prepare/format/start/admission/publication; lost submission/admission responses; broker failure after controller admission; partial/foreign storage; stale evidence; unsupported agents/modes/security; concurrent requests; denied permissions; and monitoring/audit visibility. Recovery must preserve directory identities, ownership and admitted controller membership without duplicate formatter/admission calls. Complete existing rolling restart/config/multi-instance/Connect/Schema regression smoke checks in the approved environment.

**No live case is accepted yet.** In particular, the earlier internal Add Node phase-7 evidence concerns a different workflow and cannot certify these external queue/API/release paths. ARM64 is cross-built, not runtime-validated by an amd64 test host. Automated browser demonstrations use labelled API fixtures.

## Automated validation record

Selected backend regression: **572 tests; 512 passed, 60 explicit opt-in integration skips, zero failures/errors**. External readiness/broker/controller/publication/audit/concurrency checks used a dedicated loopback PostgreSQL database and owned temporary schemas. No application database was migrated or written. Packaging archive/path/corruption/default-off checks pass in the Python suite. Full external wizard and internal separate-process browser regressions are rerun; the Phase 7 Audit UI fixture demonstration is separate from live acceptance. Matching platform/agent release checks are recorded in BUILD.json and the local validation report. Earlier native Linux suites passed on the unchanged an.5 adapter; new binaries are rebuilt from the pinned candidate commit.
