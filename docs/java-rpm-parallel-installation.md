# Parallel RPM installation and recovery

Local follow-up to ad9eb3eb; not pushed or deployed.

## Installation policy

The existing upload/distribution workflow supplies the local RPM and catalog checksum. Preview binds package metadata, signing key, payload manifest and RPM database baseline to confirmation. Execution requires the `.java-rpm-parallel.1` agent capability and durable recovery identity. Existing TAR.GZ/TGZ execution is retained.

RPM execution requires a root-backed Linux agent, DNF4 (or DNF-compatible yum), imported signing keys and a root-owned `/etc/tantor/rpm-trusted-keys` allowlist. Staged package inspection pins the same root-owned inode across checksum/signature/payload checks.

Only an exclusive new version-specific physical JDK payload under `/usr/lib/jvm`, `/usr/java`, `/opt/jdks` or `/opt/java` is accepted. Existing targets, overlap with old Java, shared/global files (including global build-id links), unsafe links and special/set-id files are rejected. Arbitrary vendor RPM layouts are not supported; use a parallel-safe RPM or TAR.GZ instead.

DNF runs an offline transaction test before installation. All repositories/plugins, scriptlets and triggers are disabled. Install-only policy with unlimited retention preserves previous same-name packages. Exact RPM database and script-free file integrity checks validate the result. Old package-managed files are never manually replaced.

## Existing protections retained

The approved mode remains binding. Kafka-only mode leaves system defaults unchanged. System-level safety is rechecked after package installation. Existing alternatives/environment configuration, preview confirmation, service-state handling and health checks remain. Stopped services stay stopped and pending runtime verification.

The durable recovery receipt captures exact package identity and baseline. Failure recovery restores configuration/defaults and removes only the target RPM using dependency-checked native erase without scripts/triggers, then recovers originally active services. Cross-host recovery uses the same bound receipt. Database drift, dependency conflicts or unexpected target use require review instead of forced removal. Interrupted installation is not blindly replayed.

## Verification

- Full Java-upgrade Go regression suite passed, including preview, both modes, durable recovery, installation/start failures, revoked trust, database drift, unsafe manifests, inode pinning and inactive-service handling.
- Backend regression: 40 tests passed; zero failures/errors/skips.
- Internal and external Linux amd64 agents built successfully.
- Disposable Rocky Linux container, network disconnected: signed full Java 17/21 same-name RPMs installed in parallel and rolled back. Both normal and injected post-install-error recovery passed. Old JDK checksums and system selection stayed unchanged; installation/erase/file triggers did not execute.

The real RPM test validates package operations and JDK execution. Real Kafka/systemd restart, UI/API deployment, production nodes and live multi-node compensation were not exercised by that test. Service/recovery behavior is covered by isolated automated fixtures, not a production success claim.

## References

- [DNF install-only policy and transaction flags](https://dnf.readthedocs.io/en/latest/conf_ref.html)
- [RPM command reference](https://rpm.org/docs/latest/man/rpm.8)
- [RPM verification scripts](https://rpm-software-management.github.io/rpm/manual/tags.html)
