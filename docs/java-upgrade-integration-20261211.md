# Java upgrade integration — 11 December 2026

## Scope and decisions

Based on origin/version_2 at ccd3025702def4ae60dc4aa9977933a5cda8ccf7 and the supplied Java_Upgrade_Changes.zip. The ZIP is a source snapshot, not a Git branch with a verified common ancestor; changes were integrated selectively.

Retained the local confirmed preview and host fingerprint, artifact-bound separate JDK directory, original installation preservation, alternatives/environment restoration, shared rolling health workflow, durable cross-host recovery receipts, and pending runtime verification status. A stopped Kafka service is not automatically started and configuration-only completion does not mark the job successful.

Integrated the senior artifact catalog, upload, manifest, air-gap and distribution format metadata; RPM/TAR.GZ/TGZ payload validation; Java parcel staging in both agent paths; and required XZ/Zstd runtime dependencies. Existing legacy TAR.GZ tasks remain supported. Package filename/format changes invalidate a confirmed preview.

## Deliberately excluded conflicting implementations

- Direct scheduling controller that bypasses confirmed preview.
- A second UpgradeMode definition and second alternatives manager.
- Log-only JAVA_ROLLBACK state protocol that replaces durable bound recovery receipts.
- Senior pending-verification handling that fails a step or updates only payload rather than preserving the pending job state.
- Unrelated Add Node/deployment changes and test application.yml as production configuration.
- Senior RPM installer: same-name upgrade can replace existing installed Java; RPM scriptlets can change host defaults even in Kafka-only mode. It does not share the retained durable transaction recovery contract.

## Important functional limitation

**RPM upload/distribution/validation is available, but RPM Java execution and its preview are explicitly rejected before any executor call. TAR.GZ/TGZ is the supported upgrade execution path in this integration. This is not full completion of requirements 3/4.** Do not advertise offline RPM installation, RPM rollback, or Kafka-only RPM isolation as implemented or validated. Completing them requires a package transaction adapter with verified parallel-install policy, scriptlet/default-state isolation and durable RPM rollback data.

Production tenant verification and a live multi-node upgrade/failure/rollback test are not established by these unit/fixture tests. No production services or original worktrees were changed during this integration. No demo records, tokens, generated artifacts, or local runtime configuration are part of the commit.

## Verification

See the accompanying integration report and test logs for exact results. Builds/tests must pass before push; passing build and regression tests do not constitute a production deployment test.

Verified in this integration copy:

- Server compilation and 58 focused preview, restart, pending-verification, policy and parcel tests: passed, zero failures/skips.
- Additional server distribution-format and durable recovery tests: 15 passed, zero failures/skips.
- Artifact payload, service, stream and identity regression tests: 15 passed, zero failures/skips. Initial XZ/Zstd missing dependency failures were fixed by including the supplied runtime dependency changes.
- Shared Java agent package: 64 top-level Go tests passed, zero skips, including changed-package preview rejection, TGZ staging selection and RPM rejection before host access.
- Internal parcel staging: 1 top-level Go test passed, with RPM/TAR.GZ/TGZ distribution/removal cases.
- External agent Java/staging checks: 9 top-level Go tests passed, zero skips.
- Internal and external Linux amd64 agents compile. UI TypeScript and Vite production build passed. Git whitespace and conflict-marker checks passed.

These are automated unit/fixture/build checks. They do not establish real-tenant success or a live multi-host rollout.
