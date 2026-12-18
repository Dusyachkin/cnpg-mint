# Roadmap

`cnpg-mint` is currently in **Alpha (`v0.2.x` / `v1alpha1`)**. This roadmap outlines the planned evolution of the operator. Scope and priorities may evolve based on real-world usage and community feedback — feel free to open a [Discussion](https://github.com/Dusyachkin/cnpg-mint/discussions) or [Issue](https://github.com/Dusyachkin/cnpg-mint/issues).

## `v0.1` — Automated DR Verification

- [x] Declarative `RecoveryPolicy` (cron, concurrency policy, history retention) and `RecoveryRun` state machine (`Pending -> Queued -> Restoring -> Verifying -> CleaningUp -> Succeeded/Failed`)
- [x] CNPG-I recovery via `plugin-barman-cloud` (`ObjectStore`) and generic CNPG-I external cluster plugins
- [x] `cnpg-mint-worker` with `pg_amcheck --install-missing` and fail-closed read-only SQL assertions
- [x] Measured RTO and technical RPO extracted from PostgreSQL recovery logs with fail-closed RPO/RTO threshold checks (`requireRPO`)
- [x] Serialized queue (`--max-concurrent`), phase/total timeouts, and orphan Reaper
- [x] Single-namespace quarantine defense-in-depth: namespace-scoped RBAC, PSS `restricted`, optional default-deny `NetworkPolicy` bundle
- [x] Cache-backed Prometheus policy + drill observability, Helm OCI chart, SLSA build provenance attestations

## `v0.2` — DR Core Maturity & Operational UX (Current)

- [x] On-demand forensics & PITR overrides in `RecoveryRun` (`recoveryTarget`, `keepClusterFor`, `skipVerify`) with SLA metric isolation
- [x] Base-backup RPO fallback (`backup_label.old`, `rpoSource`) for idle databases and dynamic cron schedule SLA metrics (`expected_interval`, `next_schedule`, `next_due`)
- [x] Kubernetes `Events` emitted for `RecoveryPolicy` and `RecoveryRun` lifecycle transitions, plus structured phase timings and per-assertion status breakdown
- [x] Optional `pg_dump --schema-only` catalog verification and `pg_amcheck` schema/table filters (`includeSchemas`, `includeTables`, `excludeTables`) for multi-TB databases
- [ ] Hybrid CSI `VolumeSnapshot` + WAL recovery source and `pgBackRest` CNPG-I examples
- [ ] Kind E2E DR drill test suite (CloudNativePG + object storage)
- [x] Configurable `verify.statementTimeout` for read-only SQL assertions
- [x] Sanitized `pg_amcheck` object/relation diagnostics and worker stdout logs
- [ ] OpenShift `restricted-v2` arbitrary UID compatibility
- [x] Built-in DB health presets (`indisvalid`, `data_checksums`, expected extensions)
- [ ] Rolling PITR recovery target options (rolling time offsets and older backup IDs)
- [x] Pre-built Grafana dashboard JSON alongside `PrometheusRule` alerts

## `v0.3` — Compliance, Audit Evidence & `v1beta1`

- [ ] Signed/immutable DR drill audit reports exported to S3
- [ ] Webhook and notification integrations alongside Prometheus/Alertmanager
- [ ] Stabilization and graduation of the `cnpg-mint.io` API to `v1beta1`

## `v0.4+` — Quarantine Anonymization & Safe Clones (Future Exploration)

- [ ] **Quarantine anonymization & PII gate (`DrillAndSnapshot`)**: SQL sanitization hooks + built-in `Sanitize` + fail-closed `PII-Gate` assertions before cutting a cold CSI `VolumeSnapshot`
- [ ] **Safe dev/staging clones (`ClusterClone`)**: `Ephemeral` (TTL-bound CSI clones) and `StageRefresh` (blue/green staging refresh) from golden anonymized `VolumeSnapshot`s without touching production databases
