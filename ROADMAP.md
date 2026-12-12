# Roadmap

`cnpg-mint` is currently in **Alpha (`v0.1.x` / `v1alpha1`)**. This roadmap outlines the planned evolution of the operator. Scope and priorities may evolve based on real-world usage and community feedback — feel free to open a [Discussion](https://github.com/Dusyachkin/cnpg-mint/discussions) or [Issue](https://github.com/Dusyachkin/cnpg-mint/issues).

## `v0.1` — Automated DR Verification (Current)

- [x] Declarative `RecoveryPolicy` (cron, concurrency policy, history retention) and `RecoveryRun` state machine
- [x] CNPG-I recovery via `plugin-barman-cloud` (`ObjectStore`) and generic CNPG-I external cluster plugins
- [x] `cnpg-mint-worker` with `pg_amcheck --install-missing` and fail-closed read-only SQL assertions
- [x] Measured RTO and technical RPO extracted from PostgreSQL recovery logs with threshold checks
- [x] Serialized queue (`--max-concurrent`), phase/total timeouts, and orphan Reaper
- [x] Quarantine defense-in-depth: namespace-scoped RBAC, PSS `restricted`, optional default-deny `NetworkPolicy` bundle
- [x] Cache-backed Prometheus collector, Helm OCI chart, SLSA build provenance attestations

## `v0.2` — Operational Polish & Ecosystem Integration

- [ ] End-to-end DR drill test suite in Kind (CloudNativePG + object storage)
- [ ] Pre-built Grafana dashboard JSON alongside `PrometheusRule` alerts
- [ ] Point-in-time recovery (PITR) target testing options (e.g., testing older backup IDs or rolling time offsets)
- [ ] Broader CNPG-I plugin examples and validation (e.g., `pgBackRest` CNPG-I)
- [ ] Stabilization toward `v1beta1` API

## Future Exploration (`v0.3+`)

- [ ] **Quarantine anonymization & PII gate (`DrillAndSnapshot`)**: run SQL sanitization hooks + fail-closed PII verification assertions before cutting a cold CSI `VolumeSnapshot`
- [ ] **Safe dev/staging clones (`ClusterClone`)**: distribute golden anonymized `VolumeSnapshot`s to non-prod namespaces without touching production databases
