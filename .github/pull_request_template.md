## Summary

<!-- Briefly describe the problem or motivation and the changes introduced by this PR. -->

## Changes

-

## Verification

- [ ] `make lint-config` and `make lint` pass
- [ ] `make test` passes (unit + `envtest` integration tests)
- [ ] `make helm-lint` passes and `diff -ru config/crd/bases charts/cnpg-mint/crds` shows no drift
- [ ] If RBAC markers, manager flags, or Helm `values.yaml` changed, Helm templates, `values.schema.json`, and `charts/cnpg-mint/README.md` are synced
