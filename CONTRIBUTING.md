# Contributing to cnpg-mint

Thank you for your interest in contributing to **cnpg-mint**!

## Ways to Contribute

- **Report bugs** or **propose features** via [GitHub Issues](https://github.com/Dusyachkin/cnpg-mint/issues).
- **Ask questions** or share DR verification patterns in [GitHub Discussions](https://github.com/Dusyachkin/cnpg-mint/discussions).
- **Submit pull requests** for bug fixes, new features, documentation, or tests.

## Development Setup

### Prerequisites

- Go (version specified in `go.mod`)
- Helm 3.14+ (for chart linting)
- Docker / Podman (for building images or running e2e tests)
- Kind (optional, for isolated e2e tests)

### Common Commands

```bash
make manifests generate  # Regenerate CRDs, RBAC, and DeepCopy after editing api/ or markers
make test                # Run unit and envtest integration tests
make lint                # Run golangci-lint
make helm-lint           # Sync CRDs into charts/cnpg-mint/crds/ and run helm lint
make test-e2e            # Run fast Kind E2E suite (isolated Kind cluster)
make test-e2e-full       # Run full Kind DR drill E2E (CloudNativePG + barman-cloud + S3)
make build-installer     # Render dist/install.yaml locally
```

### Important Conventions

- **Do not hand-edit generated files** (`config/crd/bases/*`, `config/rbac/role.yaml`, `**/zz_generated.*.go`). Always run `make manifests generate` and `make helm-sync-crds` when API types or RBAC markers change.
- **Follow Kubernetes logging style**: capitalize log messages, no trailing period, active voice, balanced key-value pairs.
- **Keep RBAC namespace-scoped**: avoid introducing `ClusterRole` permissions on `Secret` or cluster-wide data access.
- **Add tests**: cover controller state transitions and edge cases with unit or `envtest` tests.

## Submitting a Pull Request

1. Fork the repository and create a topic branch from `main`.
2. Make focused, well-tested changes.
3. Run `make test`, `make lint`, and `make helm-lint`.
4. Open a pull request describing the motivation, changes, and verification performed.
