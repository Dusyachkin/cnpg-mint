# Security Policy

## Supported Versions

Security fixes are applied to the latest minor release line (`main` branch).

| Version | Supported |
| ------- | --------- |
| `0.1.x` | Yes       |

## Reporting a Vulnerability

Please **do not** report security vulnerabilities through public GitHub Issues or Discussions.

Instead, use [GitHub Security Advisories](https://github.com/Dusyachkin/cnpg-mint/security/advisories/new) to submit a private vulnerability report.

Include as much detail as possible:

- Affected version(s) and deployment method (Helm chart / static manifest)
- Steps to reproduce or proof of concept
- Potential security impact

We will acknowledge receipt within 72 hours and coordinate a fix and disclosure timeline with you.

## Security Model & Hardening Guidelines

**cnpg-mint** is designed around defense-in-depth for backup verification:

1. **Read-only backup credentials**: Always configure a dedicated **read-only** `ObjectStore` in the quarantine namespace. Never grant write or delete permissions on production WAL archives or base backups.
2. **Quarantine namespace isolation**: Deploy the operator into a dedicated namespace enforced with Kubernetes Pod Security Standards (`restricted`) and enable `quarantineNetworkPolicies.enabled=true` in the Helm chart so verification Jobs have zero egress to S3 or the Kubernetes API server.
3. **Artifact provenance verification**: All release container images, Helm charts, and `install.yaml` manifests include SLSA build provenance attestations verifiable via `gh attestation verify`.
