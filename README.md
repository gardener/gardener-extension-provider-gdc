# gardener-extension-provider-gdc

## Introduction

This repository contains the Gardener extension provider for Google Distributed Cloud (GDC).
It enables Gardener to provision and manage Kubernetes clusters natively on GDC infrastructure.

## Components

This repository contains the following components, located in `cmd/` and `gdc-sa-auth-plugin/`:

*   **Extension Provider (`gardener-extension-provider-gdc`)**: The GDC Extension Provider implements the Gardener extension API to manage GDC-specific resources for Shoot clusters (e.g., infrastructure, control plane, workers).
*   **Extension Admission (`gardener-extension-admission-gdc`)**: Admission webhook controller validating and mutating GDC Shoot and CloudProfile configurations.
*   **Service Account Auth Plugin (`gdc-sa-auth-plugin`)**: Executable credential plugin for Kubernetes client authentication with GDC service accounts.

## Image Verification & Digest Pinning

Release-managed container images in `imagevector/images.yaml` (`cloud-controller-manager` and `machine-controller-manager-provider-gdch`) are pinned to immutable SHA256 image digests using Gardener's `<tag>@sha256:<digest>` format.

Landscape-specific CSI images (`csi-driver`, `csi-provisioner`, `csi-attacher`, `csi-liveness-probe`, `csi-node-driver-registrar`, and optional snapshotter/resizer images) are configured as non-routable placeholders in `imagevector/images.yaml` and are expected to be supplied per landscape via `imageVectorOverwrite`. Because CSI components run with elevated privileges on seed and shoot nodes, Gardener operators **must** pin every `imageVectorOverwrite` entry—as well as the `image.tag` values in the `extension-provider` and `extension-admission` Helm charts—using immutable SHA256 digests (`<tag>@sha256:<64-hex-digest>` or `sha256:<64-hex-digest>`) rather than mutable tags such as `v1` or `latest`:

```yaml
imageVectorOverwrite: |
  images:
  - name: csi-driver
    repository: <landscape-registry>/gardener/csi-driver
    tag: "v1.0.0@sha256:<64-hex-digest>"
  - name: csi-provisioner
    repository: <landscape-registry>/gardener/origin-csi-external-provisioner
    tag: "sha256:<64-hex-digest>"
```

## Development & Build Workflow

This repository uses a standard Go toolchain and `Makefile` matching upstream Gardener build standards.

### Prerequisites
- Go 1.25 or higher
- Docker (for building container images)

### Common Make Targets

| Target | Description |
| :--- | :--- |
| `make format` | Formats all Go source files with `goimports` |
| `make check` | Runs code linters (`golangci-lint`, `go vet`) |
| `make unittests` | Runs unit test suite across all packages |
| `make test-integration` | Runs presubmit integration tests against GDC |
| `make build-local` | Builds binaries locally in current environment |
| `make release` | Builds cross-compiled release binaries |
| `make docker-images` | Builds multi-stage Docker images |
| `make clean` | Cleans built binaries and test tools cache |

### Presubmit Integration Tests

The `Presubmit Integration Test` GitHub Actions workflow (`.github/workflows/integration-test.yaml`) runs automatically on same-repository Pull Requests targeting `main` authored by repository maintainers (`OWNERS_ALIASES` / `CODEOWNERS`).

For automated bot PRs (such as Renovate), forked PRs, or manual re-runs, an authorized maintainer can trigger the presubmit integration test using any of the following methods:

1. **PR Comment (Recommended):**
   Leave a comment on the Pull Request to run the full suite:
   ```text
   /test-integration
   ```
   Or specify a comma-separated list of controllers/webhooks to run a subset:
   ```text
   /test-integration ControlplaneController,WorkerController
   ```
   Supported options: `BackupController`, `BastionController`, `ControlplaneController`, `DNSRecordController`, `InfraController`, `WorkerController`, `ExtensionProviderWebhook`.
2. **GitHub Actions UI (`workflow_dispatch`):**
   Navigate to **Actions → Presubmit Integration Test → Run workflow**, keep **Use workflow from: `Branch: main`**, enter the target Pull Request number in **`pr_number`** (and optional **`controllers`**), and click **Run workflow**.
3. **GitHub CLI (`gh`):**
   ```bash
   gh workflow run integration-test.yaml \
     --repo gardener/gardener-extension-provider-gdc \
     --ref main \
     -f pr_number=<PR_NUMBER> \
     -f controllers=<OPTIONAL_CONTROLLERS>
   ```

When triggered manually on a PR, the workflow merges `origin/main` into the PR branch under test and posts the `Extension Provider Integration Test (GDC Staging)` check-run result directly onto the PR's head commit.

### Managing Dependencies

- **Add a new dependency**:
  ```bash
  go get <package-name>
  go mod tidy
  ```
- **Verify and download dependencies**:
  ```bash
  go mod download
  go mod verify
  ```
- **Format and check code before submitting**:
  ```bash
  make format
  make check
  make unittests
  ```

## Contributing

Contributions are welcome! Please ensure that your changes pass all linters and tests before submitting a Pull Request:

```bash
make format
make check
make test
```

## License

`gardener-extension-provider-gdc` is licensed under the Apache 2.0 license.
