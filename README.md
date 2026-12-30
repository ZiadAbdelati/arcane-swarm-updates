# Swarm Updates — Arcane v3.5.1 Plugin

A dedicated Docker Swarm image update checker and 1-click Force Updater plugin (`swarm-updates`) for **Arcane v3.5.1+**.

## Features

- **OCI Distribution v2 Multi-Arch Digest Checker**: Queries Docker Hub (`registry-1.docker.io`), `ghcr.io`, `lscr.io`, `quay.io`, `gcr.io`, `registry.k8s.io`, and custom registries using multi-arch `Accept` headers so remote `Docker-Content-Digest` values match Docker Swarm's pinned manifest list / OCI index digests.
- **Unpinned Spec Fallback (Live Container & Image Digests)**: When a Swarm service's `Spec.TaskTemplate.ContainerSpec.Image` has no `@sha256:...` suffix (e.g., deployed unpinned or updated with `docker service update --force --image <tag>`), the plugin inspects running Swarm tasks and running containers/images (`RepoDigests`) across your cluster's Arcane environments so services accurately report **Up to Date** or **Update Available** instead of falling back to **Unpinned**.
- **1-Click & Bulk Force Updates**: Trigger Arcane's Swarm Force Update (`swarm-service-action?action=force-update`) for a single service, selected services, or all updatable services, automatically refreshing each row's digest right after.
- **Self / Manager Safety Ordering**: Services belonging to Arcane (`arcane_arcane`, `arcane_agent`, `getarcaneapp/*`) are excluded from **Update All** by default, require confirmation when explicitly selected, and are always executed **last** during bulk updates.
- **Scheduled Background Scans & Caching**: Persists scan results in Arcane plugin KV storage and registers a 6-hour background schedule (`0 */6 * * *`, 180s timeout) so the page loads instantaneously with cached results.
- **Private Registry Credentials**: Configure optional per-registry credentials (e.g. `ghcr.io` PATs or Docker Hub credentials) in the Settings panel or via `data/plugins.yaml`. Tokens are stored in Arcane plugin storage and are never returned in plaintext to the browser.
- **Automatic Cluster Deduplication**: Deduplicates multiple Arcane environments pointing to the same Swarm cluster (`clusterId`), with a cluster switcher when managing multiple distinct Swarm clusters.
- **Sidebar & Dashboard Widget**: Registers both `ui.sidebar` and a compact `ui.dashboard.widget`.

## Installation

### Option 1: Install from GitHub Registry (Recommended)

Using this repository as a GitHub registry lets Arcane verify the package SHA-256 and offer one-click updates from the Store whenever a new release is published.

1. In Arcane, open **Plugins (Preview) → Manage → Manage Registries**.
2. Click **Add Registry** and paste:
   ```text
   https://github.com/ZiadAbdelati/arcane-swarm-updates
   ```
3. Save — Arcane reads `index.json` from the latest GitHub Release and opens the **Swarm Updates** install review automatically (or open **Store** and select **Review install**).
4. Review and approve the permissions below, enable **Background Permissions** (`swarm:read`, `swarm-services:list`, `containers:list`, `images:list`) if you want the 6-hour scheduled scan to run automatically, enable **Distribute to agents** so worker nodes can resolve unpinned container digests, confirm trust, and install.

### Option 2: Manual ZIP Upload

1. Download `swarm-updates.zip` from the latest [GitHub Release](https://github.com/ZiadAbdelati/arcane-swarm-updates/releases).
2. In Arcane, go to **Plugins (Preview) → Manage → Store**, click **Upload ZIP**, and select `swarm-updates.zip`.
3. Select **Review install** on **Swarm Updates**, approve the permissions below, confirm trust, and install.

## Permissions

| Permission | Purpose |
| --- | --- |
| `swarm:read` | Probe Swarm status (`get-swarm-status`) for cluster deduplication and inspect running tasks (`list-swarm-tasks`) |
| `swarm-services:list` | List Swarm services and their image references (`list-swarm-services`) |
| `swarm-services:update` | Trigger Swarm Force Updates (`swarm-service-action?action=force-update`) |
| `containers:list` | Inspect running Swarm containers on cluster nodes for unpinned service digest fallback (`list-containers`) |
| `images:list` | Read local `RepoDigests` for running containers when a service spec omits `@sha256:...` (`list-images`) |

## Configuring Private Registry Credentials

Arcane's container registry API never exposes saved registry tokens to plugins (they are write-only). For private repositories (such as private `ghcr.io` images):

1. Click **Settings → Registry Credentials** in the **Swarm Updates** UI.
2. Enter the registry host (e.g. `ghcr.io`), username, and Personal Access Token (`read:packages` scope for GHCR), then click **Save Credential**.
3. Click **Check Updates** — private images will now resolve cleanly.

> **Note:** When you click **Force Update**, Arcane's own `ForceUpdateService` automatically supplies Arcane's configured container registry credentials to Docker Swarm (`QueryRegistry: true`).

You can also optionally supply static credentials under `config.registries` for `swarm-updates` in Arcane's `data/plugins.yaml`:

```yaml
plugins:
  swarm-updates:
    enabled: true
    config:
      registries:
        - host: ghcr.io
          username: your-github-username
          token: ghp_your_read_packages_token
```

## Building

```bash
./scripts/build.sh
```

Runs `go mod tidy`, `go test -v ./...`, builds static (`CGO_ENABLED=0`) `linux-amd64` and `linux-arm64` binaries, and outputs `swarm-updates.zip` plus a matching registry `index.json`.
