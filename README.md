# Swarm Updates — Arcane v3.5.1 Plugin

A dedicated Docker Swarm image update checker and 1-click Force Updater plugin (`swarm-updates`) for **Arcane v3.5.1+**, styled to match Arcane's built-in Updates page.

## Features

- **Uses Arcane's Built-in Container Registries Automatically**: Resolves remote multi-arch image digests via Arcane's `check-images` (`action=batch`) API so all private registries configured in Arcane's **Settings → Container Registries** (GitHub/`ghcr.io`, Docker Hub, ECR, custom registries) work out of the box with zero token duplication.
- **Direct OCI Distribution v2 Fallback**: Seamlessly falls back to a built-in OCI v2 client (supporting multi-arch `Accept` headers, `HEAD`→`GET` fallback, Bearer/Basic auth, and optional per-host overrides / insecure HTTP registries) if a custom override is configured or a batch entry fails.
- **Unpinned Spec Fallback (Live Container & Image Digests)**: When a Swarm service's `Spec.TaskTemplate.ContainerSpec.Image` omits `@sha256:...`, the plugin inspects running Swarm tasks and running containers/images (`RepoDigests`) across your cluster's Arcane environments so services accurately report **Up to Date** or **Update Available**.
- **1-Click & Bulk Force Updates**: Trigger Arcane's Swarm Force Update (`swarm-service-action?action=force-update`) for a single service, selected services, or all updatable services, refreshing each row immediately afterward.
- **Self / Manager Safety Ordering**: Arcane services (`arcane_arcane`, `arcane_agent`, `getarcaneapp/*`) are excluded from **Update All** by default, require confirmation when explicitly selected, and are always executed **last** during bulk updates.
- **Scheduled Background Scans & Caching**: Persists scan results in Arcane plugin KV storage and registers a 6-hour background schedule (`17 */6 * * *`, 180s timeout) so the page opens instantly with cached results.
- **Arcane-Native Updates UI**: Matches Arcane's built-in Updates page — underline tab bar (`Updates Available`, `All Services`, `Attention`), clean flat table with `Current` / `Latest` copyable digest pills, understated empty state, and automatic theme variable inheritance across all Arcane themes (Light, Dark, Amber, Blue, Default).
- **Automatic Cluster Deduplication**: Deduplicates multiple Arcane environments pointing to the same Swarm cluster (`clusterId`), with a cluster switcher when managing multiple distinct Swarm clusters.
- **Sidebar & Dashboard Widget**: Registers both `ui.sidebar` and a compact `ui.dashboard.widget`.

## Installation

### Option 1: Install from GitHub Registry (Recommended)

Using this repository as a GitHub registry lets Arcane verify the package SHA-256 and offer one-click updates in the Store whenever a new release is published.

1. In Arcane, open **Plugins (Preview) → Manage → Manage Registries**.
2. Click **Add Registry** and paste:
   ```text
   https://github.com/ZiadAbdelati/arcane-swarm-updates
   ```
3. Save — Arcane reads `index.json` from the latest GitHub Release and opens the **Swarm Updates** install review automatically (or open **Store** and select **Review install**).
4. Review and approve the 6 permissions below, enable **Background Permissions** (`swarm:read`, `swarm-services:list`, `containers:list`, `images:list`, `image-updates:check`) for the 6-hour scheduled scan, enable **Distribute to agents** so worker nodes can resolve unpinned container digests, confirm trust, and install.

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
| `image-updates:check` | Resolve remote registry digests via Arcane's built-in `check-images` (`action=batch`), automatically using Arcane's saved Container Registries |

## Optional Registry Overrides

Any private registry already configured under Arcane's **Settings → Container Registries** (such as `ghcr.io` or Docker Hub) is used automatically. If you need a plugin-specific override or plain HTTP access for a self-hosted insecure registry:

1. Click the gear icon (**Settings**) in **Swarm Updates** → **Registry Overrides**.
2. Add the registry host, username, and token (secrets are stored in plugin KV storage and never returned in plaintext).

Static overrides can also be configured under `config.registries` in Arcane's `data/plugins.yaml`:

```yaml
plugins:
  swarm-updates:
    enabled: true
    config:
      registries:
        - host: registry.local:5000
          username: deployer
          token: your-token
          insecure: true
```

## Building

```bash
./scripts/build.sh
```

Runs `go mod tidy`, `go test -v ./...`, builds static (`CGO_ENABLED=0`) `linux-amd64` and `linux-arm64` binaries, and outputs `swarm-updates.zip` plus a matching registry `index.json`.
