package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"getarcane.dev/types/v3/plugin"
)

const (
	pluginID      = "swarm-updates"
	pluginName    = "Swarm Updates"
	pluginVersion = "0.2.3"

	defaultScheduleCron  = "17 */6 * * *"
	defaultPageLimit     = 100
	maxPages             = 100
	arcaneCheckBatchSize = 200

	storageKeyScanCache = "scan-cache"
	storageKeyRegCreds  = "registry-creds"
	storageKeyIgnored   = "ignored-services"

	maxStorageBytes = 60 << 10 // stay safely below Arcane's 64 KiB KV value cap

	statusUpdateAvailable = "update_available"
	statusUpToDate        = "up_to_date"
	statusUnpinned        = "unpinned"
	statusAuthRequired    = "auth_required"
	statusError           = "error"
	statusUnchecked       = "unchecked"

	digestSourceSpec      = "spec"
	digestSourceTask      = "task"
	digestSourceContainer = "container"
	digestSourceImage     = "image"

	resolverArcane = "arcane"
	resolverOCI    = "oci"
)

type (
	apiCaller func(plugin.Request) (any, error)

	digestFetcher interface {
		FetchDigestsBatch(ctx context.Context, refs []ImageRef, credsByHost map[string]RegistryCredential, workers int) map[string]DigestResult
	}

	probeResponse struct {
		Enabled       bool   `json:"enabled"`
		Locked        bool   `json:"locked"`
		ClusterID     string `json:"clusterId"`
		ManagerNodeID string `json:"managerNodeId"`
		IsManager     bool   `json:"isManager"`
	}

	swarmStatusPayload struct {
		Enabled       bool   `json:"enabled"`
		Locked        bool   `json:"locked"`
		ClusterID     string `json:"clusterId"`
		ManagerNodeID string `json:"managerNodeId"`
	}

	swarmServicePayload struct {
		ID              string            `json:"id"`
		Name            string            `json:"name"`
		StackName       string            `json:"stackName"`
		Image           string            `json:"image"`
		Mode            string            `json:"mode"`
		Replicas        int64             `json:"replicas"`
		RunningReplicas int64             `json:"runningReplicas"`
		Labels          map[string]string `json:"labels"`
		Nodes           []string          `json:"nodes"`
		UpdatedAt       string            `json:"updatedAt"`
	}

	swarmTaskPayload struct {
		ID           string `json:"id"`
		ServiceID    string `json:"serviceId"`
		ServiceName  string `json:"serviceName"`
		NodeID       string `json:"nodeId"`
		ContainerID  string `json:"containerId"`
		Image        string `json:"image"`
		DesiredState string `json:"desiredState"`
		CurrentState string `json:"currentState"`
		UpdatedAt    string `json:"updatedAt"`
	}

	containerSummaryPayload struct {
		ID      string            `json:"id"`
		Image   string            `json:"image"`
		ImageID string            `json:"imageId"`
		State   string            `json:"state"`
		Created int64             `json:"created"`
		Labels  map[string]string `json:"labels"`
	}

	imageSummaryPayload struct {
		ID               string   `json:"id"`
		RepoTags         []string `json:"repoTags"`
		RepoDigests      []string `json:"repoDigests"`
		PinnedReferences []string `json:"pinnedReferences"`
	}

	// arcaneImageUpdateEntry matches types.ImageUpdateResponse from Arcane v3.5.1.
	arcaneImageUpdateEntry struct {
		ImageRef       string `json:"imageRef,omitempty"`
		UpdateType     string `json:"updateType"`
		CurrentVersion string `json:"currentVersion,omitempty"`
		LatestVersion  string `json:"latestVersion,omitempty"`
		CurrentDigest  string `json:"currentDigest,omitempty"`
		LatestDigest   string `json:"latestDigest,omitempty"`
		Error          string `json:"error,omitempty"`
		BlockedReason  string `json:"blockedReason,omitempty"`
		AuthMethod     string `json:"authMethod,omitempty"`
		AuthUsername   string `json:"authUsername,omitempty"`
		AuthRegistry   string `json:"authRegistry,omitempty"`
		HasUpdate      bool   `json:"hasUpdate"`
		Blocked        bool   `json:"blocked,omitempty"`
		UsedCredential bool   `json:"usedCredential,omitempty"`
	}

	// nodeDigestMap holds running image digests discovered from node containers & images
	// (used as fallback when a Swarm service spec omits @sha256:...).
	nodeDigestMap struct {
		ByServiceID   map[string]string `json:"byServiceId,omitempty"`
		ByServiceName map[string]string `json:"byServiceName,omitempty"`
		ByTagRef      map[string]string `json:"byTagRef,omitempty"`
	}

	swarmServiceUpdateResponse struct {
		Warnings []string `json:"warnings,omitempty"`
	}

	paginationMeta struct {
		CurrentPage     int  `json:"currentPage"`
		ItemsPerPage    int  `json:"itemsPerPage"`
		TotalItems      int  `json:"totalItems"`
		TotalPages      int  `json:"totalPages"`
		GrandTotalItems int  `json:"grandTotalItems"`
		HasNextPage     bool `json:"hasNextPage"`
	}

	paginatedPayload[T any] struct {
		Success    bool           `json:"success"`
		Data       []T            `json:"data"`
		Pagination paginationMeta `json:"pagination"`
	}

	apiResponsePayload[T any] struct {
		Success bool `json:"success"`
		Data    T    `json:"data"`
	}

	// Stored in KV under "scan-cache". Keyed by canonical tag ref for compactness.
	cachedTagEntry struct {
		LatestDigest   string `json:"latestDigest,omitempty"`
		LatestVersion  string `json:"latestVersion,omitempty"`
		MediaType      string `json:"mediaType,omitempty"`
		Resolver       string `json:"resolver,omitempty"` // "arcane" or "oci"
		AuthUsername   string `json:"authUsername,omitempty"`
		UsedCredential bool   `json:"usedCredential,omitempty"`
		Error          string `json:"error,omitempty"`
		AuthRequired   bool   `json:"authRequired,omitempty"`
		CheckedAt      string `json:"checkedAt"`
	}

	scanCacheDoc struct {
		LastCheckedAt string                    `json:"lastCheckedAt,omitempty"`
		ByCluster     map[string]string         `json:"byCluster,omitempty"`
		Tags          map[string]cachedTagEntry `json:"tags,omitempty"`
	}

	// Stored in KV under "registry-creds". NEVER returned raw to frontend.
	storedCredsDoc struct {
		Registries map[string]RegistryCredential `json:"registries,omitempty"`
	}

	// Stored in KV under "ignored-services".
	ignoredServicesDoc struct {
		Services []string `json:"services,omitempty"`
	}

	// Masked credential view safe to return to the frontend UI.
	maskedRegistryCredential struct {
		Host      string `json:"host"`
		Username  string `json:"username"`
		HasToken  bool   `json:"hasToken"`
		Insecure  bool   `json:"insecure,omitempty"`
		Source    string `json:"source"`
		UpdatedAt string `json:"updatedAt,omitempty"`
	}

	settingsView struct {
		Registries      []maskedRegistryCredential `json:"registries"`
		IgnoredServices []string                   `json:"ignoredServices"`
	}

	serviceUpdateItem struct {
		ID              string `json:"id"`
		Name            string `json:"name"`
		ShortName       string `json:"shortName"`
		StackName       string `json:"stackName"`
		Mode            string `json:"mode"`
		Replicas        int64  `json:"replicas"`
		RunningReplicas int64  `json:"runningReplicas"`
		RawImage        string `json:"rawImage"`
		DisplayImage    string `json:"displayImage"`
		Registry        string `json:"registry"`
		DisplayRegistry string `json:"displayRegistry"`
		Repository      string `json:"repository"`
		Tag             string `json:"tag"`
		CanonicalTag    string `json:"canonicalTag"`
		CurrentDigest   string `json:"currentDigest,omitempty"`
		ShortCurrent    string `json:"shortCurrentDigest,omitempty"`
		DigestSource    string `json:"digestSource,omitempty"` // spec, task, container, image
		SpecUnpinned    bool   `json:"specUnpinned,omitempty"`
		LatestDigest    string `json:"latestDigest,omitempty"`
		ShortLatest     string `json:"shortLatestDigest,omitempty"`
		LatestVersion   string `json:"latestVersion,omitempty"`
		Resolver        string `json:"resolver,omitempty"` // arcane, oci
		AuthUsername    string `json:"authUsername,omitempty"`
		UsedCredential  bool   `json:"usedCredential,omitempty"`
		Status          string `json:"status"` // update_available, up_to_date, unpinned, auth_required, error, unchecked
		Error           string `json:"error,omitempty"`
		Note            string `json:"note,omitempty"`
		MediaType       string `json:"mediaType,omitempty"`
		CheckedAt       string `json:"checkedAt,omitempty"`
		UpdatedAt       string `json:"updatedAt,omitempty"`
		DigestOnly      bool   `json:"digestOnly,omitempty"`
		IsSelfService   bool   `json:"isSelfService,omitempty"`
		Ignored         bool   `json:"ignored,omitempty"`
	}

	updatesSummary struct {
		TotalServices    int `json:"totalServices"`
		UpdatesAvailable int `json:"updatesAvailable"`
		UpToDate         int `json:"upToDate"`
		Unpinned         int `json:"unpinned"`
		AuthRequired     int `json:"authRequired"`
		Errors           int `json:"errors"`
		Unchecked        int `json:"unchecked"`
		Ignored          int `json:"ignored"`
		NeedsAttention   int `json:"needsAttention"`
	}

	statusResponse struct {
		Enabled       bool                `json:"enabled"`
		Locked        bool                `json:"locked"`
		ClusterID     string              `json:"clusterId"`
		ManagerNodeID string              `json:"managerNodeId"`
		Schedule      string              `json:"schedule"`
		LastCheckedAt string              `json:"lastCheckedAt,omitempty"`
		HasCachedScan bool                `json:"hasCachedScan"`
		Summary       updatesSummary      `json:"summary"`
		Stacks        []string            `json:"stacks"`
		Services      []serviceUpdateItem `json:"services"`
		Settings      settingsView        `json:"settings"`
	}

	serviceActionResult struct {
		ServiceID      string   `json:"serviceId"`
		ServiceName    string   `json:"serviceName"`
		Success        bool     `json:"success"`
		IsSelfService  bool     `json:"isSelfService,omitempty"`
		PreviousDigest string   `json:"previousDigest,omitempty"`
		NewDigest      string   `json:"newDigest,omitempty"`
		Warnings       []string `json:"warnings,omitempty"`
		Error          string   `json:"error,omitempty"`
	}

	updateResponse struct {
		Results  []serviceActionResult `json:"results"`
		Snapshot statusResponse        `json:"snapshot"`
	}
)

var (
	ociFetcher digestFetcher = NewOCIClient()
	nowFunc                  = func() time.Time { return time.Now().UTC() }
)

func main() {
	plugin.Register(plugin.Plugin{
		ID:      pluginID,
		Name:    pluginName,
		Version: pluginVersion,
		Author:  "ZiadAbdelati",
		Description: "Check Docker Swarm services for newer OCI image digests using Arcane's saved Container Registries " +
			"and trigger 1-click or bulk Force Updates. Supports multi-arch manifests, live container RepoDigest fallback " +
			"for unpinned specs, scheduled background scans, and automatic cluster deduplication.",
		Permissions: []string{
			"swarm:read",
			"swarm-services:list",
			"swarm-services:update",
			"containers:list",
			"images:list",
			"image-updates:check",
		},
		Frontend: plugin.Frontend{
			Entry: "dist/index.html",
			Navigation: plugin.Navigation{
				Title: pluginName,
			},
		},
		Hooks: plugin.Hooks{
			UI: map[string]string{
				"sidebar":          pluginName,
				"dashboard.widget": pluginName,
			},
			Schedules: map[string]plugin.Handler{
				defaultScheduleCron: handleScheduledCheck,
			},
			Options: map[string]plugin.HookOptions{
				defaultScheduleCron: {TimeoutSeconds: 180},
			},
		},
		Commands: map[string]plugin.Handler{
			"probe":         handleProbe,
			"node-digests":  handleNodeDigests,
			"status":        handleStatus,
			"check":         handleCheck,
			"update":        handleUpdate,
			"save-settings": handleSaveSettings,
		},
	})
}

func handleProbe(ctx plugin.Context) error {
	resp, err := buildProbe(ctx.Call)
	if err != nil {
		return err
	}
	ctx.Result["enabled"] = resp.Enabled
	ctx.Result["locked"] = resp.Locked
	ctx.Result["clusterId"] = resp.ClusterID
	ctx.Result["managerNodeId"] = resp.ManagerNodeID
	ctx.Result["isManager"] = resp.IsManager
	return nil
}

// handleNodeDigests runs on any Arcane environment (manager or worker agent) and inspects
// local running Swarm containers + local Docker images to extract running RepoDigests for
// services whose specs omit @sha256:...
func handleNodeDigests(ctx plugin.Context) error {
	digests := collectLocalNodeDigests(ctx.Call)
	ctx.Result["byServiceId"] = digests.ByServiceID
	ctx.Result["byServiceName"] = digests.ByServiceName
	ctx.Result["byTagRef"] = digests.ByTagRef
	return nil
}

func handleStatus(ctx plugin.Context) error {
	external := parseNodeDigestParam(ctx.Params["resolvedDigests"])
	resp, err := buildStatus(ctx, ctx.Call, ctx.Config, external)
	if err != nil {
		return err
	}
	writeStatusResult(ctx.Result, resp)
	return nil
}

func handleCheck(ctx plugin.Context) error {
	serviceIDs := parseStringSliceParam(ctx.Params["serviceIds"])
	if single, _ := ctx.Params["serviceId"].(string); strings.TrimSpace(single) != "" {
		serviceIDs = append(serviceIDs, strings.TrimSpace(single))
	}
	external := parseNodeDigestParam(ctx.Params["resolvedDigests"])
	resp, err := runCheck(ctx, ctx.Call, ctx.Config, serviceIDs, external)
	if err != nil {
		return err
	}
	writeStatusResult(ctx.Result, resp)
	return nil
}

func handleScheduledCheck(ctx plugin.Context) error {
	resp, err := runCheck(ctx, ctx.Call, ctx.Config, nil, nodeDigestMap{})
	if err != nil {
		return err
	}
	ctx.Result["checkedAt"] = resp.LastCheckedAt
	ctx.Result["updatesAvailable"] = resp.Summary.UpdatesAvailable
	ctx.Result["totalServices"] = resp.Summary.TotalServices
	return nil
}

func handleUpdate(ctx plugin.Context) error {
	serviceIDs := parseStringSliceParam(ctx.Params["serviceIds"])
	if single, _ := ctx.Params["serviceId"].(string); strings.TrimSpace(single) != "" {
		serviceIDs = append(serviceIDs, strings.TrimSpace(single))
	}
	if len(serviceIDs) == 0 {
		return errors.New("at least one serviceId is required")
	}
	external := parseNodeDigestParam(ctx.Params["resolvedDigests"])

	resp, err := runForceUpdates(ctx, ctx.Call, ctx.Config, serviceIDs, external)
	if err != nil {
		return err
	}
	ctx.Result["results"] = resp.Results
	ctx.Result["snapshot"] = resp.Snapshot
	return nil
}

func handleSaveSettings(ctx plugin.Context) error {
	action, _ := ctx.Params["action"].(string)
	view, err := applySettingsAction(ctx.Call, ctx.Config, strings.TrimSpace(action), ctx.Params)
	if err != nil {
		return err
	}
	ctx.Result["settings"] = view
	return nil
}

func writeStatusResult(dst map[string]any, resp statusResponse) {
	dst["enabled"] = resp.Enabled
	dst["locked"] = resp.Locked
	dst["clusterId"] = resp.ClusterID
	dst["managerNodeId"] = resp.ManagerNodeID
	dst["schedule"] = resp.Schedule
	dst["lastCheckedAt"] = resp.LastCheckedAt
	dst["hasCachedScan"] = resp.HasCachedScan
	dst["summary"] = resp.Summary
	dst["stacks"] = resp.Stacks
	dst["services"] = resp.Services
	dst["settings"] = resp.Settings
}

func buildProbe(call apiCaller) (probeResponse, error) {
	status, err := fetchSwarmStatus(call)
	if err != nil {
		return probeResponse{}, err
	}
	return probeResponse{
		Enabled:       status.Enabled,
		Locked:        status.Locked,
		ClusterID:     strings.TrimSpace(status.ClusterID),
		ManagerNodeID: strings.TrimSpace(status.ManagerNodeID),
		IsManager:     status.Enabled && strings.TrimSpace(status.ClusterID) != "",
	}, nil
}

func buildStatus(ctx context.Context, call apiCaller, cfg map[string]any, externalDigests nodeDigestMap) (statusResponse, error) {
	_ = ctx
	status, err := fetchSwarmStatus(call)
	if err != nil {
		return statusResponse{}, err
	}

	storedCreds := loadStoredCreds(call)
	mergedCreds := mergeCredentials(cfg, storedCreds)
	ignored := loadIgnoredServices(call)
	cache := loadScanCache(call)
	settings := buildSettingsView(mergedCreds, ignored)

	clusterID := strings.TrimSpace(status.ClusterID)
	if !status.Enabled || clusterID == "" {
		return statusResponse{
			Enabled:       status.Enabled,
			Locked:        status.Locked,
			ClusterID:     clusterID,
			ManagerNodeID: strings.TrimSpace(status.ManagerNodeID),
			Schedule:      defaultScheduleCron,
			Stacks:        []string{},
			Services:      []serviceUpdateItem{},
			Settings:      settings,
		}, nil
	}

	services, err := fetchAllPages[swarmServicePayload](call, "list-swarm-services")
	if err != nil {
		return statusResponse{}, fmt.Errorf("list swarm services: %w", err)
	}

	fallbacks := resolveFallbackDigests(call, services, externalDigests)
	return assembleStatus(status, services, cache, ignored, settings, fallbacks), nil
}

func runCheck(ctx context.Context, call apiCaller, cfg map[string]any, onlyServiceIDs []string, externalDigests nodeDigestMap) (statusResponse, error) {
	status, err := fetchSwarmStatus(call)
	if err != nil {
		return statusResponse{}, err
	}

	storedCreds := loadStoredCreds(call)
	mergedCreds := mergeCredentials(cfg, storedCreds)
	ignored := loadIgnoredServices(call)
	cache := loadScanCache(call)
	if cache.Tags == nil {
		cache.Tags = make(map[string]cachedTagEntry)
	}
	if cache.ByCluster == nil {
		cache.ByCluster = make(map[string]string)
	}
	settings := buildSettingsView(mergedCreds, ignored)

	clusterID := strings.TrimSpace(status.ClusterID)
	if !status.Enabled || clusterID == "" {
		return statusResponse{
			Enabled:       status.Enabled,
			Locked:        status.Locked,
			ClusterID:     clusterID,
			ManagerNodeID: strings.TrimSpace(status.ManagerNodeID),
			Schedule:      defaultScheduleCron,
			Stacks:        []string{},
			Services:      []serviceUpdateItem{},
			Settings:      settings,
		}, nil
	}

	services, err := fetchAllPages[swarmServicePayload](call, "list-swarm-services")
	if err != nil {
		return statusResponse{}, fmt.Errorf("list swarm services: %w", err)
	}

	filterSet := make(map[string]struct{}, len(onlyServiceIDs))
	for _, id := range onlyServiceIDs {
		if trimmed := strings.TrimSpace(id); trimmed != "" {
			filterSet[trimmed] = struct{}{}
		}
	}

	refsToCheck := make([]ImageRef, 0, len(services))
	activeTags := make(map[string]struct{}, len(services))
	for _, svc := range services {
		ref, parseErr := ParseImageRef(svc.Image)
		if parseErr != nil {
			continue
		}
		if ref.CanonicalTag != "" {
			activeTags[ref.CanonicalTag] = struct{}{}
		}
		if len(filterSet) > 0 {
			if _, ok := filterSet[svc.ID]; !ok {
				continue
			}
		}
		if !ref.DigestOnly && ref.CanonicalTag != "" {
			refsToCheck = append(refsToCheck, ref)
		}
	}

	checkedAt := nowFunc().Format(time.RFC3339)
	resolvedEntries := resolveRemoteDigests(ctx, call, refsToCheck, mergedCreds, checkedAt)
	for tagRef, entry := range resolvedEntries {
		cache.Tags[tagRef] = entry
	}

	// On a full scan, prune stale cache entries for images no longer used by any service.
	if len(filterSet) == 0 {
		for tagRef := range cache.Tags {
			if _, stillUsed := activeTags[tagRef]; !stillUsed {
				delete(cache.Tags, tagRef)
			}
		}
		cache.LastCheckedAt = checkedAt
		cache.ByCluster[clusterID] = checkedAt
	} else if cache.LastCheckedAt == "" {
		cache.LastCheckedAt = checkedAt
		cache.ByCluster[clusterID] = checkedAt
	}

	// Persist scan cache (best-effort; do not fail scan if storage write fails).
	_ = saveScanCache(call, cache)

	fallbacks := resolveFallbackDigests(call, services, externalDigests)
	return assembleStatus(status, services, cache, ignored, settings, fallbacks), nil
}

// resolveRemoteDigests uses Arcane's built-in `check-images` (`action=batch`) as the PRIMARY
// resolver so all Container Registries saved in Arcane (GHCR, Docker Hub, ECR, custom registries)
// are used automatically with zero credential duplication.
//
// Refs whose registry host has an explicit override in plugin Settings (or any refs where
// `check-images` failed / returned an error / wasn't permitted) seamlessly fall back to `oci.go`.
func resolveRemoteDigests(
	ctx context.Context,
	call apiCaller,
	refs []ImageRef,
	overrideCreds map[string]RegistryCredential,
	checkedAt string,
) map[string]cachedTagEntry {
	unique := make(map[string]ImageRef, len(refs))
	order := make([]string, 0, len(refs))
	for _, ref := range refs {
		if ref.DigestOnly || ref.CanonicalTag == "" {
			continue
		}
		if _, exists := unique[ref.CanonicalTag]; !exists {
			unique[ref.CanonicalTag] = ref
			order = append(order, ref.CanonicalTag)
		}
	}

	entries := make(map[string]cachedTagEntry, len(order))
	if len(order) == 0 {
		return entries
	}

	arcaneCandidates := make([]ImageRef, 0, len(order))
	ociFallback := make([]ImageRef, 0)
	for _, key := range order {
		ref := unique[key]
		if _, hasOverride := overrideCreds[NormalizeRegistryHost(ref.Registry)]; hasOverride {
			ociFallback = append(ociFallback, ref)
		} else {
			arcaneCandidates = append(arcaneCandidates, ref)
		}
	}

	// 1. Primary path: Arcane's built-in check-images?action=batch in a SINGLE call
	// (uses Arcane's saved Container Registries! Must stay single-call for normal clusters because
	// inside Arcane's scheduled hook context, flow.Engine binds one deterministic workflow instanceID
	// per scheduled run, so a 2nd batch call would replay the 1st batch's output).
	arcaneErrors := make(map[string]arcaneImageUpdateEntry)
	if len(arcaneCandidates) > 0 {
		batchResults, err := checkImagesViaArcane(call, arcaneCandidates)
		if err != nil {
			// If permission is denied, fall back directly to oci.go; otherwise retry individually via
			// check-image-update (which bypasses flow.Engine's per-run workflow ID and still uses
			// Arcane's saved Container Registries!).
			if isPermissionDeniedError(err) {
				ociFallback = append(ociFallback, arcaneCandidates...)
			} else {
				for _, ref := range arcaneCandidates {
					if single, singleErr := checkSingleImageViaArcane(call, ref); singleErr == nil && single.LatestDigest != "" && single.Error == "" {
						entries[ref.CanonicalTag] = cachedTagEntry{
							LatestDigest:   strings.ToLower(strings.TrimSpace(single.LatestDigest)),
							LatestVersion:  strings.TrimSpace(single.LatestVersion),
							Resolver:       resolverArcane,
							AuthUsername:   strings.TrimSpace(single.AuthUsername),
							UsedCredential: single.UsedCredential,
							CheckedAt:      checkedAt,
						}
						continue
					} else if singleErr == nil && single.Error != "" {
						arcaneErrors[ref.CanonicalTag] = single
					}
					ociFallback = append(ociFallback, ref)
				}
			}
		} else {
			var retrySingle []ImageRef
			for _, ref := range arcaneCandidates {
				entry, ok := batchResults[ref.CanonicalTag]
				if ok && entry.LatestDigest != "" && entry.Error == "" {
					entries[ref.CanonicalTag] = cachedTagEntry{
						LatestDigest:   strings.ToLower(strings.TrimSpace(entry.LatestDigest)),
						LatestVersion:  strings.TrimSpace(entry.LatestVersion),
						Resolver:       resolverArcane,
						AuthUsername:   strings.TrimSpace(entry.AuthUsername),
						UsedCredential: entry.UsedCredential,
						CheckedAt:      checkedAt,
					}
					continue
				}
				if ok {
					arcaneErrors[ref.CanonicalTag] = entry
				}
				retrySingle = append(retrySingle, ref)
			}

			// 1b. Retry any missing or transiently failed refs via check-image-update so private
			// registry images still get Arcane's saved Container Registry credentials before we
			// ever fall back to anonymous oci.go.
			for _, ref := range retrySingle {
				if single, singleErr := checkSingleImageViaArcane(call, ref); singleErr == nil && single.LatestDigest != "" && single.Error == "" {
					entries[ref.CanonicalTag] = cachedTagEntry{
						LatestDigest:   strings.ToLower(strings.TrimSpace(single.LatestDigest)),
						LatestVersion:  strings.TrimSpace(single.LatestVersion),
						Resolver:       resolverArcane,
						AuthUsername:   strings.TrimSpace(single.AuthUsername),
						UsedCredential: single.UsedCredential,
						CheckedAt:      checkedAt,
					}
					continue
				} else if singleErr == nil && single.Error != "" {
					arcaneErrors[ref.CanonicalTag] = single
				}
				ociFallback = append(ociFallback, ref)
			}
		}
	}

	// 2. Fallback / Override path: direct OCI Distribution v2 client (`oci.go`).
	if len(ociFallback) > 0 {
		ociResults := ociFetcher.FetchDigestsBatch(ctx, ociFallback, overrideCreds, defaultWorkerCount)
		for _, ref := range ociFallback {
			res := ociResults[ref.CanonicalTag]
			if res.Digest != "" && res.Error == "" {
				cred := overrideCreds[NormalizeRegistryHost(ref.Registry)]
				entries[ref.CanonicalTag] = cachedTagEntry{
					LatestDigest:   strings.ToLower(strings.TrimSpace(res.Digest)),
					MediaType:      res.MediaType,
					Resolver:       resolverOCI,
					AuthUsername:   cred.Username,
					UsedCredential: cred.Username != "" || cred.Token != "",
					CheckedAt:      checkedAt,
				}
				continue
			}

			// Both failed; keep the clearest error / auth classification.
			errMsg := res.Error
			authRequired := res.AuthError
			if ae, hadArcane := arcaneErrors[ref.CanonicalTag]; hadArcane && ae.Error != "" {
				if isAuthErrorText(ae.Error) {
					authRequired = true
				}
				if errMsg == "" {
					errMsg = ae.Error
				}
			}
			entries[ref.CanonicalTag] = cachedTagEntry{
				Resolver:     resolverOCI,
				Error:        errMsg,
				AuthRequired: authRequired,
				CheckedAt:    checkedAt,
			}
		}
	}

	return entries
}

// checkImagesViaArcane calls Arcane's `check-images` (`POST /agents/{id}/images/updates/check?action=batch`)
// in bounded chunks, sending tag-only refs (no @sha256:...) so Arcane resolves remote digests using
// its saved Container Registries (even for `not_pulled` images!).
func checkImagesViaArcane(call apiCaller, refs []ImageRef) (map[string]arcaneImageUpdateEntry, error) {
	out := make(map[string]arcaneImageUpdateEntry, len(refs))
	for start := 0; start < len(refs); start += arcaneCheckBatchSize {
		end := min(start+arcaneCheckBatchSize, len(refs))
		chunk := refs[start:end]

		imageRefs := make([]string, 0, len(chunk))
		byQueryRef := make(map[string]string, len(chunk))
		for _, r := range chunk {
			queryRef := r.DisplayName
			if queryRef == "" {
				queryRef = r.CanonicalTag
			}
			imageRefs = append(imageRefs, queryRef)
			byQueryRef[queryRef] = r.CanonicalTag
		}

		raw, err := call(plugin.Request{
			Operation: "check-images",
			Query:     map[string]string{"action": "batch"},
			Body: map[string]any{
				"imageRefs": imageRefs,
			},
		})
		if err != nil {
			return nil, err
		}

		var resp apiResponsePayload[map[string]*arcaneImageUpdateEntry]
		if err := remarshal(raw, &resp); err != nil {
			return nil, fmt.Errorf("decode check-images response: %w", err)
		}

		for key, val := range resp.Data {
			if val == nil {
				continue
			}
			canonical := byQueryRef[key]
			if canonical == "" {
				if parsed, parseErr := ParseImageRef(key); parseErr == nil {
					canonical = parsed.CanonicalTag
				}
			}
			if canonical != "" {
				out[canonical] = *val
			}
		}
	}
	return out, nil
}

// checkSingleImageViaArcane calls Arcane's `check-image-update`
// (`GET /agents/{id}/images/updates/check?imageRef=<tagOnly>`), which resolves a single tag-only
// ref directly via Arcane's saved Container Registries without going through flow.Engine's
// per-scheduled-run workflow instance ID.
func checkSingleImageViaArcane(call apiCaller, ref ImageRef) (arcaneImageUpdateEntry, error) {
	queryRef := ref.DisplayName
	if queryRef == "" {
		queryRef = ref.CanonicalTag
	}
	raw, err := call(plugin.Request{
		Operation: "check-image-update",
		Query:     map[string]string{"imageRef": queryRef},
	})
	if err != nil {
		return arcaneImageUpdateEntry{}, err
	}
	var resp apiResponsePayload[arcaneImageUpdateEntry]
	if err := remarshal(raw, &resp); err != nil {
		return arcaneImageUpdateEntry{}, fmt.Errorf("decode check-image-update response: %w", err)
	}
	return resp.Data, nil
}

func isPermissionDeniedError(err error) bool {
	if err == nil {
		return false
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "http 403") || strings.Contains(lower, "forbidden") || strings.Contains(lower, "permission")
}

func isAuthErrorText(msg string) bool {
	lower := strings.ToLower(msg)
	return strings.Contains(lower, "401") ||
		strings.Contains(lower, "403") ||
		strings.Contains(lower, "unauthorized") ||
		strings.Contains(lower, "authentication required") ||
		strings.Contains(lower, "denied")
}

func runForceUpdates(ctx context.Context, call apiCaller, cfg map[string]any, requestedIDs []string, externalDigests nodeDigestMap) (updateResponse, error) {
	status, err := fetchSwarmStatus(call)
	if err != nil {
		return updateResponse{}, err
	}
	if !status.Enabled || strings.TrimSpace(status.ClusterID) == "" {
		return updateResponse{}, errors.New("swarm mode is not active on this environment")
	}

	services, err := fetchAllPages[swarmServicePayload](call, "list-swarm-services")
	if err != nil {
		return updateResponse{}, fmt.Errorf("list swarm services: %w", err)
	}

	byID := make(map[string]swarmServicePayload, len(services))
	for _, svc := range services {
		byID[svc.ID] = svc
	}

	// Deduplicate requested IDs and separate known services for safety ordering.
	seen := make(map[string]struct{}, len(requestedIDs))
	ordered := make([]swarmServicePayload, 0, len(requestedIDs))
	unknownIDs := make([]string, 0)
	for _, rawID := range requestedIDs {
		id := strings.TrimSpace(rawID)
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		if svc, ok := byID[id]; ok {
			ordered = append(ordered, svc)
		} else {
			unknownIDs = append(unknownIDs, id)
		}
	}

	// Safety ordering: update non-self services first, Arcane/self services LAST.
	sortServicesForSafeUpdate(ordered)

	results := make([]serviceActionResult, 0, len(ordered)+len(unknownIDs))
	for _, id := range unknownIDs {
		results = append(results, serviceActionResult{
			ServiceID: id,
			Success:   false,
			Error:     "service not found in cluster",
		})
	}

	updatedIDs := make([]string, 0, len(ordered))
	updatedSet := make(map[string]struct{}, len(ordered))
	for _, svc := range ordered {
		prevRef, _ := ParseImageRef(svc.Image)
		prevDigest := prevRef.CurrentDigest
		if prevDigest == "" {
			if d := externalDigests.ByServiceID[svc.ID]; d != "" {
				prevDigest = d
			} else if d := externalDigests.ByServiceName[svc.Name]; d != "" {
				prevDigest = d
			}
		}
		isSelf := isSelfOrCriticalService(svc)

		raw, callErr := call(plugin.Request{
			Operation: "swarm-service-action",
			Path:      map[string]string{"serviceId": svc.ID},
			Query:     map[string]string{"action": "force-update"},
		})

		res := serviceActionResult{
			ServiceID:      svc.ID,
			ServiceName:    svc.Name,
			IsSelfService:  isSelf,
			PreviousDigest: prevDigest,
		}
		if callErr != nil {
			res.Success = false
			res.Error = callErr.Error()
		} else {
			res.Success = true
			updatedIDs = append(updatedIDs, svc.ID)
			updatedSet[svc.ID] = struct{}{}
			var payload apiResponsePayload[swarmServiceUpdateResponse]
			if remarshal(raw, &payload) == nil && len(payload.Data.Warnings) > 0 {
				res.Warnings = payload.Data.Warnings
			}
		}
		results = append(results, res)
	}

	// Remove stale external digests for services that were just updated so we don't accidentally
	// carry over their pre-update container digest if the new spec is still converging.
	filteredExternal := pruneDigestsForServices(externalDigests, updatedSet, byID)

	// Refresh live Swarm state and re-check the updated services' digests so rows reflect
	// their newly pinned digests right away.
	var snap statusResponse
	if len(updatedIDs) > 0 {
		if refreshed, checkErr := runCheck(ctx, call, cfg, updatedIDs, filteredExternal); checkErr == nil {
			snap = refreshed
		} else {
			snap, _ = buildStatus(ctx, call, cfg, filteredExternal)
		}
	} else {
		snap, _ = buildStatus(ctx, call, cfg, filteredExternal)
	}

	newDigestByID := make(map[string]string, len(snap.Services))
	for _, item := range snap.Services {
		newDigestByID[item.ID] = item.CurrentDigest
	}
	for i := range results {
		if results[i].Success {
			results[i].NewDigest = newDigestByID[results[i].ServiceID]
		}
	}

	return updateResponse{
		Results:  results,
		Snapshot: snap,
	}, nil
}

// --- Live Fallback Digest Resolution (Tasks + Containers + Images) ---

type fallbackDigestBundle struct {
	taskByServiceID   map[string]string
	taskByServiceName map[string]string
	nodes             nodeDigestMap
}

// resolveFallbackDigests runs only when at least one Swarm service has an unpinned image spec
// (no @sha256:...), combining:
//  1. Running Swarm task specs (list-swarm-tasks)
//  2. Local node containers + images (list-containers + list-images)
//  3. Cross-node container/image digests passed in from the frontend's cluster fan-out (node-digests)
func resolveFallbackDigests(call apiCaller, services []swarmServicePayload, external nodeDigestMap) fallbackDigestBundle {
	bundle := fallbackDigestBundle{
		taskByServiceID:   make(map[string]string),
		taskByServiceName: make(map[string]string),
		nodes: nodeDigestMap{
			ByServiceID:   make(map[string]string),
			ByServiceName: make(map[string]string),
			ByTagRef:      make(map[string]string),
		},
	}

	hasUnpinned := false
	for _, svc := range services {
		if ref, err := ParseImageRef(svc.Image); err == nil && ref.CurrentDigest == "" {
			hasUnpinned = true
			break
		}
	}
	if !hasUnpinned {
		return bundle
	}

	mergeNodeDigestMap(&bundle.nodes, external)
	local := collectLocalNodeDigests(call)
	mergeNodeDigestMap(&bundle.nodes, local)

	if tasks, err := fetchAllPages[swarmTaskPayload](call, "list-swarm-tasks"); err == nil {
		slices.SortFunc(tasks, func(a, b swarmTaskPayload) int {
			ar := strings.EqualFold(strings.TrimSpace(a.CurrentState), "running")
			br := strings.EqualFold(strings.TrimSpace(b.CurrentState), "running")
			if ar != br {
				if ar {
					return -1
				}
				return 1
			}
			return strings.Compare(b.UpdatedAt, a.UpdatedAt)
		})
		for _, t := range tasks {
			state := strings.ToLower(strings.TrimSpace(t.CurrentState))
			if state != "running" && state != "starting" && state != "ready" {
				continue
			}
			ref, parseErr := ParseImageRef(t.Image)
			if parseErr != nil || ref.CurrentDigest == "" {
				continue
			}
			if t.ServiceID != "" && bundle.taskByServiceID[t.ServiceID] == "" {
				bundle.taskByServiceID[t.ServiceID] = ref.CurrentDigest
			}
			if t.ServiceName != "" && bundle.taskByServiceName[t.ServiceName] == "" {
				bundle.taskByServiceName[t.ServiceName] = ref.CurrentDigest
			}
		}
	}

	return bundle
}

// collectLocalNodeDigests inspects running containers and local images on the current environment
// to map Swarm service IDs/names and canonical image tags to their pulled RepoDigests.
func collectLocalNodeDigests(call apiCaller) nodeDigestMap {
	out := nodeDigestMap{
		ByServiceID:   make(map[string]string),
		ByServiceName: make(map[string]string),
		ByTagRef:      make(map[string]string),
	}

	images, imgErr := fetchAllPagesWithQuery[imageSummaryPayload](call, "list-images", nil)
	if imgErr != nil {
		return out
	}

	imagesByID := make(map[string]imageSummaryPayload, len(images))
	for _, img := range images {
		if img.ID != "" {
			imagesByID[img.ID] = img
		}
		for _, rt := range img.RepoTags {
			if rt == "" || rt == "<none>:<none>" {
				continue
			}
			tagRef, err := ParseImageRef(rt)
			if err != nil || tagRef.CanonicalTag == "" {
				continue
			}
			if digest := extractBestImageDigest(img, tagRef.Registry, tagRef.Repository); digest != "" {
				if out.ByTagRef[tagRef.CanonicalTag] == "" {
					out.ByTagRef[tagRef.CanonicalTag] = digest
				}
			}
		}
	}

	containers, ctrErr := fetchAllPagesWithQuery[containerSummaryPayload](call, "list-containers", map[string]string{
		"status":          "running",
		"includeInternal": "true",
		"includeHidden":   "true",
	})
	if ctrErr != nil {
		return out
	}

	slices.SortFunc(containers, func(a, b containerSummaryPayload) int {
		if a.Created > b.Created {
			return -1
		}
		if a.Created < b.Created {
			return 1
		}
		return strings.Compare(a.ID, b.ID)
	})

	for _, c := range containers {
		if len(c.Labels) == 0 {
			continue
		}
		svcID := strings.TrimSpace(c.Labels["com.docker.swarm.service.id"])
		svcName := strings.TrimSpace(c.Labels["com.docker.swarm.service.name"])
		if svcID == "" && svcName == "" {
			continue
		}
		if state := strings.ToLower(strings.TrimSpace(c.State)); state != "" && state != "running" {
			continue
		}

		var digest string
		ctrRef, ctrRefErr := ParseImageRef(c.Image)
		if ctrRefErr == nil && ctrRef.CurrentDigest != "" {
			digest = ctrRef.CurrentDigest
		}

		if digest == "" && c.ImageID != "" {
			if img, ok := imagesByID[c.ImageID]; ok {
				digest = extractBestImageDigest(img, ctrRef.Registry, ctrRef.Repository)
			}
		}

		if digest == "" {
			continue
		}
		if svcID != "" && out.ByServiceID[svcID] == "" {
			out.ByServiceID[svcID] = digest
		}
		if svcName != "" && out.ByServiceName[svcName] == "" {
			out.ByServiceName[svcName] = digest
		}
	}

	return out
}

func extractBestImageDigest(img imageSummaryPayload, expectedRegistry, expectedRepo string) string {
	candidates := make([]string, 0, len(img.RepoDigests)+len(img.PinnedReferences))
	candidates = append(candidates, img.RepoDigests...)
	candidates = append(candidates, img.PinnedReferences...)

	firstValid := ""
	for _, entry := range candidates {
		ref, err := ParseImageRef(entry)
		if err != nil || !strings.HasPrefix(ref.CurrentDigest, "sha256:") {
			continue
		}
		if firstValid == "" {
			firstValid = ref.CurrentDigest
		}
		if expectedRegistry != "" && expectedRepo != "" &&
			ref.Registry == expectedRegistry && ref.Repository == expectedRepo {
			return ref.CurrentDigest
		}
	}
	return firstValid
}

func mergeNodeDigestMap(dst *nodeDigestMap, src nodeDigestMap) {
	if dst.ByServiceID == nil {
		dst.ByServiceID = make(map[string]string)
	}
	if dst.ByServiceName == nil {
		dst.ByServiceName = make(map[string]string)
	}
	if dst.ByTagRef == nil {
		dst.ByTagRef = make(map[string]string)
	}
	for k, v := range src.ByServiceID {
		if v != "" && dst.ByServiceID[k] == "" {
			dst.ByServiceID[k] = strings.ToLower(strings.TrimSpace(v))
		}
	}
	for k, v := range src.ByServiceName {
		if v != "" && dst.ByServiceName[k] == "" {
			dst.ByServiceName[k] = strings.ToLower(strings.TrimSpace(v))
		}
	}
	for k, v := range src.ByTagRef {
		if v != "" && dst.ByTagRef[k] == "" {
			dst.ByTagRef[k] = strings.ToLower(strings.TrimSpace(v))
		}
	}
}

func pruneDigestsForServices(src nodeDigestMap, updatedIDs map[string]struct{}, byID map[string]swarmServicePayload) nodeDigestMap {
	if len(updatedIDs) == 0 {
		return src
	}
	updatedNames := make(map[string]struct{}, len(updatedIDs))
	updatedTags := make(map[string]struct{}, len(updatedIDs))
	for id := range updatedIDs {
		if svc, ok := byID[id]; ok {
			if svc.Name != "" {
				updatedNames[svc.Name] = struct{}{}
			}
			if ref, err := ParseImageRef(svc.Image); err == nil && ref.CanonicalTag != "" {
				updatedTags[ref.CanonicalTag] = struct{}{}
			}
		}
	}
	out := nodeDigestMap{
		ByServiceID:   make(map[string]string, len(src.ByServiceID)),
		ByServiceName: make(map[string]string, len(src.ByServiceName)),
		ByTagRef:      make(map[string]string, len(src.ByTagRef)),
	}
	for k, v := range src.ByServiceID {
		if _, skip := updatedIDs[k]; !skip {
			out.ByServiceID[k] = v
		}
	}
	for k, v := range src.ByServiceName {
		if _, skip := updatedNames[k]; !skip {
			out.ByServiceName[k] = v
		}
	}
	for k, v := range src.ByTagRef {
		if _, skip := updatedTags[k]; !skip {
			out.ByTagRef[k] = v
		}
	}
	return out
}

func parseNodeDigestParam(raw any) nodeDigestMap {
	if raw == nil {
		return nodeDigestMap{}
	}
	var out nodeDigestMap
	if err := remarshal(raw, &out); err != nil {
		return nodeDigestMap{}
	}
	return out
}

// --- Assembly & Classification ---

func assembleStatus(
	status swarmStatusPayload,
	rawServices []swarmServicePayload,
	cache scanCacheDoc,
	ignoredList []string,
	settings settingsView,
	fallbacks fallbackDigestBundle,
) statusResponse {
	ignoredSet := make(map[string]struct{}, len(ignoredList))
	for _, name := range ignoredList {
		ignoredSet[strings.ToLower(strings.TrimSpace(name))] = struct{}{}
	}

	stackSet := make(map[string]struct{})
	items := make([]serviceUpdateItem, 0, len(rawServices))
	var summary updatesSummary

	for _, svc := range rawServices {
		stack := resolveStackName(svc)
		if stack != "" {
			stackSet[stack] = struct{}{}
		}
		shortName := shortServiceName(svc.Name, stack)
		_, isIgnored := ignoredSet[strings.ToLower(strings.TrimSpace(svc.Name))]
		isSelf := isSelfOrCriticalService(svc)

		item := serviceUpdateItem{
			ID:              svc.ID,
			Name:            svc.Name,
			ShortName:       shortName,
			StackName:       stack,
			Mode:            svc.Mode,
			Replicas:        svc.Replicas,
			RunningReplicas: svc.RunningReplicas,
			RawImage:        svc.Image,
			UpdatedAt:       svc.UpdatedAt,
			IsSelfService:   isSelf,
			Ignored:         isIgnored,
		}

		ref, parseErr := ParseImageRef(svc.Image)
		if parseErr != nil {
			item.DisplayImage = svc.Image
			item.Status = statusError
			item.Error = parseErr.Error()
		} else {
			item.DisplayImage = ref.DisplayName
			item.Registry = ref.Registry
			item.DisplayRegistry = DisplayRegistryHost(ref.Registry)
			item.Repository = ref.Repository
			item.Tag = ref.Tag
			item.CanonicalTag = ref.CanonicalTag
			item.DigestOnly = ref.DigestOnly

			effectiveDigest := ref.CurrentDigest
			digestSource := ""
			if effectiveDigest != "" {
				digestSource = digestSourceSpec
			} else {
				item.SpecUnpinned = true
				switch {
				case fallbacks.taskByServiceID[svc.ID] != "":
					effectiveDigest = fallbacks.taskByServiceID[svc.ID]
					digestSource = digestSourceTask
				case fallbacks.taskByServiceName[svc.Name] != "":
					effectiveDigest = fallbacks.taskByServiceName[svc.Name]
					digestSource = digestSourceTask
				case fallbacks.nodes.ByServiceID[svc.ID] != "":
					effectiveDigest = fallbacks.nodes.ByServiceID[svc.ID]
					digestSource = digestSourceContainer
				case fallbacks.nodes.ByServiceName[svc.Name] != "":
					effectiveDigest = fallbacks.nodes.ByServiceName[svc.Name]
					digestSource = digestSourceContainer
				case ref.CanonicalTag != "" && fallbacks.nodes.ByTagRef[ref.CanonicalTag] != "":
					effectiveDigest = fallbacks.nodes.ByTagRef[ref.CanonicalTag]
					digestSource = digestSourceImage
				}
			}

			item.CurrentDigest = effectiveDigest
			item.ShortCurrent = ShortDigest(effectiveDigest)
			item.DigestSource = digestSource

			effectiveRef := ref
			effectiveRef.CurrentDigest = effectiveDigest

			var cached *cachedTagEntry
			if entry, ok := cache.Tags[ref.CanonicalTag]; ok {
				cp := entry
				cached = &cp
			}
			classifyServiceItem(&item, effectiveRef, cached)
		}

		items = append(items, item)

		summary.TotalServices++
		if isIgnored {
			summary.Ignored++
			continue
		}
		switch item.Status {
		case statusUpdateAvailable:
			summary.UpdatesAvailable++
		case statusUpToDate:
			summary.UpToDate++
		case statusUnpinned:
			summary.Unpinned++
			summary.NeedsAttention++
		case statusAuthRequired:
			summary.AuthRequired++
			summary.NeedsAttention++
		case statusError:
			summary.Errors++
			summary.NeedsAttention++
		case statusUnchecked:
			summary.Unchecked++
		}
	}

	sortServiceItems(items)

	stacks := make([]string, 0, len(stackSet))
	for s := range stackSet {
		stacks = append(stacks, s)
	}
	slices.SortFunc(stacks, compareNatural)

	clusterID := strings.TrimSpace(status.ClusterID)
	lastChecked := cache.ByCluster[clusterID]
	if lastChecked == "" {
		lastChecked = cache.LastCheckedAt
	}

	return statusResponse{
		Enabled:       status.Enabled,
		Locked:        status.Locked,
		ClusterID:     clusterID,
		ManagerNodeID: strings.TrimSpace(status.ManagerNodeID),
		Schedule:      defaultScheduleCron,
		LastCheckedAt: lastChecked,
		HasCachedScan: lastChecked != "" || len(cache.Tags) > 0,
		Summary:       summary,
		Stacks:        stacks,
		Services:      items,
		Settings:      settings,
	}
}

func classifyServiceItem(item *serviceUpdateItem, ref ImageRef, cached *cachedTagEntry) {
	if ref.DigestOnly {
		item.Status = statusUpToDate
		item.LatestDigest = ref.CurrentDigest
		item.ShortLatest = ShortDigest(ref.CurrentDigest)
		item.Note = "Pinned directly by digest"
		return
	}

	if cached != nil {
		item.CheckedAt = cached.CheckedAt
		item.MediaType = cached.MediaType
		item.LatestDigest = cached.LatestDigest
		item.ShortLatest = ShortDigest(cached.LatestDigest)
		item.LatestVersion = cached.LatestVersion
		item.Resolver = cached.Resolver
		item.AuthUsername = cached.AuthUsername
		item.UsedCredential = cached.UsedCredential
	}

	if ref.CurrentDigest == "" {
		item.Status = statusUnpinned
		if cached != nil && cached.AuthRequired {
			item.Note = "No local digest; registry requires authentication"
		} else if cached != nil && cached.Error != "" {
			item.Note = "No local digest (" + cached.Error + ")"
		} else {
			item.Note = "No @sha256 digest in spec or node images"
		}
		return
	}

	if item.SpecUnpinned && item.DigestSource != "" && item.DigestSource != digestSourceSpec {
		item.Note = fmt.Sprintf("Resolved via %s", item.DigestSource)
	}

	if cached == nil {
		item.Status = statusUnchecked
		if item.Note == "" {
			item.Note = "Not checked yet"
		}
		return
	}

	if cached.AuthRequired {
		item.Status = statusAuthRequired
		item.Error = cached.Error
		if item.Error == "" {
			item.Error = "Registry authentication required"
		}
		item.Note = fmt.Sprintf("Configure %s in Arcane Container Registries or plugin Settings", DisplayRegistryHost(ref.Registry))
		return
	}

	if cached.Error != "" || cached.LatestDigest == "" {
		item.Status = statusError
		item.Error = cached.Error
		if item.Error == "" {
			item.Error = "Registry did not return a manifest digest"
		}
		return
	}

	if strings.EqualFold(ref.CurrentDigest, cached.LatestDigest) {
		item.Status = statusUpToDate
		return
	}

	item.Status = statusUpdateAvailable
}

func isSelfOrCriticalService(svc swarmServicePayload) bool {
	name := strings.ToLower(strings.TrimSpace(svc.Name))
	stack := strings.ToLower(resolveStackName(svc))
	img := strings.ToLower(strings.TrimSpace(svc.Image))

	if name == "arcane" || name == "arcane_arcane" || name == "arcane-manager" || name == "arcane_manager" ||
		name == "arcane_agent" || name == "arcane-agent" || strings.HasPrefix(name, "arcane_") {
		return true
	}
	if stack == "arcane" {
		return true
	}
	if strings.Contains(img, "getarcaneapp/arcane") || strings.Contains(img, "getarcaneapp/agent") {
		return true
	}
	return false
}

func sortServicesForSafeUpdate(services []swarmServicePayload) {
	slices.SortFunc(services, func(a, b swarmServicePayload) int {
		sa, sb := isSelfOrCriticalService(a), isSelfOrCriticalService(b)
		if sa != sb {
			if sa {
				return 1
			}
			return -1
		}
		if c := compareNatural(resolveStackName(a), resolveStackName(b)); c != 0 {
			return c
		}
		if c := compareNatural(a.Name, b.Name); c != 0 {
			return c
		}
		return strings.Compare(a.ID, b.ID)
	})
}

func statusSortRank(status string) int {
	switch status {
	case statusUpdateAvailable:
		return 0
	case statusAuthRequired:
		return 1
	case statusError:
		return 2
	case statusUnpinned:
		return 3
	case statusUnchecked:
		return 4
	case statusUpToDate:
		return 5
	default:
		return 6
	}
}

func sortServiceItems(items []serviceUpdateItem) {
	slices.SortFunc(items, func(a, b serviceUpdateItem) int {
		if a.Ignored != b.Ignored {
			if a.Ignored {
				return 1
			}
			return -1
		}
		if ra, rb := statusSortRank(a.Status), statusSortRank(b.Status); ra != rb {
			return ra - rb
		}
		if (a.StackName == "") != (b.StackName == "") {
			if a.StackName == "" {
				return 1
			}
			return -1
		}
		if c := compareNatural(a.StackName, b.StackName); c != 0 {
			return c
		}
		if c := compareNatural(a.ShortName, b.ShortName); c != 0 {
			return c
		}
		return strings.Compare(a.ID, b.ID)
	})
}

// --- Settings & Storage ---

func applySettingsAction(call apiCaller, cfg map[string]any, action string, params map[string]any) (settingsView, error) {
	switch action {
	case "upsert-registry":
		rawHost, _ := params["host"].(string)
		if strings.TrimSpace(rawHost) == "" {
			return settingsView{}, errors.New("registry host is required")
		}
		host := NormalizeRegistryHost(rawHost)
		username := strings.TrimSpace(stringParam(params["username"]))
		token := strings.TrimSpace(stringParam(params["token"]))
		insecure := parseBoolParam(params["insecure"])
		keepToken := parseBoolParam(params["keepToken"])

		doc := loadStoredCreds(call)
		if doc.Registries == nil {
			doc.Registries = make(map[string]RegistryCredential)
		}
		existing := doc.Registries[host]
		if token == "" && keepToken && existing.Token != "" {
			token = existing.Token
		}
		if username == "" && token == "" && !insecure {
			return settingsView{}, errors.New("provide username/token or enable insecure HTTP")
		}
		doc.Registries[host] = RegistryCredential{
			Host:      host,
			Username:  username,
			Token:     token,
			Insecure:  insecure,
			Source:    "storage",
			UpdatedAt: nowFunc().Format(time.RFC3339),
		}
		if err := saveStoredCreds(call, doc); err != nil {
			return settingsView{}, err
		}

	case "delete-registry":
		rawHost, _ := params["host"].(string)
		if strings.TrimSpace(rawHost) == "" {
			return settingsView{}, errors.New("registry host is required")
		}
		host := NormalizeRegistryHost(rawHost)
		doc := loadStoredCreds(call)
		delete(doc.Registries, host)
		if err := saveStoredCreds(call, doc); err != nil {
			return settingsView{}, err
		}

	case "toggle-ignore":
		svcName := strings.TrimSpace(stringParam(params["serviceName"]))
		if svcName == "" {
			return settingsView{}, errors.New("serviceName is required")
		}
		ignored := parseBoolParam(params["ignored"])
		list := loadIgnoredServices(call)
		next := make([]string, 0, len(list)+1)
		for _, item := range list {
			if !strings.EqualFold(item, svcName) {
				next = append(next, item)
			}
		}
		if ignored {
			next = append(next, svcName)
		}
		slices.SortFunc(next, compareNatural)
		if err := saveIgnoredServices(call, next); err != nil {
			return settingsView{}, err
		}

	case "set-ignored":
		raw := parseStringSliceParam(params["ignoredServices"])
		seen := make(map[string]struct{}, len(raw))
		next := make([]string, 0, len(raw))
		for _, s := range raw {
			trimmed := strings.TrimSpace(s)
			if trimmed == "" {
				continue
			}
			key := strings.ToLower(trimmed)
			if _, ok := seen[key]; !ok {
				seen[key] = struct{}{}
				next = append(next, trimmed)
			}
		}
		slices.SortFunc(next, compareNatural)
		if err := saveIgnoredServices(call, next); err != nil {
			return settingsView{}, err
		}

	default:
		return settingsView{}, fmt.Errorf("unknown settings action %q", action)
	}

	merged := mergeCredentials(cfg, loadStoredCreds(call))
	ignored := loadIgnoredServices(call)
	return buildSettingsView(merged, ignored), nil
}

func mergeCredentials(cfg map[string]any, stored storedCredsDoc) map[string]RegistryCredential {
	out := make(map[string]RegistryCredential)

	if cfg != nil {
		if rawRegs, ok := cfg["registries"]; ok && rawRegs != nil {
			var list []RegistryCredential
			if remarshal(rawRegs, &list) == nil {
				for _, r := range list {
					if strings.TrimSpace(r.Host) == "" {
						continue
					}
					host := NormalizeRegistryHost(r.Host)
					r.Host = host
					r.Source = "config"
					out[host] = r
				}
			}
		}
	}

	for host, r := range stored.Registries {
		norm := NormalizeRegistryHost(host)
		r.Host = norm
		r.Source = "storage"
		out[norm] = r
	}
	return out
}

func buildSettingsView(creds map[string]RegistryCredential, ignored []string) settingsView {
	hosts := slices.Sorted(maps.Keys(creds))
	masked := make([]maskedRegistryCredential, 0, len(hosts))
	for _, host := range hosts {
		c := creds[host]
		masked = append(masked, maskedRegistryCredential{
			Host:      c.Host,
			Username:  c.Username,
			HasToken:  c.Token != "",
			Insecure:  c.Insecure,
			Source:    c.Source,
			UpdatedAt: c.UpdatedAt,
		})
	}
	if ignored == nil {
		ignored = []string{}
	}
	return settingsView{
		Registries:      masked,
		IgnoredServices: ignored,
	}
}

func loadScanCache(call apiCaller) scanCacheDoc {
	var doc scanCacheDoc
	if err := storageGet(call, storageKeyScanCache, &doc); err != nil {
		return scanCacheDoc{Tags: map[string]cachedTagEntry{}, ByCluster: map[string]string{}}
	}
	if doc.Tags == nil {
		doc.Tags = make(map[string]cachedTagEntry)
	}
	if doc.ByCluster == nil {
		doc.ByCluster = make(map[string]string)
	}
	return doc
}

func saveScanCache(call apiCaller, doc scanCacheDoc) error {
	encoded, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	if len(encoded) > maxStorageBytes && len(doc.Tags) > 0 {
		type tagAge struct {
			key       string
			checkedAt string
		}
		ages := make([]tagAge, 0, len(doc.Tags))
		for k, v := range doc.Tags {
			ages = append(ages, tagAge{key: k, checkedAt: v.CheckedAt})
		}
		slices.SortFunc(ages, func(a, b tagAge) int {
			return strings.Compare(a.checkedAt, b.checkedAt)
		})
		for _, a := range ages {
			delete(doc.Tags, a.key)
			encoded, err = json.Marshal(doc)
			if err != nil || len(encoded) <= maxStorageBytes {
				break
			}
		}
	}
	return storageSet(call, storageKeyScanCache, doc)
}

func loadStoredCreds(call apiCaller) storedCredsDoc {
	var doc storedCredsDoc
	if err := storageGet(call, storageKeyRegCreds, &doc); err != nil || doc.Registries == nil {
		return storedCredsDoc{Registries: make(map[string]RegistryCredential)}
	}
	return doc
}

func saveStoredCreds(call apiCaller, doc storedCredsDoc) error {
	return storageSet(call, storageKeyRegCreds, doc)
}

func loadIgnoredServices(call apiCaller) []string {
	var doc ignoredServicesDoc
	if err := storageGet(call, storageKeyIgnored, &doc); err != nil || len(doc.Services) == 0 {
		return []string{}
	}
	return doc.Services
}

func saveIgnoredServices(call apiCaller, list []string) error {
	return storageSet(call, storageKeyIgnored, ignoredServicesDoc{Services: list})
}

func storageGet(call apiCaller, key string, dst any) error {
	raw, err := call(plugin.Request{
		Operation: "storage.get",
		Path:      map[string]string{"key": key},
	})
	if err != nil || raw == nil {
		return err
	}
	return remarshal(raw, dst)
}

func storageSet(call apiCaller, key string, value any) error {
	_, err := call(plugin.Request{
		Operation: "storage.set",
		Path:      map[string]string{"key": key},
		Body:      value,
	})
	return err
}

// --- Swarm Bridge Helpers ---

func fetchSwarmStatus(call apiCaller) (swarmStatusPayload, error) {
	raw, err := call(plugin.Request{Operation: "get-swarm-status"})
	if err != nil {
		return swarmStatusPayload{}, err
	}
	var resp apiResponsePayload[swarmStatusPayload]
	if err := remarshal(raw, &resp); err != nil {
		return swarmStatusPayload{}, fmt.Errorf("decode swarm status: %w", err)
	}
	return resp.Data, nil
}

func fetchAllPages[T any](call apiCaller, operation string) ([]T, error) {
	return fetchAllPagesWithQuery[T](call, operation, nil)
}

func fetchAllPagesWithQuery[T any](call apiCaller, operation string, extraQuery map[string]string) ([]T, error) {
	var all []T
	start := 0
	for page := 0; page < maxPages; page++ {
		query := make(map[string]string, len(extraQuery)+2)
		for k, v := range extraQuery {
			query[k] = v
		}
		query["start"] = strconv.Itoa(start)
		query["limit"] = strconv.Itoa(defaultPageLimit)

		raw, err := call(plugin.Request{
			Operation: operation,
			Query:     query,
		})
		if err != nil {
			return nil, err
		}
		var resp paginatedPayload[T]
		if err := remarshal(raw, &resp); err != nil {
			return nil, fmt.Errorf("decode %s page %d: %w", operation, page, err)
		}
		all = append(all, resp.Data...)
		if !resp.Pagination.HasNextPage || len(resp.Data) == 0 {
			break
		}
		start += len(resp.Data)
		if resp.Pagination.TotalItems > 0 && start >= resp.Pagination.TotalItems {
			break
		}
	}
	return all, nil
}

func remarshal(src any, dst any) error {
	if src == nil {
		return errors.New("empty response body")
	}
	b, err := json.Marshal(src)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, dst)
}

func resolveStackName(svc swarmServicePayload) string {
	if s := strings.TrimSpace(svc.StackName); s != "" {
		return s
	}
	if svc.Labels != nil {
		if s := strings.TrimSpace(svc.Labels["com.docker.stack.namespace"]); s != "" {
			return s
		}
	}
	return ""
}

func shortServiceName(fullName, stackName string) string {
	if stackName != "" {
		if trimmed, ok := strings.CutPrefix(fullName, stackName+"_"); ok && trimmed != "" {
			return trimmed
		}
	}
	return fullName
}

func stringParam(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

func parseBoolParam(v any) bool {
	switch val := v.(type) {
	case bool:
		return val
	case string:
		b, _ := strconv.ParseBool(strings.TrimSpace(val))
		return b
	default:
		return false
	}
}

func parseStringSliceParam(v any) []string {
	switch val := v.(type) {
	case []string:
		return slices.Clone(val)
	case []any:
		out := make([]string, 0, len(val))
		for _, item := range val {
			if s, ok := item.(string); ok && strings.TrimSpace(s) != "" {
				out = append(out, strings.TrimSpace(s))
			}
		}
		return out
	case string:
		if strings.TrimSpace(val) == "" {
			return nil
		}
		return []string{strings.TrimSpace(val)}
	default:
		return nil
	}
}

func compareNatural(a, b string) int {
	al, bl := strings.ToLower(a), strings.ToLower(b)
	i, j := 0, 0
	for i < len(al) && j < len(bl) {
		ca, cb := rune(al[i]), rune(bl[j])
		if unicode.IsDigit(ca) && unicode.IsDigit(cb) {
			i0, j0 := i, j
			for i < len(al) && unicode.IsDigit(rune(al[i])) {
				i++
			}
			for j < len(bl) && unicode.IsDigit(rune(bl[j])) {
				j++
			}
			na, _ := strconv.ParseUint(al[i0:i], 10, 64)
			nb, _ := strconv.ParseUint(bl[j0:j], 10, 64)
			if na < nb {
				return -1
			}
			if na > nb {
				return 1
			}
			continue
		}
		if ca < cb {
			return -1
		}
		if ca > cb {
			return 1
		}
		i++
		j++
	}
	if len(al) < len(bl) {
		return -1
	}
	if len(al) > len(bl) {
		return 1
	}
	return strings.Compare(a, b)
}
