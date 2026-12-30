package main

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.yaml.in/yaml/v4"

	"getarcane.dev/types/v3/plugin"
)

func TestParseImageRefNormalization(t *testing.T) {
	tests := []struct {
		raw          string
		registry     string
		repo         string
		tag          string
		digest       string
		canonicalTag string
		digestOnly   bool
	}{
		{
			raw:          "couchdb:latest",
			registry:     "registry-1.docker.io",
			repo:         "library/couchdb",
			tag:          "latest",
			canonicalTag: "registry-1.docker.io/library/couchdb:latest",
		},
		{
			raw:          "nginx",
			registry:     "registry-1.docker.io",
			repo:         "library/nginx",
			tag:          "latest",
			canonicalTag: "registry-1.docker.io/library/nginx:latest",
		},
		{
			raw:          "vaultwarden/server:latest@sha256:abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789",
			registry:     "registry-1.docker.io",
			repo:         "vaultwarden/server",
			tag:          "latest",
			digest:       "sha256:abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789",
			canonicalTag: "registry-1.docker.io/vaultwarden/server:latest",
		},
		{
			raw:          "docker.io/library/alpine:3.20",
			registry:     "registry-1.docker.io",
			repo:         "library/alpine",
			tag:          "3.20",
			canonicalTag: "registry-1.docker.io/library/alpine:3.20",
		},
		{
			raw:          "index.docker.io/postgres:16",
			registry:     "registry-1.docker.io",
			repo:         "library/postgres",
			tag:          "16",
			canonicalTag: "registry-1.docker.io/library/postgres:16",
		},
		{
			raw:          "ghcr.io/getarcaneapp/arcane:v3.5.1@sha256:1111111111111111111111111111111111111111111111111111111111111111",
			registry:     "ghcr.io",
			repo:         "getarcaneapp/arcane",
			tag:          "v3.5.1",
			digest:       "sha256:1111111111111111111111111111111111111111111111111111111111111111",
			canonicalTag: "ghcr.io/getarcaneapp/arcane:v3.5.1",
		},
		{
			raw:          "lscr.io/linuxserver/mariadb:latest",
			registry:     "lscr.io",
			repo:         "linuxserver/mariadb",
			tag:          "latest",
			canonicalTag: "lscr.io/linuxserver/mariadb:latest",
		},
		{
			raw:          "quay.io/prometheus/node-exporter:v1.8.2",
			registry:     "quay.io",
			repo:         "prometheus/node-exporter",
			tag:          "v1.8.2",
			canonicalTag: "quay.io/prometheus/node-exporter:v1.8.2",
		},
		{
			raw:          "gcr.io/google-containers/pause:3.2",
			registry:     "gcr.io",
			repo:         "google-containers/pause",
			tag:          "3.2",
			canonicalTag: "gcr.io/google-containers/pause:3.2",
		},
		{
			raw:          "registry.k8s.io/coredns/coredns:v1.11.1",
			registry:     "registry.k8s.io",
			repo:         "coredns/coredns",
			tag:          "v1.11.1",
			canonicalTag: "registry.k8s.io/coredns/coredns:v1.11.1",
		},
		{
			raw:          "localhost:5000/team/app:dev@sha256:2222222222222222222222222222222222222222222222222222222222222222",
			registry:     "localhost:5000",
			repo:         "team/app",
			tag:          "dev",
			digest:       "sha256:2222222222222222222222222222222222222222222222222222222222222222",
			canonicalTag: "localhost:5000/team/app:dev",
		},
		{
			raw:        "nginx@sha256:3333333333333333333333333333333333333333333333333333333333333333",
			registry:   "registry-1.docker.io",
			repo:       "library/nginx",
			tag:        "",
			digest:     "sha256:3333333333333333333333333333333333333333333333333333333333333333",
			digestOnly: true,
		},
	}

	for _, tc := range tests {
		got, err := ParseImageRef(tc.raw)
		if err != nil {
			t.Fatalf("ParseImageRef(%q) unexpected error: %v", tc.raw, err)
		}
		if got.Registry != tc.registry || got.Repository != tc.repo || got.Tag != tc.tag ||
			got.CurrentDigest != tc.digest || got.CanonicalTag != tc.canonicalTag || got.DigestOnly != tc.digestOnly {
			t.Errorf("ParseImageRef(%q) = %+v, want registry=%q repo=%q tag=%q digest=%q canonical=%q digestOnly=%v",
				tc.raw, got, tc.registry, tc.repo, tc.tag, tc.digest, tc.canonicalTag, tc.digestOnly)
		}
	}

	if _, err := ParseImageRef("   "); err == nil {
		t.Fatal("expected error for empty image ref")
	}
}

func TestArcaneCheckImagesPrimaryAndOCIFallback(t *testing.T) {
	const (
		ghOldDigest      = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
		ghNewDigest      = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
		overrideDigest   = "sha256:3333333333333333333333333333333333333333333333333333333333333333"
		fallbackDigest   = "sha256:4444444444444444444444444444444444444444444444444444444444444444"
	)

	var ociCalledRefs []string
	origFetcher := ociFetcher
	defer func() { ociFetcher = origFetcher }()
	ociFetcher = recordingFetcher{
		onFetch: func(refs []ImageRef) {
			for _, r := range refs {
				ociCalledRefs = append(ociCalledRefs, r.CanonicalTag)
			}
		},
		results: map[string]DigestResult{
			"custom.local:5000/org/override:v1": {Digest: overrideDigest},
			"quay.io/org/fallback:latest":       {Digest: fallbackDigest},
		},
	}

	var receivedBatchRefs []string
	kv := map[string]any{
		storageKeyRegCreds: storedCredsDoc{
			Registries: map[string]RegistryCredential{
				"custom.local:5000": {Host: "custom.local:5000", Username: "bot", Token: "tok", Insecure: true},
			},
		},
	}

	mockCall := func(req plugin.Request) (any, error) {
		switch req.Operation {
		case "storage.get":
			return kv[req.Path["key"]], nil
		case "storage.set":
			kv[req.Path["key"]] = req.Body
			return nil, nil
		case "get-swarm-status":
			return map[string]any{"success": true, "data": map[string]any{"enabled": true, "clusterId": "c1"}}, nil
		case "list-swarm-services":
			return map[string]any{
				"success": true,
				"data": []map[string]any{
					// Private GHCR image resolved via Arcane's saved Container Registries even with UpdateType="not_pulled"!
					{"id": "s-gh", "name": "apps_omnisearch", "stackName": "apps", "image": "ghcr.io/ziadabdelati/omnisearch:latest@" + ghOldDigest, "mode": "replicated", "replicas": 1, "runningReplicas": 1},
					// Explicit override registry host -> bypasses check-images and uses oci.go with override credential
					{"id": "s-ov", "name": "apps_override", "stackName": "apps", "image": "custom.local:5000/org/override:v1@" + overrideDigest, "mode": "replicated", "replicas": 1, "runningReplicas": 1},
					// Arcane check-images returns an error for this one -> seamlessly falls back to oci.go
					{"id": "s-fb", "name": "apps_fallback", "stackName": "apps", "image": "quay.io/org/fallback:latest@" + fallbackDigest, "mode": "replicated", "replicas": 1, "runningReplicas": 1},
				},
				"pagination": map[string]any{"hasNextPage": false, "totalItems": 3},
			}, nil
		case "check-images":
			if req.Query["action"] != "batch" {
				t.Fatalf("expected action=batch, got %q", req.Query["action"])
			}
			bodyMap := req.Body.(map[string]any)
			receivedBatchRefs = bodyMap["imageRefs"].([]string)
			for _, ref := range receivedBatchRefs {
				if strings.Contains(ref, "@sha256:") {
					t.Fatalf("check-images MUST receive tag-only ref without @sha256:, got %q", ref)
				}
			}
			return map[string]any{
				"success": true,
				"data": map[string]any{
					"ghcr.io/ziadabdelati/omnisearch:latest": map[string]any{
						"updateType":     "not_pulled",
						"latestDigest":   ghNewDigest,
						"usedCredential": true,
						"authMethod":     "credential",
						"authUsername":   "ZiadAbdelati",
						"authRegistry":   "ghcr.io",
					},
					"quay.io/org/fallback:latest": map[string]any{
						"error": "temporary timeout",
					},
				},
			}, nil
		case "check-image-update":
			return map[string]any{
				"success": true,
				"data": map[string]any{
					"error": "temporary timeout",
				},
			}, nil
		default:
			return nil, fmt.Errorf("unexpected op %s", req.Operation)
		}
	}

	resp, err := runCheck(context.Background(), mockCall, nil, nil, nodeDigestMap{})
	if err != nil {
		t.Fatalf("runCheck failed: %v", err)
	}

	// Verify check-images received ONLY non-override refs (tag-only, no @sha256:).
	slices.Sort(receivedBatchRefs)
	wantBatch := []string{"ghcr.io/ziadabdelati/omnisearch:latest", "quay.io/org/fallback:latest"}
	if !slices.Equal(receivedBatchRefs, wantBatch) {
		t.Fatalf("check-images refs = %v, want %v", receivedBatchRefs, wantBatch)
	}

	// Verify oci.go was called ONLY for the override host + the single failed Arcane entry (NOT for GHCR!).
	slices.Sort(ociCalledRefs)
	wantOCI := []string{"custom.local:5000/org/override:v1", "quay.io/org/fallback:latest"}
	if !slices.Equal(ociCalledRefs, wantOCI) {
		t.Fatalf("oci fallback refs = %v, want %v", ociCalledRefs, wantOCI)
	}

	byID := map[string]serviceUpdateItem{}
	for _, s := range resp.Services {
		byID[s.ID] = s
	}

	if s := byID["s-gh"]; s.Status != statusUpdateAvailable || s.LatestDigest != ghNewDigest || s.Resolver != resolverArcane || s.AuthUsername != "ZiadAbdelati" || !s.UsedCredential {
		t.Fatalf("s-gh = %+v, want update_available via arcane credential", s)
	}
	if s := byID["s-ov"]; s.Status != statusUpToDate || s.Resolver != resolverOCI {
		t.Fatalf("s-ov = %+v, want up_to_date via oci override", s)
	}
	if s := byID["s-fb"]; s.Status != statusUpToDate || s.Resolver != resolverOCI {
		t.Fatalf("s-fb = %+v, want up_to_date via oci fallback", s)
	}
}

func TestArcaneCheckImages403FallsBackToOCIClient(t *testing.T) {
	const digest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

	origFetcher := ociFetcher
	defer func() { ociFetcher = origFetcher }()
	ociFetcher = fakeFetcher{
		results: map[string]DigestResult{
			"registry-1.docker.io/library/nginx:latest": {Digest: digest},
		},
	}

	mockCall := func(req plugin.Request) (any, error) {
		switch req.Operation {
		case "storage.get", "storage.set":
			return nil, nil
		case "get-swarm-status":
			return map[string]any{"success": true, "data": map[string]any{"enabled": true, "clusterId": "c1"}}, nil
		case "list-swarm-services":
			return map[string]any{
				"success":    true,
				"data":       []map[string]any{{"id": "s1", "name": "web", "image": "nginx:latest@" + digest, "mode": "replicated", "replicas": 1, "runningReplicas": 1}},
				"pagination": map[string]any{"hasNextPage": false, "totalItems": 1},
			}, nil
		case "check-images":
			return nil, errors.New("check-images: HTTP 403")
		default:
			return nil, fmt.Errorf("unexpected op %s", req.Operation)
		}
	}

	resp, err := runCheck(context.Background(), mockCall, nil, nil, nodeDigestMap{})
	if err != nil {
		t.Fatalf("runCheck failed: %v", err)
	}
	if len(resp.Services) != 1 || resp.Services[0].Status != statusUpToDate || resp.Services[0].Resolver != resolverOCI {
		t.Fatalf("expected seamless fallback to oci on check-images 403, got %+v", resp.Services)
	}
}

func TestScheduledBatchSingleCallAndSingleRefArcaneRetry(t *testing.T) {
	const (
		okDigest      = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		privateDigest = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	)

	origFetcher := ociFetcher
	defer func() { ociFetcher = origFetcher }()
	ociCalled := false
	ociFetcher = recordingFetcher{
		onFetch: func(refs []ImageRef) { ociCalled = true },
	}

	// Build 40 unique services (exceeding old batch size 25) including a private GHCR image
	// that transiently fails in check-images and must be retried via check-image-update.
	svcs := make([]map[string]any, 0, 40)
	for i := 0; i < 39; i++ {
		svcs = append(svcs, map[string]any{
			"id":              fmt.Sprintf("s-%02d", i),
			"name":            fmt.Sprintf("stack_svc%02d", i),
			"stackName":       "stack",
			"image":           fmt.Sprintf("ghcr.io/org/app%02d:latest@%s", i, okDigest),
			"mode":            "replicated",
			"replicas":        1,
			"runningReplicas": 1,
		})
	}
	svcs = append(svcs, map[string]any{
		"id":              "s-priv",
		"name":            "services_homepage",
		"stackName":       "services",
		"image":           "ghcr.io/ziadabdelati/homepage-ha:latest@" + privateDigest,
		"mode":            "replicated",
		"replicas":        1,
		"runningReplicas": 1,
	})

	batchCalls := 0
	singleRetryRefs := []string{}
	mockCall := func(req plugin.Request) (any, error) {
		switch req.Operation {
		case "storage.get", "storage.set":
			return nil, nil
		case "get-swarm-status":
			return map[string]any{"success": true, "data": map[string]any{"enabled": true, "clusterId": "c1"}}, nil
		case "list-swarm-services":
			return map[string]any{"success": true, "data": svcs, "pagination": map[string]any{"hasNextPage": false, "totalItems": 40}}, nil
		case "check-images":
			batchCalls++
			refs := req.Body.(map[string]any)["imageRefs"].([]string)
			data := make(map[string]any, len(refs))
			for _, r := range refs {
				if r == "ghcr.io/ziadabdelati/homepage-ha:latest" {
					data[r] = map[string]any{"error": "toomanyrequests: retry-after: 343µs"}
				} else {
					data[r] = map[string]any{"updateType": "not_pulled", "latestDigest": okDigest}
				}
			}
			return map[string]any{"success": true, "data": data}, nil
		case "check-image-update":
			q := req.Query["imageRef"]
			singleRetryRefs = append(singleRetryRefs, q)
			return map[string]any{
				"success": true,
				"data": map[string]any{
					"updateType":     "not_pulled",
					"latestDigest":   privateDigest,
					"usedCredential": true,
					"authUsername":   "ZiadAbdelati",
				},
			}, nil
		default:
			return nil, fmt.Errorf("unexpected op %s", req.Operation)
		}
	}

	resp, err := runCheck(context.Background(), mockCall, nil, nil, nodeDigestMap{})
	if err != nil {
		t.Fatalf("runCheck failed: %v", err)
	}
	if batchCalls != 1 {
		t.Fatalf("expected 40 images to be sent in 1 check-images batch call, got %d", batchCalls)
	}
	if !slices.Equal(singleRetryRefs, []string{"ghcr.io/ziadabdelati/homepage-ha:latest"}) {
		t.Fatalf("expected single Arcane retry for private image, got %v", singleRetryRefs)
	}
	if ociCalled {
		t.Fatalf("expected zero anonymous oci.go fallback calls when Arcane single-ref retry succeeds")
	}
	for _, s := range resp.Services {
		if s.ID == "s-priv" && (s.Status != statusUpToDate || s.Resolver != resolverArcane || s.AuthUsername != "ZiadAbdelati") {
			t.Fatalf("private service not resolved via Arcane retry: %+v", s)
		}
	}
}

func TestOCIClientBearerAnonymousAndAuthenticated(t *testing.T) {
	const (
		publicDigest  = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		privateDigest = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
		validUser     = "octocat"
		validPass     = "ghp_secret_test_token"
	)

	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/token":
			scope := r.URL.Query().Get("scope")
			if strings.Contains(scope, "private/app") {
				expected := "Basic " + base64.StdEncoding.EncodeToString([]byte(validUser+":"+validPass))
				if r.Header.Get("Authorization") != expected {
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]string{"access_token": "priv-tok"})
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]string{"token": "anon-tok"})
			return

		case "/v2/public/app/manifests/latest":
			accept := r.Header.Get("Accept")
			if !strings.Contains(accept, "application/vnd.oci.image.index.v1+json") ||
				!strings.Contains(accept, "application/vnd.docker.distribution.manifest.list.v2+json") {
				t.Errorf("missing multi-arch Accept header: %q", accept)
			}
			if r.Header.Get("Authorization") != "Bearer anon-tok" {
				w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer realm="%s/token",service="test.registry",scope="repository:public/app:pull"`, srvURL))
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			w.Header().Set("Docker-Content-Digest", publicDigest)
			w.Header().Set("Content-Type", "application/vnd.oci.image.index.v1+json")
			w.WriteHeader(http.StatusOK)
			return

		case "/v2/private/app/manifests/v1":
			if r.Header.Get("Authorization") != "Bearer priv-tok" {
				w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer realm="%s/token",service="test.registry",scope="repository:private/app:pull"`, srvURL))
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			w.Header().Set("Docker-Content-Digest", privateDigest)
			w.Header().Set("Content-Type", "application/vnd.docker.distribution.manifest.list.v2+json")
			w.WriteHeader(http.StatusOK)
			return

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL
	host := strings.TrimPrefix(srv.URL, "http://")

	client := &OCIClient{HTTPClient: srv.Client(), SchemeOverride: "http", RequestTimeout: 5 * time.Second}

	pubRef, err := ParseImageRef(host + "/public/app:latest")
	if err != nil {
		t.Fatal(err)
	}
	res, err := client.FetchDigest(context.Background(), pubRef, nil)
	if err != nil {
		t.Fatalf("public FetchDigest error: %v", err)
	}
	if res.Digest != publicDigest {
		t.Fatalf("got digest %q, want %q", res.Digest, publicDigest)
	}

	privRef, err := ParseImageRef(host + "/private/app:v1")
	if err != nil {
		t.Fatal(err)
	}
	res, err = client.FetchDigest(context.Background(), privRef, nil)
	if err == nil || !res.AuthError {
		t.Fatalf("expected AuthError without creds, got res=%+v err=%v", res, err)
	}

	res, err = client.FetchDigest(context.Background(), privRef, &RegistryCredential{
		Host:     host,
		Username: validUser,
		Token:    validPass,
	})
	if err != nil {
		t.Fatalf("private FetchDigest with creds error: %v", err)
	}
	if res.Digest != privateDigest {
		t.Fatalf("got digest %q, want %q", res.Digest, privateDigest)
	}
}

func TestOCIClientHEADToGETFallbackAndDeduplication(t *testing.T) {
	manifestBody := []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[]}`)
	bodySum := sha256.Sum256(manifestBody)
	expectedBodyDigest := "sha256:" + hex.EncodeToString(bodySum[:])
	headerDigest := "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"

	var head405Hits atomic.Int32
	var noHeaderHits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/team/head405/manifests/latest":
			head405Hits.Add(1)
			if r.Method == http.MethodHead {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			w.Header().Set("Docker-Content-Digest", headerDigest)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(manifestBody)

		case "/v2/team/noheader/manifests/latest":
			noHeaderHits.Add(1)
			if r.Method == http.MethodHead {
				w.WriteHeader(http.StatusOK)
				return
			}
			w.Header().Set("Content-Type", "application/vnd.oci.image.index.v1+json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(manifestBody)

		case "/v2/team/ratelimited/manifests/latest":
			w.WriteHeader(http.StatusTooManyRequests)

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	host := strings.TrimPrefix(srv.URL, "http://")

	client := &OCIClient{HTTPClient: srv.Client(), SchemeOverride: "http", RequestTimeout: 5 * time.Second}

	ref1, _ := ParseImageRef(host + "/team/head405:latest")
	ref1Dup, _ := ParseImageRef(host + "/team/head405:latest@sha256:0000")
	ref2, _ := ParseImageRef(host + "/team/noheader:latest")
	ref3, _ := ParseImageRef(host + "/team/ratelimited:latest")

	batch := client.FetchDigestsBatch(context.Background(), []ImageRef{ref1, ref1Dup, ref2, ref3}, nil, 4)

	if batch[ref1.CanonicalTag].Digest != headerDigest {
		t.Fatalf("head405 digest = %q, want %q", batch[ref1.CanonicalTag].Digest, headerDigest)
	}
	if head405Hits.Load() != 2 {
		t.Fatalf("expected 2 requests for deduplicated head405 ref, got %d", head405Hits.Load())
	}

	if batch[ref2.CanonicalTag].Digest != expectedBodyDigest {
		t.Fatalf("noheader digest = %q, want %q", batch[ref2.CanonicalTag].Digest, expectedBodyDigest)
	}
	if noHeaderHits.Load() != 2 {
		t.Fatalf("expected 2 requests (HEAD+GET) for noheader ref, got %d", noHeaderHits.Load())
	}

	if !strings.Contains(batch[ref3.CanonicalTag].Error, "rate limit") {
		t.Fatalf("expected rate limit error, got %+v", batch[ref3.CanonicalTag])
	}
}

func TestUnpinnedFallbackViaContainerImageAndTaskDigests(t *testing.T) {
	const (
		mariaDigest     = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
		vaultOldDigest  = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
		vaultNewDigest  = "sha256:3333333333333333333333333333333333333333333333333333333333333333"
		alpineDigest    = "sha256:4444444444444444444444444444444444444444444444444444444444444444"
		workerCtrDigest = "sha256:5555555555555555555555555555555555555555555555555555555555555555"
	)

	kv := map[string]any{}
	mockCall := func(req plugin.Request) (any, error) {
		switch req.Operation {
		case "storage.get":
			return kv[req.Path["key"]], nil
		case "storage.set":
			kv[req.Path["key"]] = req.Body
			return nil, nil
		case "get-swarm-status":
			return map[string]any{
				"success": true,
				"data":    map[string]any{"enabled": true, "clusterId": "cluster-1", "managerNodeId": "node-1"},
			}, nil
		case "check-images":
			return map[string]any{
				"success": true,
				"data": map[string]any{
					"lscr.io/linuxserver/mariadb:latest":  map[string]any{"updateType": "not_pulled", "latestDigest": mariaDigest},
					"vaultwarden/server:latest":           map[string]any{"updateType": "not_pulled", "latestDigest": vaultNewDigest},
					"alpine:3.20":                         map[string]any{"updateType": "not_pulled", "latestDigest": alpineDigest},
					"ghcr.io/org/worker-app:latest":       map[string]any{"updateType": "not_pulled", "latestDigest": workerCtrDigest},
					"ghcr.io/org/truly-unpinned:latest":   map[string]any{"updateType": "not_pulled", "latestDigest": "sha256:6666"},
				},
			}, nil
		case "list-swarm-services":
			return map[string]any{
				"success": true,
				"data": []map[string]any{
					{"id": "svc-maria", "name": "db_mariadb", "stackName": "db", "image": "lscr.io/linuxserver/mariadb:latest", "mode": "replicated", "replicas": 1, "runningReplicas": 1},
					{"id": "svc-vault", "name": "sec_vaultwarden", "stackName": "sec", "image": "vaultwarden/server:latest", "mode": "replicated", "replicas": 1, "runningReplicas": 1},
					{"id": "svc-alpine", "name": "tools_alpine", "stackName": "tools", "image": "alpine:3.20", "mode": "replicated", "replicas": 1, "runningReplicas": 1},
					{"id": "svc-worker", "name": "apps_worker", "stackName": "apps", "image": "ghcr.io/org/worker-app:latest", "mode": "replicated", "replicas": 1, "runningReplicas": 1},
					{"id": "svc-none", "name": "misc_unpinned", "stackName": "misc", "image": "ghcr.io/org/truly-unpinned:latest", "mode": "replicated", "replicas": 0, "runningReplicas": 0},
				},
				"pagination": map[string]any{"hasNextPage": false, "totalItems": 5},
			}, nil
		case "list-swarm-tasks":
			return map[string]any{
				"success": true,
				"data": []map[string]any{
					{
						"id": "t-vault", "serviceId": "svc-vault", "serviceName": "sec_vaultwarden",
						"image": "vaultwarden/server:latest@" + vaultOldDigest, "currentState": "running", "updatedAt": "2026-12-30T01:00:00Z",
					},
				},
				"pagination": map[string]any{"hasNextPage": false, "totalItems": 1},
			}, nil
		case "list-containers":
			return map[string]any{
				"success": true,
				"data": []map[string]any{
					{
						"id": "ctr-maria", "image": "lscr.io/linuxserver/mariadb:latest", "imageId": "sha256:img-maria",
						"state": "running", "created": 1700000000,
						"labels": map[string]string{
							"com.docker.swarm.service.id":   "svc-maria",
							"com.docker.swarm.service.name": "db_mariadb",
						},
					},
				},
				"pagination": map[string]any{"hasNextPage": false, "totalItems": 1},
			}, nil
		case "list-images":
			return map[string]any{
				"success": true,
				"data": []map[string]any{
					{
						"id":          "sha256:img-maria",
						"repoTags":    []string{"lscr.io/linuxserver/mariadb:latest"},
						"repoDigests": []string{"lscr.io/linuxserver/mariadb@" + mariaDigest},
					},
					{
						"id":          "sha256:img-alpine",
						"repoTags":    []string{"alpine:3.20"},
						"repoDigests": []string{"alpine@" + alpineDigest},
					},
				},
				"pagination": map[string]any{"hasNextPage": false, "totalItems": 2},
			}, nil
		default:
			return nil, fmt.Errorf("unexpected op %s", req.Operation)
		}
	}

	external := nodeDigestMap{
		ByServiceID: map[string]string{"svc-worker": workerCtrDigest},
	}

	resp, err := runCheck(context.Background(), mockCall, nil, nil, external)
	if err != nil {
		t.Fatalf("runCheck failed: %v", err)
	}

	byID := map[string]serviceUpdateItem{}
	for _, s := range resp.Services {
		byID[s.ID] = s
	}

	if s := byID["svc-maria"]; s.Status != statusUpToDate || s.DigestSource != digestSourceContainer || s.CurrentDigest != mariaDigest || !s.SpecUnpinned {
		t.Errorf("svc-maria = %+v, want up_to_date via container", s)
	}
	if s := byID["svc-vault"]; s.Status != statusUpdateAvailable || s.DigestSource != digestSourceTask || s.CurrentDigest != vaultOldDigest {
		t.Errorf("svc-vault = %+v, want update_available via task", s)
	}
	if s := byID["svc-alpine"]; s.Status != statusUpToDate || s.DigestSource != digestSourceImage || s.CurrentDigest != alpineDigest {
		t.Errorf("svc-alpine = %+v, want up_to_date via image", s)
	}
	if s := byID["svc-worker"]; s.Status != statusUpToDate || s.DigestSource != digestSourceContainer || s.CurrentDigest != workerCtrDigest {
		t.Errorf("svc-worker = %+v, want up_to_date via external container digest", s)
	}
	if s := byID["svc-none"]; s.Status != statusUnpinned || s.CurrentDigest != "" {
		t.Errorf("svc-none = %+v, want unpinned", s)
	}
	if resp.Summary.UpToDate != 3 || resp.Summary.UpdatesAvailable != 1 || resp.Summary.Unpinned != 1 {
		t.Errorf("unexpected summary: %+v", resp.Summary)
	}
}

func TestSafeUpdateOrderingAndForceUpdateRefresh(t *testing.T) {
	const (
		oldDigest = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
		newDigest = "sha256:9999999999999999999999999999999999999999999999999999999999999999"
	)

	serviceImages := map[string]string{
		"s-arcane": "ghcr.io/getarcaneapp/arcane:v3.5.1@" + oldDigest,
		"s-agent":  "ghcr.io/getarcaneapp/agent:v3.5.1@" + oldDigest,
		"s-web":    "nginx:latest@" + oldDigest,
		"s-redis":  "redis:7@" + oldDigest,
	}

	var updateOrder []string
	kv := map[string]any{}

	mockCall := func(req plugin.Request) (any, error) {
		switch req.Operation {
		case "storage.get":
			return kv[req.Path["key"]], nil
		case "storage.set":
			kv[req.Path["key"]] = req.Body
			return nil, nil
		case "get-swarm-status":
			return map[string]any{"success": true, "data": map[string]any{"enabled": true, "clusterId": "c1"}}, nil
		case "check-images":
			return map[string]any{
				"success": true,
				"data": map[string]any{
					"ghcr.io/getarcaneapp/arcane:v3.5.1": map[string]any{"latestDigest": newDigest},
					"ghcr.io/getarcaneapp/agent:v3.5.1":  map[string]any{"latestDigest": newDigest},
					"nginx:latest":                       map[string]any{"latestDigest": newDigest},
					"redis:7":                            map[string]any{"latestDigest": newDigest},
				},
			}, nil
		case "list-swarm-services":
			return map[string]any{
				"success": true,
				"data": []map[string]any{
					{"id": "s-arcane", "name": "arcane_arcane", "stackName": "arcane", "image": serviceImages["s-arcane"], "mode": "replicated", "replicas": 1, "runningReplicas": 1},
					{"id": "s-agent", "name": "arcane_agent", "stackName": "arcane", "image": serviceImages["s-agent"], "mode": "global", "replicas": 3, "runningReplicas": 3},
					{"id": "s-web", "name": "apps_web", "stackName": "apps", "image": serviceImages["s-web"], "mode": "replicated", "replicas": 2, "runningReplicas": 2},
					{"id": "s-redis", "name": "infra_redis", "stackName": "infra", "image": serviceImages["s-redis"], "mode": "replicated", "replicas": 1, "runningReplicas": 1},
				},
				"pagination": map[string]any{"hasNextPage": false, "totalItems": 4},
			}, nil
		case "swarm-service-action":
			if req.Query["action"] != "force-update" {
				t.Fatalf("expected action=force-update, got %q", req.Query["action"])
			}
			id := req.Path["serviceId"]
			updateOrder = append(updateOrder, id)
			base, _, _ := strings.Cut(serviceImages[id], "@")
			serviceImages[id] = base + "@" + newDigest
			return map[string]any{"success": true, "data": map[string]any{"warnings": []string{}}}, nil
		default:
			return nil, fmt.Errorf("unexpected op %s", req.Operation)
		}
	}

	resp, err := runForceUpdates(context.Background(), mockCall, nil, []string{"s-arcane", "s-agent", "s-redis", "s-web"}, nodeDigestMap{})
	if err != nil {
		t.Fatalf("runForceUpdates failed: %v", err)
	}

	wantOrder := []string{"s-web", "s-redis", "s-agent", "s-arcane"}
	if !slices.Equal(updateOrder, wantOrder) {
		t.Fatalf("update order = %v, want %v", updateOrder, wantOrder)
	}

	if resp.Snapshot.Summary.UpToDate != 4 || resp.Snapshot.Summary.UpdatesAvailable != 0 {
		t.Fatalf("expected all 4 services up_to_date after force update, got %+v", resp.Snapshot.Summary)
	}
	for _, r := range resp.Results {
		if !r.Success || r.NewDigest != newDigest {
			t.Errorf("unexpected action result: %+v", r)
		}
	}
}

func TestSettingsStorageAndCredentialMasking(t *testing.T) {
	const secretToken = "ghp_NEVER_ECHO_THIS_SECRET_12345"
	const configToken = "dckr_pat_CONFIG_SECRET_99999"

	kv := map[string]any{}
	mockCall := func(req plugin.Request) (any, error) {
		switch req.Operation {
		case "storage.get":
			return kv[req.Path["key"]], nil
		case "storage.set":
			kv[req.Path["key"]] = req.Body
			return nil, nil
		default:
			return nil, fmt.Errorf("unexpected op %s", req.Operation)
		}
	}

	cfg := map[string]any{
		"registries": []map[string]any{
			{"host": "docker.io", "username": "hubuser", "token": configToken},
		},
	}

	view, err := applySettingsAction(mockCall, cfg, "upsert-registry", map[string]any{
		"host":     "https://GHCR.IO/",
		"username": "ziad",
		"token":    secretToken,
	})
	if err != nil {
		t.Fatalf("upsert-registry failed: %v", err)
	}

	viewJSON, _ := json.Marshal(view)
	if strings.Contains(string(viewJSON), secretToken) || strings.Contains(string(viewJSON), configToken) {
		t.Fatalf("SECRET TOKEN LEAKED in settings view: %s", string(viewJSON))
	}
	if len(view.Registries) != 2 {
		t.Fatalf("expected 2 registries, got %+v", view.Registries)
	}

	_, err = applySettingsAction(mockCall, cfg, "upsert-registry", map[string]any{
		"host":      "ghcr.io",
		"username":  "ziad-updated",
		"token":     "",
		"keepToken": true,
	})
	if err != nil {
		t.Fatalf("keepToken edit failed: %v", err)
	}
	stored := loadStoredCreds(mockCall)
	if stored.Registries["ghcr.io"].Token != secretToken || stored.Registries["ghcr.io"].Username != "ziad-updated" {
		t.Fatalf("expected preserved token & updated username, got %+v", stored.Registries["ghcr.io"])
	}

	view, err = applySettingsAction(mockCall, cfg, "toggle-ignore", map[string]any{
		"serviceName": "infra_legacy",
		"ignored":     true,
	})
	if err != nil {
		t.Fatalf("toggle-ignore failed: %v", err)
	}
	if !slices.Equal(view.IgnoredServices, []string{"infra_legacy"}) {
		t.Fatalf("unexpected ignoredServices: %v", view.IgnoredServices)
	}

	view, err = applySettingsAction(mockCall, cfg, "delete-registry", map[string]any{
		"host": "ghcr.io",
	})
	if err != nil {
		t.Fatalf("delete-registry failed: %v", err)
	}
	if len(view.Registries) != 1 || view.Registries[0].Host != dockerHubRegistry {
		t.Fatalf("expected only config docker.io registry remaining, got %+v", view.Registries)
	}
}

func TestScanCacheEvictsToStayUnderKVLimit(t *testing.T) {
	var savedBytes int
	mockCall := func(req plugin.Request) (any, error) {
		if req.Operation == "storage.set" {
			b, err := json.Marshal(req.Body)
			if err != nil {
				return nil, err
			}
			savedBytes = len(b)
		}
		return nil, nil
	}

	cache := scanCacheDoc{
		LastCheckedAt: "2026-12-30T00:00:00Z",
		Tags:          make(map[string]cachedTagEntry),
	}
	for i := 0; i < 600; i++ {
		cache.Tags[fmt.Sprintf("ghcr.io/organization/very-long-service-repository-name-%04d:latest", i)] = cachedTagEntry{
			LatestDigest: "sha256:abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789",
			MediaType:    "application/vnd.oci.image.index.v1+json",
			CheckedAt:    fmt.Sprintf("2026-12-%02dT00:00:00Z", (i%28)+1),
		}
	}

	if err := saveScanCache(mockCall, cache); err != nil {
		t.Fatalf("saveScanCache failed: %v", err)
	}
	if savedBytes == 0 || savedBytes > maxStorageBytes {
		t.Fatalf("expected saved scan cache size <= %d bytes, got %d", maxStorageBytes, savedBytes)
	}
}

func TestManifestAndStrictYAMLValidation(t *testing.T) {
	tmp := t.TempDir()
	bin := filepath.Join(tmp, "swarm-updates")
	build := exec.Command("go", "build", "-o", bin, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build failed: %v\n%s", err, string(out))
	}

	out, err := exec.Command(bin, "--manifest").Output()
	if err != nil {
		t.Fatalf("--manifest failed: %v", err)
	}

	var m plugin.Manifest
	if err := json.Unmarshal(out, &m); err != nil {
		t.Fatalf("decode manifest JSON: %v", err)
	}
	if m.ID != pluginID || m.Name != pluginName || m.Version != "0.2.3" || m.APIVersion != 1 || m.Backend != "native" {
		t.Fatalf("unexpected manifest identity: %+v", m)
	}
	if m.Hooks["ui.sidebar"] != pluginName || m.Hooks["ui.dashboard.widget"] != pluginName {
		t.Fatalf("missing expected UI hooks: %+v", m.Hooks)
	}
	if m.Hooks["schedule.hook0"] != defaultScheduleCron {
		t.Fatalf("expected schedule.hook0=%q, got %+v", defaultScheduleCron, m.Hooks)
	}
	if m.HookOptions["schedule.hook0"].TimeoutSeconds != 180 {
		t.Fatalf("expected 180s timeout for schedule hook, got %+v", m.HookOptions)
	}
	wantPerms := []string{
		"swarm:read",
		"swarm-services:list",
		"swarm-services:update",
		"containers:list",
		"images:list",
		"image-updates:check",
	}
	if !slices.Equal(m.Permissions, wantPerms) {
		t.Fatalf("permissions = %v, want %v", m.Permissions, wantPerms)
	}

	pkg := plugin.Package{Targets: []string{"linux-amd64", "linux-arm64"}, Manifest: m}
	yamlBytes, err := yaml.Dump(pkg)
	if err != nil {
		t.Fatalf("yaml.Dump failed: %v", err)
	}
	var roundTrip plugin.Package
	if err := yaml.Load(yamlBytes, &roundTrip, yaml.WithKnownFields()); err != nil {
		t.Fatalf("strict yaml.WithKnownFields failed: %v", err)
	}
	if _, err := os.Stat("dist/index.html"); err != nil {
		t.Fatalf("expected dist/index.html to exist: %v", err)
	}
}

type fakeFetcher struct {
	results map[string]DigestResult
}

func (f fakeFetcher) FetchDigestsBatch(_ context.Context, refs []ImageRef, _ map[string]RegistryCredential, _ int) map[string]DigestResult {
	out := make(map[string]DigestResult, len(refs))
	for _, r := range refs {
		if res, ok := f.results[r.CanonicalTag]; ok {
			out[r.CanonicalTag] = res
		} else {
			out[r.CanonicalTag] = DigestResult{Error: "not mocked"}
		}
	}
	return out
}

type recordingFetcher struct {
	onFetch func([]ImageRef)
	results map[string]DigestResult
}

func (f recordingFetcher) FetchDigestsBatch(_ context.Context, refs []ImageRef, _ map[string]RegistryCredential, _ int) map[string]DigestResult {
	if f.onFetch != nil {
		f.onFetch(refs)
	}
	out := make(map[string]DigestResult, len(refs))
	for _, r := range refs {
		if res, ok := f.results[r.CanonicalTag]; ok {
			out[r.CanonicalTag] = res
		} else {
			out[r.CanonicalTag] = DigestResult{Error: "not mocked"}
		}
	}
	return out
}
