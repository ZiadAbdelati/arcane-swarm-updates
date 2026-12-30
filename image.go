package main

import (
	"fmt"
	"strings"
)

const (
	dockerHubRegistry = "registry-1.docker.io"
	defaultTag        = "latest"
)

// ImageRef represents a parsed and normalized Docker/OCI image reference.
type ImageRef struct {
	Raw           string `json:"raw"`
	Registry      string `json:"registry"`      // Normalized registry host (e.g. "registry-1.docker.io", "ghcr.io")
	Repository    string `json:"repository"`    // Normalized repo path (e.g. "library/nginx", "vaultwarden/server")
	Tag           string `json:"tag"`           // Tag name (e.g. "latest", "v3.5.1"), empty when DigestOnly is true
	CurrentDigest string `json:"currentDigest"` // Pinned digest from @sha256:... if present
	CanonicalTag  string `json:"canonicalTag"`  // "<registry>/<repository>:<tag>" (empty when DigestOnly)
	DisplayName   string `json:"displayName"`   // Friendly image:tag without @sha256:...
	DigestOnly    bool   `json:"digestOnly"`    // True when image was specified as repo@sha256:... with no tag
}

// ParseImageRef parses a Swarm ContainerSpec.Image string into a normalized ImageRef.
//
// Examples:
//   - "couchdb:latest" -> registry-1.docker.io / library/couchdb : latest
//   - "vaultwarden/server:latest@sha256:abc..." -> registry-1.docker.io / vaultwarden/server : latest (digest sha256:abc...)
//   - "nginx" -> registry-1.docker.io / library/nginx : latest
//   - "ghcr.io/getarcaneapp/arcane:v3.5.1@sha256:..." -> ghcr.io / getarcaneapp/arcane : v3.5.1
//   - "localhost:5000/my/app:dev" -> localhost:5000 / my/app : dev
func ParseImageRef(raw string) (ImageRef, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ImageRef{}, fmt.Errorf("empty image reference")
	}

	ref := ImageRef{Raw: trimmed}
	withoutDigest := trimmed
	if namePart, digestPart, hasDigest := strings.Cut(trimmed, "@"); hasDigest {
		withoutDigest = strings.TrimSpace(namePart)
		ref.CurrentDigest = strings.ToLower(strings.TrimSpace(digestPart))
	}
	if withoutDigest == "" {
		return ImageRef{}, fmt.Errorf("invalid image reference %q", raw)
	}

	// Split registry host vs path.
	registry := dockerHubRegistry
	repoAndTag := withoutDigest
	if firstSlash := strings.IndexByte(withoutDigest, '/'); firstSlash != -1 {
		firstSeg := withoutDigest[:firstSlash]
		if isRegistryHost(firstSeg) {
			registry = NormalizeRegistryHost(firstSeg)
			repoAndTag = withoutDigest[firstSlash+1:]
		}
	}

	if repoAndTag == "" {
		return ImageRef{}, fmt.Errorf("missing repository in image reference %q", raw)
	}

	// Split tag from repository. Look for ':' after the last '/'.
	lastSlash := strings.LastIndexByte(repoAndTag, '/')
	lastColon := strings.LastIndexByte(repoAndTag, ':')
	var repo, tag string
	if lastColon > lastSlash {
		repo = repoAndTag[:lastColon]
		tag = repoAndTag[lastColon+1:]
	} else {
		repo = repoAndTag
	}

	repo = strings.Trim(repo, "/")
	if repo == "" {
		return ImageRef{}, fmt.Errorf("missing repository in image reference %q", raw)
	}

	// Docker Hub official images live under library/<name>.
	if registry == dockerHubRegistry && !strings.Contains(repo, "/") {
		repo = "library/" + repo
	}

	if tag == "" {
		if ref.CurrentDigest != "" {
			// Specified purely as image@sha256:... without any tag.
			ref.DigestOnly = true
		} else {
			tag = defaultTag
		}
	}

	ref.Registry = registry
	ref.Repository = repo
	ref.Tag = tag
	if !ref.DigestOnly {
		ref.CanonicalTag = fmt.Sprintf("%s/%s:%s", registry, repo, tag)
	}
	ref.DisplayName = formatDisplayImage(registry, repo, tag, ref.DigestOnly)
	return ref, nil
}

// NormalizeRegistryHost normalizes registry host strings (strips scheme/paths, lowercases,
// and maps Docker Hub aliases to registry-1.docker.io).
func NormalizeRegistryHost(host string) string {
	h := strings.TrimSpace(strings.ToLower(host))
	h = strings.TrimPrefix(h, "https://")
	h = strings.TrimPrefix(h, "http://")
	if slash := strings.IndexByte(h, '/'); slash != -1 {
		h = h[:slash]
	}
	h = strings.TrimSpace(h)
	switch h {
	case "", "docker.io", "index.docker.io", "registry.hub.docker.com", "hub.docker.com", "registry-1.docker.io":
		return dockerHubRegistry
	default:
		return h
	}
}

// DisplayRegistryHost returns a concise user-facing registry label.
func DisplayRegistryHost(registry string) string {
	if NormalizeRegistryHost(registry) == dockerHubRegistry {
		return "docker.io"
	}
	return registry
}

func isRegistryHost(segment string) bool {
	return segment == "localhost" || strings.Contains(segment, ".") || strings.Contains(segment, ":")
}

func formatDisplayImage(registry, repo, tag string, digestOnly bool) string {
	shortRepo := repo
	if registry == dockerHubRegistry {
		shortRepo = strings.TrimPrefix(repo, "library/")
	}
	var base string
	if registry == dockerHubRegistry {
		base = shortRepo
	} else {
		base = registry + "/" + shortRepo
	}
	if digestOnly || tag == "" {
		return base
	}
	return base + ":" + tag
}

// ShortDigest returns a compact display form like "sha256:a1b2c3d4e5f6".
func ShortDigest(digest string) string {
	d := strings.TrimSpace(digest)
	if d == "" {
		return ""
	}
	algo, hash, ok := strings.Cut(d, ":")
	if !ok {
		if len(d) > 12 {
			return d[:12]
		}
		return d
	}
	if len(hash) > 12 {
		return algo + ":" + hash[:12]
	}
	return d
}
