package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const (
	// Multi-arch Accept header so OCI registries return the manifest list / image index digest
	// matching Docker Swarm's pinned @sha256:... digest.
	ociAcceptHeader = "application/vnd.oci.image.index.v1+json, " +
		"application/vnd.docker.distribution.manifest.list.v2+json, " +
		"application/vnd.oci.image.manifest.v1+json, " +
		"application/vnd.docker.distribution.manifest.v2+json"

	ociUserAgent          = "arcane-swarm-updates/0.2.3"
	defaultRequestTimeout = 15 * time.Second
	defaultWorkerCount    = 8
	maxManifestBodyBytes  = 4 << 20 // 4 MiB safety cap for GET fallback
)

var (
	// ErrAuthRequired indicates the registry rejected anonymous or supplied credentials (401/403).
	ErrAuthRequired = errors.New("registry authentication required")
	// ErrRateLimited indicates the registry returned HTTP 429 Too Many Requests.
	ErrRateLimited = errors.New("registry rate limit exceeded")
)

type (
	// RegistryCredential holds optional authentication credentials for a registry host.
	RegistryCredential struct {
		Host      string `json:"host"`
		Username  string `json:"username"`
		Token     string `json:"token"`
		Insecure  bool   `json:"insecure,omitempty"`
		Source    string `json:"source,omitempty"` // "storage" or "config"
		UpdatedAt string `json:"updatedAt,omitempty"`
	}

	// DigestResult holds the remote manifest digest returned by an OCI registry.
	DigestResult struct {
		Digest    string `json:"digest"`
		MediaType string `json:"mediaType,omitempty"`
		Error     string `json:"error,omitempty"`
		AuthError bool   `json:"authError,omitempty"`
	}

	// OCIClient queries OCI Distribution v2 registries for remote image manifest digests.
	OCIClient struct {
		HTTPClient     *http.Client
		RequestTimeout time.Duration
		SchemeOverride string // Optional for tests (e.g. "http")
	}

	bearerChallenge struct {
		Scheme  string
		Realm   string
		Service string
		Scope   string
	}
)

func NewOCIClient() *OCIClient {
	return &OCIClient{
		HTTPClient: &http.Client{
			Timeout: defaultRequestTimeout,
			Transport: &http.Transport{
				MaxIdleConns:        32,
				MaxIdleConnsPerHost: 8,
				IdleConnTimeout:     60 * time.Second,
			},
		},
		RequestTimeout: defaultRequestTimeout,
	}
}

// FetchDigest queries the registry for the remote manifest digest of ref.
func (c *OCIClient) FetchDigest(ctx context.Context, ref ImageRef, cred *RegistryCredential) (DigestResult, error) {
	if ref.DigestOnly {
		return DigestResult{Digest: ref.CurrentDigest}, nil
	}
	if ref.Registry == "" || ref.Repository == "" || ref.Tag == "" {
		return DigestResult{}, fmt.Errorf("incomplete image reference: %q", ref.Raw)
	}

	timeout := c.RequestTimeout
	if timeout <= 0 {
		timeout = defaultRequestTimeout
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	scheme := "https"
	if c.SchemeOverride != "" {
		scheme = c.SchemeOverride
	} else if cred != nil && cred.Insecure {
		scheme = "http"
	}

	manifestURL := fmt.Sprintf("%s://%s/v2/%s/manifests/%s",
		scheme,
		ref.Registry,
		escapeRepoPath(ref.Repository),
		url.PathEscape(ref.Tag),
	)

	digest, mediaType, err := c.fetchManifestDigest(reqCtx, manifestURL, cred)
	if err != nil {
		if errors.Is(err, ErrAuthRequired) {
			return DigestResult{AuthError: true, Error: err.Error()}, err
		}
		return DigestResult{Error: err.Error()}, err
	}
	return DigestResult{
		Digest:    strings.ToLower(strings.TrimSpace(digest)),
		MediaType: mediaType,
	}, nil
}

// FetchDigestsBatch concurrently fetches remote digests for a slice of ImageRefs,
// deduplicating identical CanonicalTag references and bounding concurrency.
func (c *OCIClient) FetchDigestsBatch(
	ctx context.Context,
	refs []ImageRef,
	credsByHost map[string]RegistryCredential,
	workers int,
) map[string]DigestResult {
	if workers <= 0 {
		workers = defaultWorkerCount
	}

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

	results := make(map[string]DigestResult, len(unique))
	if len(order) == 0 {
		return results
	}

	if workers > len(order) {
		workers = len(order)
	}

	jobs := make(chan ImageRef, len(order))
	for _, key := range order {
		jobs <- unique[key]
	}
	close(jobs)

	var (
		mu sync.Mutex
		wg sync.WaitGroup
	)
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ref := range jobs {
				var credPtr *RegistryCredential
				if cred, ok := credsByHost[NormalizeRegistryHost(ref.Registry)]; ok {
					cp := cred
					credPtr = &cp
				}
				res, _ := c.FetchDigest(ctx, ref, credPtr)
				mu.Lock()
				results[ref.CanonicalTag] = res
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return results
}

func (c *OCIClient) fetchManifestDigest(ctx context.Context, manifestURL string, cred *RegistryCredential) (string, string, error) {
	// Step 1: Attempt anonymous HEAD (or auth-challenged).
	authHeader := ""
	resp, err := c.doManifestRequest(ctx, http.MethodHead, manifestURL, authHeader)
	if err != nil {
		return "", "", err
	}

	// Step 2: Handle 401 Unauthorized via WWW-Authenticate challenge.
	if resp.StatusCode == http.StatusUnauthorized {
		challenges := resp.Header.Values("Www-Authenticate")
		_ = drainAndClose(resp.Body)

		nextAuth, authErr := c.resolveAuthHeader(ctx, challenges, cred)
		if authErr != nil {
			return "", "", authErr
		}
		authHeader = nextAuth
		resp, err = c.doManifestRequest(ctx, http.MethodHead, manifestURL, authHeader)
		if err != nil {
			return "", "", err
		}
	}

	// Step 3: Evaluate HEAD response.
	if resp.StatusCode == http.StatusOK {
		digest := strings.TrimSpace(resp.Header.Get("Docker-Content-Digest"))
		mediaType := strings.TrimSpace(resp.Header.Get("Content-Type"))
		_ = drainAndClose(resp.Body)
		if digest != "" {
			return digest, mediaType, nil
		}
		// Some registries return 200 to HEAD without Docker-Content-Digest; fall back to GET.
		return c.fetchManifestViaGET(ctx, manifestURL, authHeader)
	}

	status := resp.StatusCode
	_ = drainAndClose(resp.Body)

	switch status {
	case http.StatusUnauthorized, http.StatusForbidden:
		return "", "", fmt.Errorf("%w (HTTP %d)", ErrAuthRequired, status)
	case http.StatusTooManyRequests:
		return "", "", ErrRateLimited
	case http.StatusMethodNotAllowed, http.StatusNotImplemented:
		// Fall back to GET when registry does not support HEAD on manifests.
		return c.fetchManifestViaGET(ctx, manifestURL, authHeader)
	case http.StatusNotFound:
		return "", "", fmt.Errorf("manifest not found (HTTP 404)")
	default:
		return "", "", fmt.Errorf("registry returned HTTP %d", status)
	}
}

func (c *OCIClient) fetchManifestViaGET(ctx context.Context, manifestURL, authHeader string) (string, string, error) {
	resp, err := c.doManifestRequest(ctx, http.MethodGet, manifestURL, authHeader)
	if err != nil {
		return "", "", err
	}
	defer func() { _ = drainAndClose(resp.Body) }()

	switch resp.StatusCode {
	case http.StatusOK:
		mediaType := strings.TrimSpace(resp.Header.Get("Content-Type"))
		if digest := strings.TrimSpace(resp.Header.Get("Docker-Content-Digest")); digest != "" {
			return digest, mediaType, nil
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxManifestBodyBytes+1))
		if readErr != nil {
			return "", "", fmt.Errorf("read manifest body: %w", readErr)
		}
		if len(body) > maxManifestBodyBytes {
			return "", "", fmt.Errorf("manifest body exceeded %d bytes", maxManifestBodyBytes)
		}
		if len(body) == 0 {
			return "", "", fmt.Errorf("registry returned empty manifest without Docker-Content-Digest")
		}
		sum := sha256.Sum256(body)
		return "sha256:" + hex.EncodeToString(sum[:]), mediaType, nil
	case http.StatusUnauthorized, http.StatusForbidden:
		return "", "", fmt.Errorf("%w (HTTP %d)", ErrAuthRequired, resp.StatusCode)
	case http.StatusTooManyRequests:
		return "", "", ErrRateLimited
	case http.StatusNotFound:
		return "", "", fmt.Errorf("manifest not found (HTTP 404)")
	default:
		return "", "", fmt.Errorf("registry returned HTTP %d", resp.StatusCode)
	}
}

func (c *OCIClient) doManifestRequest(ctx context.Context, method, manifestURL, authHeader string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, manifestURL, nil)
	if err != nil {
		return nil, fmt.Errorf("build manifest request: %w", err)
	}
	req.Header.Set("Accept", ociAcceptHeader)
	req.Header.Set("User-Agent", ociUserAgent)
	if authHeader != "" {
		req.Header.Set("Authorization", authHeader)
	}
	httpClient := c.HTTPClient
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("registry request failed: %w", err)
	}
	return resp, nil
}

func (c *OCIClient) resolveAuthHeader(ctx context.Context, wwwAuthHeaders []string, cred *RegistryCredential) (string, error) {
	var challenge *bearerChallenge
	for _, h := range wwwAuthHeaders {
		if parsed, ok := parseWWWAuthenticate(h); ok {
			challenge = &parsed
			break
		}
	}
	if challenge == nil {
		if cred != nil && (cred.Username != "" || cred.Token != "") {
			return basicAuthHeader(cred.Username, cred.Token), nil
		}
		return "", fmt.Errorf("%w: no supported auth challenge", ErrAuthRequired)
	}

	if strings.EqualFold(challenge.Scheme, "Basic") {
		if cred == nil || (cred.Username == "" && cred.Token == "") {
			return "", fmt.Errorf("%w: basic credentials needed", ErrAuthRequired)
		}
		return basicAuthHeader(cred.Username, cred.Token), nil
	}

	if !strings.EqualFold(challenge.Scheme, "Bearer") || challenge.Realm == "" {
		return "", fmt.Errorf("%w: unsupported challenge %q", ErrAuthRequired, challenge.Scheme)
	}

	tokenURL, err := url.Parse(challenge.Realm)
	if err != nil {
		return "", fmt.Errorf("invalid bearer realm %q: %w", challenge.Realm, err)
	}
	q := tokenURL.Query()
	if challenge.Service != "" {
		q.Set("service", challenge.Service)
	}
	if challenge.Scope != "" {
		q.Set("scope", challenge.Scope)
	}
	tokenURL.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, tokenURL.String(), nil)
	if err != nil {
		return "", fmt.Errorf("build token request: %w", err)
	}
	req.Header.Set("User-Agent", ociUserAgent)
	req.Header.Set("Accept", "application/json")
	if cred != nil && (cred.Username != "" || cred.Token != "") {
		req.SetBasicAuth(cred.Username, cred.Token)
	}

	httpClient := c.HTTPClient
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("token request failed: %w", err)
	}
	defer func() { _ = drainAndClose(resp.Body) }()

	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return "", fmt.Errorf("%w (token endpoint HTTP %d)", ErrAuthRequired, resp.StatusCode)
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		return "", ErrRateLimited
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("token endpoint returned HTTP %d", resp.StatusCode)
	}

	var payload struct {
		Token       string `json:"token"`
		AccessToken string `json:"access_token"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&payload); err != nil {
		return "", fmt.Errorf("decode bearer token response: %w", err)
	}
	token := strings.TrimSpace(payload.Token)
	if token == "" {
		token = strings.TrimSpace(payload.AccessToken)
	}
	if token == "" {
		return "", fmt.Errorf("%w: empty token returned", ErrAuthRequired)
	}
	return "Bearer " + token, nil
}

// parseWWWAuthenticate parses RFC 7235 Bearer/Basic WWW-Authenticate headers such as:
// Bearer realm="https://auth.docker.io/token",service="registry.docker.io",scope="repository:library/nginx:pull"
func parseWWWAuthenticate(header string) (bearerChallenge, bool) {
	trimmed := strings.TrimSpace(header)
	if trimmed == "" {
		return bearerChallenge{}, false
	}

	scheme, rest, hasRest := strings.Cut(trimmed, " ")
	scheme = strings.TrimSpace(scheme)
	if !strings.EqualFold(scheme, "Bearer") && !strings.EqualFold(scheme, "Basic") {
		return bearerChallenge{}, false
	}
	ch := bearerChallenge{Scheme: scheme}
	if !hasRest {
		return ch, true
	}

	// Parse comma-separated key="value" or key=value parameters, respecting quotes.
	i := 0
	n := len(rest)
	for i < n {
		for i < n && (rest[i] == ' ' || rest[i] == ',' || rest[i] == '\t') {
			i++
		}
		if i >= n {
			break
		}
		keyStart := i
		for i < n && rest[i] != '=' && rest[i] != ',' && rest[i] != ' ' {
			i++
		}
		key := strings.ToLower(strings.TrimSpace(rest[keyStart:i]))
		for i < n && rest[i] == ' ' {
			i++
		}
		if i >= n || rest[i] != '=' {
			for i < n && rest[i] != ',' {
				i++
			}
			continue
		}
		i++ // skip '='
		for i < n && rest[i] == ' ' {
			i++
		}
		var val strings.Builder
		if i < n && rest[i] == '"' {
			i++ // skip opening quote
			for i < n && rest[i] != '"' {
				if rest[i] == '\\' && i+1 < n {
					i++
				}
				val.WriteByte(rest[i])
				i++
			}
			if i < n && rest[i] == '"' {
				i++
			}
		} else {
			valStart := i
			for i < n && rest[i] != ',' {
				i++
			}
			val.WriteString(strings.TrimSpace(rest[valStart:i]))
		}
		switch key {
		case "realm":
			ch.Realm = val.String()
		case "service":
			ch.Service = val.String()
		case "scope":
			ch.Scope = val.String()
		}
	}

	return ch, true
}

func basicAuthHeader(username, password string) string {
	req := &http.Request{Header: make(http.Header)}
	req.SetBasicAuth(username, password)
	return req.Header.Get("Authorization")
}

func escapeRepoPath(repo string) string {
	parts := strings.Split(repo, "/")
	for i, p := range parts {
		parts[i] = url.PathEscape(p)
	}
	return strings.Join(parts, "/")
}

func drainAndClose(body io.ReadCloser) error {
	if body == nil {
		return nil
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(body, 64<<10))
	return body.Close()
}
