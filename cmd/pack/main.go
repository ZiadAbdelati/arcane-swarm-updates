package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	"go.yaml.in/yaml/v4"

	"getarcane.dev/types/v3/plugin"
)

type (
	registryEntry struct {
		PackageURL string `json:"packageUrl"`
		SHA256     string `json:"sha256"`
		plugin.Package
	}

	registryIndex struct {
		Name    string          `json:"name"`
		Version string          `json:"version"`
		Plugins []registryEntry `json:"plugins"`
	}
)

// pack builds static binaries for each requested target, extracts the exact plugin.Manifest
// via `<host-binary> --manifest`, renders plugin.yaml with go.yaml.in/yaml/v4, validates
// via plugin.Package.Read, and writes the final Arcane v3.5.1 compatible ZIP archive
// (and optional GitHub/Store registry index.json).
func main() {
	var (
		targetsFlag = flag.String("targets", "linux-amd64,linux-arm64", "Comma-separated os-arch targets")
		outFlag     = flag.String("o", "swarm-updates.zip", "Output ZIP path")
		dirFlag     = flag.String("dir", ".", "Plugin source directory")
		indexFlag   = flag.Bool("index", true, "Write registry index.json beside the ZIP archive")
	)
	flag.Parse()

	src, err := filepath.Abs(*dirFlag)
	if err != nil {
		fatalf("resolve source dir: %v", err)
	}

	rawTargets := strings.Split(*targetsFlag, ",")
	targets := make([]string, 0, len(rawTargets))
	for _, t := range rawTargets {
		if trimmed := strings.TrimSpace(t); trimmed != "" {
			targets = append(targets, trimmed)
		}
	}
	slices.Sort(targets)
	targets = slices.Compact(targets)
	if len(targets) == 0 {
		fatalf("at least one target is required")
	}

	host := runtime.GOOS + "-" + runtime.GOARCH
	buildPlatforms := slices.Clone(targets)
	if !slices.Contains(buildPlatforms, host) {
		buildPlatforms = append(buildPlatforms, host)
	}

	work, err := os.MkdirTemp("", "arcane-pack-*")
	if err != nil {
		fatalf("create temp dir: %v", err)
	}
	defer func() { _ = os.RemoveAll(work) }()

	for _, platform := range buildPlatforms {
		goos, goarch, ok := strings.Cut(platform, "-")
		if !ok || !plugin.ValidID.MatchString(platform) {
			fatalf("invalid target %q", platform)
		}
		binPath := filepath.Join(work, "bin", platform)
		cmd := exec.Command("go", "build", "-trimpath", "-buildvcs=false", "-ldflags=-s -w", "-o", binPath, ".")
		cmd.Dir = src
		cmd.Env = append(os.Environ(),
			"GOOS="+goos,
			"GOARCH="+goarch,
			"CGO_ENABLED=0",
			"GOWORK=off",
		)
		if platform == "linux-arm" {
			cmd.Env = append(cmd.Env, "GOARM=7")
		}
		if out, err := cmd.CombinedOutput(); err != nil {
			fatalf("build %s: %v\n%s", platform, err, string(out))
		}
		fmt.Printf("Built static binary: bin/%s\n", platform)
	}

	manifestCmd := exec.Command(filepath.Join(work, "bin", host), "--manifest")
	manifestCmd.Dir = src
	manifestOut, err := manifestCmd.Output()
	if err != nil {
		fatalf("extract manifest: %v", err)
	}

	var spec plugin.Manifest
	if err := json.Unmarshal(manifestOut, &spec); err != nil {
		fatalf("parse manifest JSON: %v", err)
	}
	if !plugin.ValidID.MatchString(spec.ID) || spec.Name == "" || spec.Version == "" || spec.APIVersion != 1 || spec.Backend != "native" {
		fatalf("invalid manifest metadata: %+v", spec)
	}

	pkg := plugin.Package{
		Targets:  targets,
		Manifest: spec,
	}
	yamlBytes, err := yaml.Dump(pkg)
	if err != nil {
		fatalf("marshal plugin.yaml: %v", err)
	}

	// Strict round-trip check matching Arcane v3.5.1's backend/internal/plugin/package.go!
	var verify plugin.Package
	if err := yaml.Load(yamlBytes, &verify, yaml.WithKnownFields()); err != nil {
		fatalf("strict yaml.WithKnownFields verification failed: %v", err)
	}

	files, err := pkg.Read(os.DirFS(src), os.DirFS(work), yamlBytes)
	if err != nil {
		fatalf("validate package assets: %v", err)
	}

	archive, err := files.Archive()
	if err != nil {
		fatalf("create ZIP archive: %v", err)
	}

	outPath := *outFlag
	if !filepath.IsAbs(outPath) {
		outPath = filepath.Join(src, outPath)
	}
	if err := os.WriteFile(outPath, archive, 0o644); err != nil {
		fatalf("write archive: %v", err)
	}

	fmt.Printf("Packaged %s (%d bytes) with targets %v\n", outPath, len(archive), targets)
	fmt.Printf("--- plugin.yaml ---\n%s", bytes.TrimSpace(yamlBytes))
	fmt.Println()

	if *indexFlag {
		sum := sha256.Sum256(archive)
		packageURL := &url.URL{Path: filepath.Base(outPath)}
		registry := registryIndex{
			Name:    spec.Name,
			Version: "1",
			Plugins: []registryEntry{
				{
					PackageURL: packageURL.String(),
					SHA256:     hex.EncodeToString(sum[:]),
					Package:    pkg,
				},
			},
		}
		indexBytes, err := json.MarshalIndent(registry, "", "  ")
		if err != nil {
			fatalf("marshal index.json: %v", err)
		}
		indexBytes = append(indexBytes, '\n')
		indexPath := filepath.Join(filepath.Dir(outPath), "index.json")
		if err := os.WriteFile(indexPath, indexBytes, 0o644); err != nil {
			fatalf("write index.json: %v", err)
		}
		fmt.Printf("Wrote registry index: %s (sha256=%s)\n", indexPath, hex.EncodeToString(sum[:]))
	}
}

func fatalf(format string, args ...any) {
	_, _ = fmt.Fprintf(os.Stderr, "pack error: "+format+"\n", args...)
	os.Exit(1)
}
