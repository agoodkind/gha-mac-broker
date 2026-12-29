package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	return path
}

func TestLoadDefaults(t *testing.T) {
	path := writeConfig(
		t,
		`
[app]
app_id = "12345"
private_key_path = "/tmp/key.pem"

[tart]
`,
	)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.ListenAddr != "[::1]:8080" {
		t.Errorf("default listen addr = %q", cfg.ListenAddr)
	}

	if cfg.RunnerCount != 3 {
		t.Errorf("default runner count = %d", cfg.RunnerCount)
	}

	if cfg.JobsPerVM != 1 {
		t.Errorf("default jobs per VM = %d", cfg.JobsPerVM)
	}

	if cfg.HostedMacOSConcurrencyLimit != 5 {
		t.Errorf(
			"default hosted macOS concurrency limit = %d, want 5",
			cfg.HostedMacOSConcurrencyLimit,
		)
	}

	// MaxIdle and MaxAge are honored verbatim, so an unset value stays zero and
	// disables that recycle trigger rather than defaulting.
	if time.Duration(cfg.MaxIdle) != 0 {
		t.Errorf("unset max idle = %s, want 0 (disabled)", time.Duration(cfg.MaxIdle))
	}

	if time.Duration(cfg.MaxAge) != 0 {
		t.Errorf("unset max age = %s, want 0 (disabled)", time.Duration(cfg.MaxAge))
	}

	if cfg.Tart.WarmBudget != 2 {
		t.Errorf("default warm budget = %d", cfg.Tart.WarmBudget)
	}

	if cfg.Tart.GoldenBudget != 3 {
		t.Errorf("default golden budget = %d", cfg.Tart.GoldenBudget)
	}

	if cfg.Tart.Binary != "tart" {
		t.Errorf("default tart binary = %q", cfg.Tart.Binary)
	}

	if cfg.Tart.FastPull == nil {
		t.Fatal("default fast pull should be set")
	}

	if !*cfg.Tart.FastPull {
		t.Error("default fast pull should be true")
	}

	wantFastPullDir := filepath.Join(os.TempDir(), "gha-mac-broker-fastpull-blobs")
	if cfg.Tart.FastPullDir != wantFastPullDir {
		t.Errorf("default fast pull dir = %q, want %q", cfg.Tart.FastPullDir, wantFastPullDir)
	}

	wantCacheDir := filepath.Join(os.TempDir(), "gha-mac-broker-pool-cache")
	if home, err := os.UserHomeDir(); err == nil {
		wantCacheDir = filepath.Join(home, "pool-cache")
	}

	if cfg.Tart.CacheDir != wantCacheDir {
		t.Errorf("default cache dir = %q, want %q", cfg.Tart.CacheDir, wantCacheDir)
	}

	if cfg.Maintenance.Command != "" {
		t.Errorf("default maintenance command = %q, want empty", cfg.Maintenance.Command)
	}

	if cfg.Maintenance.IntervalSeconds != 3600 {
		t.Errorf("default maintenance interval = %d, want 3600", cfg.Maintenance.IntervalSeconds)
	}

	image, ok := cfg.ResolveImage("", "")
	if !ok {
		t.Fatal("empty request should resolve to default base image")
	}

	if image != DefaultBaseImage {
		t.Errorf("default image = %q, want %q", image, DefaultBaseImage)
	}

	image, ok = cfg.ResolveImage("tahoe", "26.5")
	if !ok {
		t.Fatal("default mapping should resolve tahoe + 26.5")
	}

	if image != DefaultBaseImage {
		t.Errorf("mapped image = %q, want %q", image, DefaultBaseImage)
	}
}

func TestLoadIgnoresLegacyAllowedReposKey(t *testing.T) {
	path := writeConfig(
		t,
		`
allowed_repos = ["agoodkind/lmd"]

[app]
app_id = "12345"
private_key_path = "/tmp/key.pem"

[tart]
`,
	)

	if _, err := Load(path); err != nil {
		t.Fatalf("Load with legacy allowed_repos key: %v", err)
	}
}

func TestLoadMaintenanceConfig(t *testing.T) {
	path := writeConfig(
		t,
		`
allowed_repos = ["agoodkind/lmd"]

[app]
app_id = "12345"
private_key_path = "/tmp/key.pem"

[maintenance]
command = "printf hello"
interval_seconds = 900

[tart]
`,
	)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.Maintenance.Command != "printf hello" {
		t.Errorf("maintenance command = %q, want %q", cfg.Maintenance.Command, "printf hello")
	}

	if cfg.Maintenance.IntervalSeconds != 900 {
		t.Errorf("maintenance interval = %d, want 900", cfg.Maintenance.IntervalSeconds)
	}
}

func TestLoadRunnerPoolSettings(t *testing.T) {
	path := writeConfig(
		t,
		`
runner_count = 5
jobs_per_vm = 2
max_idle = "45m"
max_age = "6h"
max_bind = "90m"
pickup_timeout = "7m"
stall_timeout = "11m"
stall_reap = true

[app]
app_id = "12345"
private_key_path = "/tmp/key.pem"

[tart]
warm_budget = 7
`,
	)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.RunnerCount != 5 {
		t.Fatalf("runner count = %d, want 5", cfg.RunnerCount)
	}

	if cfg.JobsPerVM != 2 {
		t.Fatalf("jobs per VM = %d, want 2", cfg.JobsPerVM)
	}

	if time.Duration(cfg.MaxIdle) != 45*time.Minute {
		t.Fatalf("max idle = %s, want 45m0s", time.Duration(cfg.MaxIdle))
	}

	if time.Duration(cfg.MaxAge) != 6*time.Hour {
		t.Fatalf("max age = %s, want 6h0m0s", time.Duration(cfg.MaxAge))
	}

	if time.Duration(cfg.MaxBind) != 90*time.Minute {
		t.Fatalf("max bind = %s, want 1h30m0s", time.Duration(cfg.MaxBind))
	}

	if time.Duration(cfg.PickupTimeout) != 7*time.Minute {
		t.Fatalf("pickup timeout = %s, want 7m0s", time.Duration(cfg.PickupTimeout))
	}

	if time.Duration(cfg.StallTimeout) != 11*time.Minute {
		t.Fatalf("stall timeout = %s, want 11m0s", time.Duration(cfg.StallTimeout))
	}

	if !cfg.StallReap {
		t.Fatal("stall reap = false, want true")
	}

	if cfg.Tart.WarmBudget != 7 {
		t.Fatalf("warm budget = %d, want back-compat parse value 7", cfg.Tart.WarmBudget)
	}
}

func TestResolveImageUsesConfiguredMappings(t *testing.T) {
	path := writeConfig(
		t,
		`
[app]
app_id = "12345"
private_key_path = "/tmp/key.pem"

[tart]
base_image = "ghcr.io/cirruslabs/macos-tahoe-xcode:26.5"
warm_budget = 4
golden_budget = 5

[[tart.images]]
macos = "ventura"
xcode = "15.4"
tag = "ghcr.io/cirruslabs/macos-ventura-xcode:15.4"
`,
	)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	image, ok := cfg.ResolveImage("VENTURA", "15.4")
	if !ok {
		t.Fatal("configured mapping should resolve case-insensitively")
	}

	if image != "ghcr.io/cirruslabs/macos-ventura-xcode:15.4" {
		t.Fatalf("image = %q", image)
	}

	if _, ok := cfg.ResolveImage("ventura", "16.0"); ok {
		t.Fatal("unmapped declared pair should not resolve")
	}
}

func TestResolveImageRejectsUnsafeConfiguredTag(t *testing.T) {
	cfg := &Config{
		ListenAddr: "[::1]:8080",
		App: AppConfig{
			AppID:             "1",
			PrivateKeyPath:    "/tmp/key.pem",
			WebhookSecretPath: "",
			CapacityTokenPath: "",
			WebhookCIDRsPath:  "",
		},
		Tart: TartConfig{
			Binary:       "tart",
			GoldenImage:  "",
			BaseImage:    DefaultBaseImage,
			WarmBudget:   2,
			GoldenBudget: 3,
			Images: []ImageMapping{
				{MacOS: "tahoe", Xcode: "raw", Tag: "docker.io/library/alpine:latest"},
			},
			VMNamePrefix: "gha-runner",
			CacheDir:     "",
			FastPull:     nil,
			FastPullDir:  "",
		},
		Labels: []string{"self-hosted"},
	}
	if _, ok := cfg.ResolveImage("tahoe", "raw"); ok {
		t.Fatal("unsafe mapped tag should not resolve")
	}
}

func TestLoadMissingRequired(t *testing.T) {
	path := writeConfig(
		t,
		`
[app]
app_id = "12345"
`,
	)
	_, err := Load(path)
	if err == nil {
		t.Fatal("expected error for missing required fields")
	}
}

func TestLoadRejectsJobsPerVMLessThanOne(t *testing.T) {
	path := writeConfig(
		t,
		`
runner_count = 1
jobs_per_vm = -1

[app]
app_id = "12345"
private_key_path = "/tmp/key.pem"

[tart]
`,
	)
	_, err := Load(path)
	if err == nil {
		t.Fatal("expected error for jobs_per_vm less than 1")
	}

	if !strings.Contains(err.Error(), "jobs_per_vm must be at least 1") {
		t.Errorf("error = %q, want jobs_per_vm validation", err.Error())
	}
}

func TestNegativeHostedMacOSConcurrencyLimitIsAcceptedAsDisableSentinel(t *testing.T) {
	cfg := &Config{
		ListenAddr:                  "[::1]:8080",
		RunnerCount:                 1,
		JobsPerVM:                   1,
		HostedMacOSConcurrencyLimit: -1,
		App: AppConfig{
			AppID:          "12345",
			PrivateKeyPath: "/tmp/key.pem",
		},
		Tart: TartConfig{
			Binary:    "tart",
			BaseImage: DefaultBaseImage,
		},
	}
	// A negative limit is the disable sentinel: validate accepts it and applyDefaults
	// leaves it unchanged (only an explicit zero is defaulted), so it reaches the
	// server's limit <= 0 branch that keeps hosted_free always true.
	if err := cfg.validate(); err != nil {
		t.Fatalf(
			"negative hosted_macos_concurrency_limit should be accepted as a disable sentinel, got %v",
			err,
		)
	}

	cfg.applyDefaults()
	if cfg.HostedMacOSConcurrencyLimit != -1 {
		t.Errorf(
			"applyDefaults changed negative limit to %d, want it left as -1",
			cfg.HostedMacOSConcurrencyLimit,
		)
	}
}

func TestLoadRejectsFastPullDirInsideCacheDir(t *testing.T) {
	path := writeConfig(
		t,
		`
[app]
app_id = "12345"
private_key_path = "/tmp/key.pem"

[tart]
cache_dir = "/tmp/pool-cache"
fast_pull_dir = "/tmp/pool-cache/fastpull-blobs"
`,
	)
	_, err := Load(path)
	if err == nil {
		t.Fatal("expected error for fast_pull_dir inside cache_dir")
	}

	if !strings.Contains(err.Error(), "must not be inside") {
		t.Errorf("error = %q, want it to mention the containment violation", err.Error())
	}
}

func TestLoadRejectsNegativeStallTimeout(t *testing.T) {
	path := writeConfig(
		t,
		`
stall_timeout = "-1m"

[app]
app_id = "12345"
private_key_path = "/tmp/key.pem"

[tart]
`,
	)
	_, err := Load(path)
	if err == nil {
		t.Fatal("expected error for negative stall timeout")
	}

	if !strings.Contains(err.Error(), "stall_timeout must not be negative") {
		t.Errorf("error = %q, want stall_timeout validation", err.Error())
	}
}

func TestLoadMetricsDefaults(t *testing.T) {
	path := writeConfig(
		t,
		`
[app]
app_id = "12345"
private_key_path = "/tmp/key.pem"

[tart]
`,
	)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if time.Duration(cfg.Metrics.Interval) != 60*time.Second {
		t.Errorf("default metrics interval = %s, want 60s", time.Duration(cfg.Metrics.Interval))
	}

	if wantDiskPath := DefaultDiskPath(); cfg.Metrics.DiskPath != wantDiskPath {
		t.Errorf("default metrics disk_path = %q, want %q", cfg.Metrics.DiskPath, wantDiskPath)
	}

	if cfg.Metrics.Enabled == nil {
		t.Fatal("default metrics enabled should be set")
	}

	if !*cfg.Metrics.Enabled {
		t.Error("default metrics enabled should be true")
	}
}

func TestLoadMetricsConfig(t *testing.T) {
	path := writeConfig(
		t,
		`
[app]
app_id = "12345"
private_key_path = "/tmp/key.pem"

[metrics]
enabled = false
interval = "30s"
disk_path = "/data"

[tart]
`,
	)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if time.Duration(cfg.Metrics.Interval) != 30*time.Second {
		t.Errorf("metrics interval = %s, want 30s", time.Duration(cfg.Metrics.Interval))
	}

	if cfg.Metrics.DiskPath != "/data" {
		t.Errorf("metrics disk_path = %q, want /data", cfg.Metrics.DiskPath)
	}

	if cfg.Metrics.Enabled == nil {
		t.Fatal("metrics enabled should be set")
	}

	if *cfg.Metrics.Enabled {
		t.Error("metrics enabled should be false")
	}
}

func TestLoadRejectsNegativeMetricsInterval(t *testing.T) {
	path := writeConfig(
		t,
		`
[app]
app_id = "12345"
private_key_path = "/tmp/key.pem"

[metrics]
interval = "-1m"

[tart]
`,
	)
	_, err := Load(path)
	if err == nil {
		t.Fatal("expected error for negative metrics interval")
	}

	if !strings.Contains(err.Error(), "metrics.interval must not be negative") {
		t.Errorf("error = %q, want metrics.interval validation", err.Error())
	}
}

func TestLoadCASDefaults(t *testing.T) {
	path := writeConfig(
		t,
		`
[app]
app_id = "12345"
private_key_path = "/tmp/key.pem"

[tart]
`,
	)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.CAS.Enabled == nil {
		t.Fatal("default cas enabled should be set")
	}

	if !*cfg.CAS.Enabled {
		t.Error("default cas enabled should be true")
	}

	if cfg.CAS.ListenAddr != "" {
		t.Errorf("default cas listen_addr = %q, want empty", cfg.CAS.ListenAddr)
	}

	wantCASDir := filepath.Join(os.TempDir(), "gha-mac-broker-cas")
	if home, err := os.UserHomeDir(); err == nil {
		wantCASDir = filepath.Join(home, "Library", "Caches", "gha-mac-broker", "cas")
	}

	if cfg.CAS.Dir != wantCASDir {
		t.Errorf("default cas dir = %q, want %q", cfg.CAS.Dir, wantCASDir)
	}

	if cfg.CAS.MaxBytes != defaultCASMaxBytes {
		t.Errorf("default cas max_bytes = %d, want %d", cfg.CAS.MaxBytes, defaultCASMaxBytes)
	}

	if time.Duration(cfg.CAS.EvictionInterval) != defaultCASEvictionInterval {
		t.Errorf(
			"default cas eviction_interval = %s, want %s",
			time.Duration(cfg.CAS.EvictionInterval),
			defaultCASEvictionInterval,
		)
	}
}

func TestLoadCASConfig(t *testing.T) {
	path := writeConfig(
		t,
		`
[app]
app_id = "12345"
private_key_path = "/tmp/key.pem"

[tart]
cache_dir = "/tmp/pool-cache"

[cas]
enabled = false
listen_addr = ":8081"
dir = "/tmp/custom-cas"
max_bytes = -1
eviction_interval = "5m"
`,
	)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.CAS.Enabled == nil {
		t.Fatal("cas enabled should be set")
	}

	if *cfg.CAS.Enabled {
		t.Error("cas enabled should be false")
	}

	if cfg.CAS.ListenAddr != ":8081" {
		t.Errorf("cas listen_addr = %q, want :8081", cfg.CAS.ListenAddr)
	}

	if cfg.CAS.Dir != "/tmp/custom-cas" {
		t.Errorf("cas dir = %q, want /tmp/custom-cas", cfg.CAS.Dir)
	}

	if cfg.CAS.MaxBytes != -1 {
		t.Errorf("cas max_bytes = %d, want -1", cfg.CAS.MaxBytes)
	}

	if time.Duration(cfg.CAS.EvictionInterval) != 5*time.Minute {
		t.Errorf("cas eviction_interval = %s, want 5m0s", time.Duration(cfg.CAS.EvictionInterval))
	}
}

func TestLoadRejectsNegativeCASEvictionInterval(t *testing.T) {
	path := writeConfig(
		t,
		`
[app]
app_id = "12345"
private_key_path = "/tmp/key.pem"

[cas]
eviction_interval = "-1m"

[tart]
`,
	)
	_, err := Load(path)
	if err == nil {
		t.Fatal("expected error for negative cas eviction_interval")
	}

	if !strings.Contains(err.Error(), "cas.eviction_interval must not be negative") {
		t.Errorf("error = %q, want cas.eviction_interval validation", err.Error())
	}
}

func TestLoadRejectsCASDirInsideCacheDir(t *testing.T) {
	testCases := []struct {
		name   string
		casDir string
	}{
		{name: "nested subdir", casDir: "/tmp/pool-cache/cas"},
		{name: "identical dir", casDir: "/tmp/pool-cache"},
		{name: "dot-laden nested path", casDir: "/tmp/pool-cache/sub/../cas"},
	}

	for _, testCase := range testCases {
		t.Run(
			testCase.name,
			func(t *testing.T) {
				path := writeConfig(
					t,
					`
[app]
app_id = "12345"
private_key_path = "/tmp/key.pem"

[tart]
cache_dir = "/tmp/pool-cache"

[cas]
dir = "`+testCase.casDir+`"
`,
				)
				_, err := Load(path)
				if err == nil {
					t.Fatalf("expected error for cas.dir %q inside tart.cache_dir", testCase.casDir)
				}

				if !strings.Contains(err.Error(), "cas.dir") ||
					!strings.Contains(err.Error(), "must not be inside") {
					t.Errorf("error = %q, want cas.dir containment validation", err.Error())
				}
			},
		)
	}
}
