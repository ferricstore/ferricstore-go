package ferricstore

import (
	"os"
	"strings"
	"testing"
)

const pinnedFerricStore2Version = "v0.2.15"

func TestEnsureFerricStore2ScriptPinsVersionAndChecksums(t *testing.T) {
	const path = "scripts/ensure-ferricstore2.sh"
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode()&0o111 == 0 {
		t.Fatalf("%s must be executable", path)
	}
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	contents := string(body)
	for _, required := range []string{
		"set -euo pipefail",
		`version="` + pinnedFerricStore2Version + `"`,
		"FERRICSTORE_BINARY",
		"37864f9cf8dec43e931d04624c9edc54a7e101d4903fa6eb7cfab01432f4b28d",
		"73c6ad5743bb9d234676bb400e32ca4fb057ee30ae1a4fdafb022389b0da961e",
		"7caf21a2be2e09e9835d9aafe0f8ec8573987328b1c97f9ad93987b098742f6f",
		"2576d1b453067dd47c78660c6e69a24f8ba109789d875fabe064433bf86aa061",
		"SHA-256 mismatch",
	} {
		if !strings.Contains(contents, required) {
			t.Fatalf("%s must contain %q", path, required)
		}
	}
}

func TestIntegrationScriptsUseFerricStore2WithoutDocker(t *testing.T) {
	if _, err := os.Stat("docker-compose.yml"); !os.IsNotExist(err) {
		t.Fatal("legacy Elixir docker-compose.yml must be removed")
	}
	for _, path := range []string{
		"scripts/integration.sh",
		"scripts/integration-security.sh",
		"scripts/integration-cluster.sh",
		"scripts/integration-http-tls.sh",
	} {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode()&0o111 == 0 {
			t.Fatalf("%s must be executable", path)
		}
		body, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		contents := string(body)
		for _, required := range []string{
			"set -euo pipefail",
			"./scripts/ensure-ferricstore2.sh",
			"tail -n 200",
		} {
			if !strings.Contains(contents, required) {
				t.Fatalf("%s must contain %q", path, required)
			}
		}
		for _, forbidden := range []string{"docker", "quay.io/ferricstore", "ghcr.io/ferricstore"} {
			if strings.Contains(strings.ToLower(contents), forbidden) {
				t.Fatalf("%s must not reference legacy %q", path, forbidden)
			}
		}
	}
}

func TestIntegrationCommandCoverageFailsClosed(t *testing.T) {
	for _, path := range []string{"scripts/integration.sh", "scripts/integration-http-tls.sh"} {
		body, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(body), "FERRICSTORE_STRICT_COMMAND_COVERAGE=1") {
			t.Fatalf("%s must reject skipped command coverage", path)
		}
	}
}

func TestSecurityIntegrationTLSPermissionsAndRestartOrder(t *testing.T) {
	body, err := os.ReadFile("scripts/integration-security.sh")
	if err != nil {
		t.Fatal(err)
	}
	contents := string(body)
	for _, required := range []string{
		`chmod 0700 "$cert_dir"`,
		`chmod 0600 "$cert_dir/ca-key.pem" "$cert_dir/client-key.pem" "$cert_dir/server-key.pem"`,
		`chmod 0644 "$cert_dir/ca-cert.pem" "$cert_dir/server-cert.pem" "$cert_dir/client-cert.pem"`,
		`rm -f "$cert_dir/ca-key.pem"`,
		"--protected-mode true",
		"--require-tls true",
		"--tls-ca-cert-file",
	} {
		if !strings.Contains(contents, required) {
			t.Fatalf("security integration must contain %q", required)
		}
	}
	if strings.Contains(contents, `chmod 0644 "$cert_dir"/*.pem`) {
		t.Fatal("security integration must not make private keys world-readable")
	}
	stop := strings.Index(contents, `stop_process "$bootstrap_pid"`)
	restart := strings.Index(contents, `--require-tls true`)
	if stop < 0 || restart < 0 || stop > restart {
		t.Fatal("security integration must gracefully stop bootstrap before reusing its durable data directory")
	}
}

func TestSecurityIntegrationGrantsNativeBootstrapAndQueryPermissions(t *testing.T) {
	body, err := os.ReadFile("integration_security_test.go")
	if err != nil {
		t.Fatal(err)
	}
	contents := string(body)
	for _, command := range []string{"SHARDS", "FLOW.GET", "FLOW.QUERY", "FLOW.QUERY.EXPLAIN"} {
		if !strings.Contains(contents, `"+`+command+`"`) {
			t.Fatalf("query ACL fixture must grant %s", command)
		}
	}
}

func TestCIUsesFerricStore2IntegrationRunners(t *testing.T) {
	body, err := os.ReadFile(".github/workflows/test.yml")
	if err != nil {
		t.Fatal(err)
	}
	contents := string(body)
	for _, required := range []string{
		"./scripts/integration.sh",
		"./scripts/integration-security.sh",
		"./scripts/integration-cluster.sh",
		"./scripts/integration-http-tls.sh",
		"./scripts/fuzz-smoke.sh",
		"./scripts/stress.sh",
		"./scripts/api-compat.sh",
	} {
		if !strings.Contains(contents, required) {
			t.Fatalf("CI must enforce %q", required)
		}
	}
	for _, forbidden := range []string{
		"docker compose",
		"quay.io/ferricstore",
		"ghcr.io/ferricstore",
		"compatibility_floor",
		"integration-docker.sh",
	} {
		if strings.Contains(contents, forbidden) {
			t.Fatalf("CI must not reference legacy %q", forbidden)
		}
	}
}

func TestHardeningScriptsExistAndAreStrict(t *testing.T) {
	for _, path := range []string{"scripts/api-compat.sh", "scripts/fuzz-smoke.sh", "scripts/stress.sh"} {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode()&0o111 == 0 {
			t.Fatalf("%s must be executable", path)
		}
		body, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(body), "set -euo pipefail") {
			t.Fatalf("%s must fail closed", path)
		}
	}
}

func TestReleaseWorkflowCannotBypassProductionGates(t *testing.T) {
	body, err := os.ReadFile(".github/workflows/release.yml")
	if err != nil {
		t.Fatal(err)
	}
	contents := string(body)
	for _, required := range []string{
		"go vet ./...",
		"go test -race ./...",
		"./scripts/api-compat.sh",
		"./scripts/fuzz-smoke.sh",
		"./scripts/stress.sh",
		"./scripts/integration.sh",
		"./scripts/integration-security.sh",
		"./scripts/integration-cluster.sh",
		"./scripts/integration-http-tls.sh",
		"govulncheck ./...",
	} {
		if !strings.Contains(contents, required) {
			t.Fatalf("release workflow must enforce %q", required)
		}
	}
	for _, forbidden := range []string{"quay.io/ferricstore", "ghcr.io/ferricstore", "integration-docker.sh"} {
		if strings.Contains(contents, forbidden) {
			t.Fatalf("release workflow must not reference legacy %q", forbidden)
		}
	}
	if !strings.Contains(contents, "needs:") {
		t.Fatal("release publication must depend on verification jobs")
	}
}

func TestSecurityScannerVersionIsPinned(t *testing.T) {
	body, err := os.ReadFile(".github/workflows/security.yml")
	if err != nil {
		t.Fatal(err)
	}
	contents := string(body)
	if strings.Contains(contents, "govulncheck@latest") {
		t.Fatal("security workflow must not install a mutable govulncheck version")
	}
	if !strings.Contains(contents, "golang.org/x/vuln/cmd/govulncheck@v") {
		t.Fatal("security workflow must pin govulncheck")
	}
}

func TestToolchainPinsIncludeTLSVulnerabilityFix(t *testing.T) {
	for _, path := range []string{
		"mise.toml",
		".github/workflows/test.yml",
		".github/workflows/security.yml",
		".github/workflows/release.yml",
	} {
		body, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		contents := string(body)
		if strings.Contains(contents, "1.26.4") {
			t.Fatalf("%s pins Go 1.26.4, which is affected by GO-2026-5856", path)
		}
		if strings.Contains(contents, "1.26.10") {
			t.Fatalf("%s pins Go 1.26.10, which is affected by GO-2026-6859", path)
		}
		if strings.Contains(contents, "1.26.11") {
			t.Fatalf("%s pins Go 1.26.11, which is affected by GO-2026-7049, GO-2026-7051 and GO-2026-7052", path)
		}
		if !strings.Contains(contents, "1.26.12") {
			t.Fatalf("%s must pin Go 1.26.12 or newer", path)
		}
	}
}

func TestScheduleGuideUsesCurrentScheduleAPI(t *testing.T) {
	body, err := os.ReadFile("docs/schedules.md")
	if err != nil {
		t.Fatal(err)
	}
	contents := string(body)
	if strings.Contains(contents, `"id":    "report-{{fire_id}}"`) {
		t.Fatal("the recurring schedule example must use id_prefix instead of a fixed id")
	}
	if !strings.Contains(contents, `"id_prefix": "report-"`) {
		t.Fatal("the schedule example should demonstrate a valid recurring id_prefix")
	}
	if strings.Contains(contents, "ScheduleListOptions{Limit:") {
		t.Fatal("the schedule guide uses the removed ScheduleListOptions.Limit field")
	}
	if !strings.Contains(contents, "ScheduleListOptions{Count:") {
		t.Fatal("the schedule guide should use ScheduleListOptions.Count")
	}
}

func TestProjectDocsDescribeProductionGates(t *testing.T) {
	for _, path := range []string{"docs/development.md", "CONTRIBUTING.md", "RELEASE.md"} {
		body, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		contents := string(body)
		for _, command := range []string{
			"./scripts/api-compat.sh",
			"./scripts/fuzz-smoke.sh",
			"./scripts/stress.sh",
			"./scripts/integration.sh",
			"./scripts/integration-security.sh",
			"./scripts/integration-cluster.sh",
			"./scripts/integration-http-tls.sh",
		} {
			if !strings.Contains(contents, command) {
				t.Errorf("%s must document production gate %q", path, command)
			}
		}
	}
}

func TestDesignDocsDescribeCurrentWorkerLifecycle(t *testing.T) {
	body, err := os.ReadFile("docs/design.md")
	if err != nil {
		t.Fatal(err)
	}
	contents := string(body)
	if strings.Contains(contents, "Long-running worker lifecycle helpers are intentionally not hidden yet") {
		t.Fatal("design docs still claim that implemented worker lifecycle helpers are missing")
	}
	for _, method := range []string{"RunForever", "Start", "Stop", "Join", "Stats"} {
		if !strings.Contains(contents, method) {
			t.Fatalf("design docs must describe worker lifecycle method %s", method)
		}
	}
}

func TestDesignDocsDescribeQueueCompletionBatching(t *testing.T) {
	body, err := os.ReadFile("docs/design.md")
	if err != nil {
		t.Fatal(err)
	}
	contents := string(body)
	if strings.Contains(contents, "Completion, retry, fail, and transition commands are sent per job") {
		t.Fatal("design docs incorrectly claim that queue completions are always sent per job")
	}
	if !strings.Contains(contents, "batches successful queue completions") {
		t.Fatal("design docs must describe queue completion batching")
	}
}

func TestIntegrationFailureLogsAreBounded(t *testing.T) {
	body, err := os.ReadFile("scripts/integration-security.sh")
	if err != nil {
		t.Fatal(err)
	}
	contents := string(body)
	if strings.Count(contents, "tail -n 200") < 2 {
		t.Fatal("security integration cleanup should retain the final 200 lines from both server logs")
	}
}
