package ferricstore

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

const pinnedIntegrationServerVersion = "0.12.19"

func TestIntegrationDockerScriptDefaultsToPinnedFerricStore(t *testing.T) {
	compose, err := os.ReadFile("docker-compose.yml")
	if err != nil {
		t.Fatal(err)
	}
	imagePattern := regexp.MustCompile(
		`quay\.io/ferricstore/ferricstore:` + regexp.QuoteMeta(pinnedIntegrationServerVersion) + `@sha256:[0-9a-f]{64}`,
	)
	pinnedImage := imagePattern.FindString(string(compose))
	if pinnedImage == "" {
		t.Fatalf("docker-compose.yml should pin an immutable FerricStore %s image", pinnedIntegrationServerVersion)
	}

	for _, path := range []string{
		"scripts/integration-docker.sh",
		"scripts/integration-security-docker.sh",
		"scripts/integration-cluster-docker.sh",
		".github/workflows/test.yml",
		".github/workflows/release.yml",
	} {
		body, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(body), pinnedImage) {
			t.Fatalf("%s should use the pinned integration image %s", path, pinnedImage)
		}
		for _, image := range regexp.MustCompile(
			`quay\.io/ferricstore/ferricstore:[^@[:space:]]+@sha256:[0-9a-f]{64}`,
		).FindAllString(string(body), -1) {
			if image != pinnedImage {
				t.Fatalf("%s contains stale latest-server image %s, want %s", path, image, pinnedImage)
			}
		}
	}
}

func TestV010IntegrationCommandCoverageFailsClosed(t *testing.T) {
	body, err := os.ReadFile("scripts/integration-docker.sh")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), "FERRICSTORE_STRICT_COMMAND_COVERAGE=1") {
		t.Fatal("v0.10 integration must reject skipped command coverage")
	}
}

func TestSecurityIntegrationTLSMountPermissions(t *testing.T) {
	body, err := os.ReadFile("scripts/integration-security-docker.sh")
	if err != nil {
		t.Fatal(err)
	}
	contents := string(body)
	for _, required := range []string{
		`chmod 0755 "$cert_dir"`,
		`chmod 0600 "$cert_dir/ca-key.pem" "$cert_dir/client-key.pem"`,
		`chmod 0644 "$cert_dir/ca-cert.pem" "$cert_dir/server-cert.pem" "$cert_dir/server-key.pem" "$cert_dir/client-cert.pem"`,
	} {
		if !strings.Contains(contents, required) {
			t.Fatalf("security integration must contain %q", required)
		}
	}
	if strings.Contains(contents, `chmod 0644 "$cert_dir"/*.pem`) {
		t.Fatal("security integration must not expose CA and client private keys to the server container")
	}
}

func TestSecurityIntegrationStopsBootstrapBeforeReusingDurableVolume(t *testing.T) {
	body, err := os.ReadFile("scripts/integration-security-docker.sh")
	if err != nil {
		t.Fatal(err)
	}
	contents := string(body)
	stop := strings.Index(contents, `docker stop --time 30 "$bootstrap_name"`)
	remove := strings.Index(contents, `docker rm "$bootstrap_name"`)
	restart := strings.Index(contents, `--name "$server_name"`)
	if stop < 0 || remove < 0 || restart < 0 || stop > remove || remove > restart {
		t.Fatal("security integration must gracefully stop and remove bootstrap before reusing its durable volume")
	}
}

func TestSecurityIntegrationGrantsNativeBootstrapAndQueryPermissions(t *testing.T) {
	body, err := os.ReadFile("integration_security_test.go")
	if err != nil {
		t.Fatal(err)
	}
	contents := string(body)
	for _, command := range []string{"SHARDS", "SUBSCRIBE_EVENTS", "FLOW.QUERY", "FLOW.QUERY.EXPLAIN"} {
		if !strings.Contains(contents, `"+`+command+`"`) {
			t.Fatalf("query ACL fixture must grant %s", command)
		}
	}
}

func TestDockerComposeDefaultsToSupportedFerricStoreVersion(t *testing.T) {
	body, err := os.ReadFile("docker-compose.yml")
	if err != nil {
		t.Fatal(err)
	}
	contents := string(body)
	if !strings.Contains(contents, "quay.io/ferricstore/ferricstore:"+pinnedIntegrationServerVersion) {
		t.Fatal("docker compose should default to the SDK's pinned supported server version")
	}
	if strings.Contains(contents, "ferricstore:latest") {
		t.Fatal("docker compose should not use a mutable latest server image")
	}
}

func TestCIUsesVersionedIntegrationRunner(t *testing.T) {
	body, err := os.ReadFile(".github/workflows/test.yml")
	if err != nil {
		t.Fatal(err)
	}
	contents := string(body)
	if !strings.Contains(contents, "./scripts/integration-docker.sh") {
		t.Fatal("CI should use the version-pinned integration runner")
	}
	if !strings.Contains(contents, "./scripts/integration-security-docker.sh") {
		t.Fatal("CI should enforce protected-mode, ACL, TLS, and mTLS integration")
	}
	if !strings.Contains(contents, "./scripts/integration-cluster-docker.sh") {
		t.Fatal("CI should enforce real multi-node routing and failover integration")
	}
	if !strings.Contains(contents, "./scripts/fuzz-smoke.sh") {
		t.Fatal("CI should enforce the protocol and URL fuzz smoke suite")
	}
	if !strings.Contains(contents, "./scripts/stress.sh") {
		t.Fatal("CI should enforce repeated race stress and performance checks")
	}
	if !strings.Contains(contents, "./scripts/api-compat.sh") {
		t.Fatal("CI should reject exported API breaks against the last release")
	}
	if strings.Contains(contents, "docker compose up") {
		t.Fatal("CI should not bypass the version-pinned integration runner")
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
		"./scripts/integration-docker.sh",
		"./scripts/integration-security-docker.sh",
		"./scripts/integration-cluster-docker.sh",
		"govulncheck ./...",
	} {
		if !strings.Contains(contents, required) {
			t.Fatalf("release workflow must enforce %q", required)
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
			"./scripts/integration-docker.sh",
			"./scripts/integration-security-docker.sh",
			"./scripts/integration-cluster-docker.sh",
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
	body, err := os.ReadFile("scripts/integration-security-docker.sh")
	if err != nil {
		t.Fatal(err)
	}
	contents := string(body)
	if strings.Contains(contents, `docker logs "$bootstrap_name"`) || strings.Contains(contents, `docker logs "$server_name"`) {
		t.Fatal("security integration cleanup must bound potentially large container logs")
	}
	if strings.Count(contents, "docker logs --tail 200") < 2 {
		t.Fatal("security integration cleanup should retain the final 200 lines from both containers")
	}
}
