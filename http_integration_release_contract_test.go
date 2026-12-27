package ferricstore

import (
	"os"
	"strings"
	"testing"
)

func TestHTTPIntegrationIsRequiredByCIAndRelease(t *testing.T) {
	runner := readRepositoryContractFile(t, "scripts/integration-http-tls.sh")
	assertNoLegacyFerricStoreImages(t, "scripts/integration-http-tls.sh", runner)
	for _, required := range []string{
		"./scripts/ensure-ferricstore2.sh",
		"--http-tls-enabled true",
		"FERRICSTORE_USERNAME",
		"FERRICSTORE_PASSWORD",
		"FERRICSTORE_CA_FILE",
		"chmod 700",
		"chmod 600",
		`rm -f "$tls_dir/ca.key"`,
		"sdk-http-denied",
		"FLOW.CREATE",
		"noperm",
		"unauthenticated HTTP request returned",
		"FERRICSTORE_STRICT_COMMAND_COVERAGE=1",
		"run_go_test -tags integration",
	} {
		if !strings.Contains(runner, required) {
			t.Fatalf("HTTP integration runner does not contain %q", required)
		}
	}
	if strings.Contains(runner, "FERRICSTORE_SKIP_COMMAND_COVERAGE") {
		t.Fatal("HTTP integration runner bypasses supported-command coverage")
	}

	for _, workflow := range []string{".github/workflows/test.yml", ".github/workflows/release.yml"} {
		contents := readRepositoryContractFile(t, workflow)
		assertNoLegacyFerricStoreImages(t, workflow, contents)
		if !strings.Contains(contents, "./scripts/integration-http-tls.sh") {
			t.Fatalf("%s does not gate on TLS HTTP integration", workflow)
		}
	}

	guide := readRepositoryContractFile(t, "docs/development.md")
	for _, required := range []string{"integration-http-tls.sh", "FERRICSTORE_CA_FILE"} {
		if !strings.Contains(guide, required) {
			t.Fatalf("docs/development.md does not document %q", required)
		}
	}
}

func assertNoLegacyFerricStoreImages(t *testing.T, path, contents string) {
	t.Helper()
	for _, forbidden := range []string{"quay.io/ferricstore/ferricstore", "ghcr.io/ferricstore/ferricstore"} {
		if strings.Contains(contents, forbidden) {
			t.Fatalf("%s contains a legacy FerricStore image reference: %s", path, forbidden)
		}
	}
}

func readRepositoryContractFile(t *testing.T, path string) string {
	t.Helper()
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(contents)
}
