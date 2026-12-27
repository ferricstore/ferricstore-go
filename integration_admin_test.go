//go:build integration

package ferricstore

import (
	"strings"
	"testing"
)

func TestIntegrationAdminCapabilitiesAndACL(t *testing.T) {
	ctx, cancel := integrationContext(t)
	defer cancel()

	client := integrationClient(StringCodec{})
	defer client.Close()

	runID := integrationSuffix("admin")

	requireString(t, must[string](t)(client.Ping(ctx)), "PONG")

	capabilities := must[map[string]any](t)(client.Capabilities(ctx))
	requireMap(t, capabilities)
	if allowed, _ := capabilities["acl_management"].(bool); !allowed {
		t.Fatalf("expected acl_management capability on ferricstore2, got %#v", capabilities)
	}
	if allowed, _ := capabilities["flow_observability"].(bool); !allowed {
		t.Fatalf("expected flow_observability capability on ferricstore2, got %#v", capabilities)
	}

	requireValue(t, must[any](t)(client.ClusterRole(ctx)))
	requireValue(t, must[string](t)(client.ACLWhoAmI(ctx)))

	aclUser := strings.NewReplacer(":", "_", "-", "_").Replace("go_sdk_" + runID)
	if err := client.ACLSetUser(ctx, aclUser, "on", ">secret", "+@all", "~*"); err != nil {
		t.Fatal(err)
	}
	requireMap(t, must[map[string]any](t)(client.ACLGetUser(ctx, aclUser)))
	if users := must[[]string](t)(client.ACLList(ctx)); !containsRuleForUser(users, aclUser) {
		t.Fatalf("expected ACL LIST to include %q, got %#v", aclUser, users)
	}
	requireNonNegative(t, must[int64](t)(client.ACLDelUser(ctx, aclUser)))
	if err := client.ACLSave(ctx); err != nil {
		t.Fatal(err)
	}
}
