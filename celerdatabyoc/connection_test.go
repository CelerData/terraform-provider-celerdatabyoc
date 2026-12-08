package celerdatabyoc

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	"github.com/hashicorp/terraform-plugin-sdk/v2/terraform"
)

func connectionTestResource() *schema.Resource {
	return &schema.Resource{Schema: map[string]*schema.Schema{
		"database_connection": connectionSchema(false),
	}}
}

func TestResolveConnection_FromMap(t *testing.T) {
	d := schema.TestResourceDataRaw(t, connectionTestResource().Schema, map[string]interface{}{
		"database_connection": map[string]interface{}{"cluster_id": "c1", "login_user": "admin", "login_password": "pw"},
	})
	conn, ok, err := resolveConnection(d)
	if err != nil || !ok {
		t.Fatalf("resolveConnection() = %v, %v, %v", conn, ok, err)
	}
	if *conn != (dbConnection{ClusterID: "c1", LoginUser: "admin", LoginPassword: "pw"}) {
		t.Fatalf("unexpected connection %+v", conn)
	}
	if info := conn.loginInfo(); info.UserName != "admin" || info.Password != "pw" {
		t.Fatalf("unexpected login info %+v", info)
	}
}

func TestResolveConnection_LegacyFields(t *testing.T) {
	d := schema.TestResourceDataRaw(t, resourceClusterUser().Schema, map[string]interface{}{
		"cluster_id": "c1", "login_user": "admin", "login_password": "pw", "user_name": "u", "user_password": "Passw0rd!",
	})
	conn, ok, err := resolveConnection(d)
	if err != nil || !ok {
		t.Fatalf("resolveConnection() = %v, %v, %v", conn, ok, err)
	}
	if *conn != (dbConnection{ClusterID: "c1", LoginUser: "admin", LoginPassword: "pw"}) {
		t.Fatalf("unexpected connection %+v", conn)
	}
}

func TestResolveConnection_MissingKey(t *testing.T) {
	d := schema.TestResourceDataRaw(t, connectionTestResource().Schema, map[string]interface{}{
		"database_connection": map[string]interface{}{"cluster_id": "c1", "login_user": "admin"},
	})
	_, _, err := resolveConnection(d)
	if err == nil || !strings.Contains(err.Error(), "login_password") {
		t.Fatalf("expected an error naming login_password, got %v", err)
	}
}

func TestResolveConnection_None(t *testing.T) {
	d := schema.TestResourceDataRaw(t, connectionTestResource().Schema, map[string]interface{}{})
	conn, ok, err := resolveConnection(d)
	if conn != nil || ok || err != nil {
		t.Fatalf("resolveConnection() = %v, %v, %v, want nil, false, nil", conn, ok, err)
	}
}

func connectionAttrs(clusterID, password string) map[string]string {
	return map[string]string{
		"id":                                 "x",
		"database_connection.%":              "3",
		"database_connection.cluster_id":     clusterID,
		"database_connection.login_user":     "admin",
		"database_connection.login_password": password,
	}
}

func diffConnection(t *testing.T, r *schema.Resource, state map[string]string, config map[string]interface{}) *terraform.InstanceDiff {
	t.Helper()
	diff, err := r.Diff(context.Background(), &terraform.InstanceState{ID: "x", Attributes: state}, terraform.NewResourceConfigRaw(config), nil)
	if err != nil {
		t.Fatalf("Diff() error: %v", err)
	}
	return diff
}

func TestForceNewOnConnectionCluster(t *testing.T) {
	r := connectionTestResource()
	r.CustomizeDiff = forceNewOnConnectionCluster()

	diff := diffConnection(t, r, connectionAttrs("c1", "old"), map[string]interface{}{
		"database_connection": map[string]interface{}{"cluster_id": "c1", "login_user": "admin", "login_password": "new"},
	})
	if diff == nil || diff.RequiresNew() {
		t.Fatalf("a password rotation must update in place, diff=%v", diff)
	}

	diff = diffConnection(t, r, connectionAttrs("c1", "pw"), map[string]interface{}{
		"database_connection": map[string]interface{}{"cluster_id": "c2", "login_user": "admin", "login_password": "pw"},
	})
	if diff == nil || !diff.RequiresNew() {
		t.Fatalf("a new cluster_id must force a new resource, diff=%v", diff)
	}
}

// Moving cluster_user from the legacy fields to connection on the same cluster
// must not drop and recreate the user.
func TestForceNewOnConnectionCluster_LegacyMigration(t *testing.T) {
	r := resourceClusterUser()
	state := map[string]string{
		"id": "x", "cluster_id": "c1", "login_user": "admin", "login_password": "pw",
		"user_name": "u", "user_password": "Passw0rd!",
	}
	diff := diffConnection(t, r, state, map[string]interface{}{
		"database_connection": map[string]interface{}{"cluster_id": "c1", "login_user": "admin", "login_password": "pw"},
		"user_name":           "u", "user_password": "Passw0rd!",
	})
	if diff != nil && diff.RequiresNew() {
		t.Fatalf("migrating to connection on the same cluster must not force new, diff=%v", diff)
	}

	diff = diffConnection(t, r, state, map[string]interface{}{
		"cluster_id": "c2", "login_user": "admin", "login_password": "pw",
		"user_name": "u", "user_password": "Passw0rd!",
	})
	if diff == nil || !diff.RequiresNew() {
		t.Fatalf("a new legacy cluster_id must force new, diff=%v", diff)
	}
}

func TestClusterUserSchema_ConnectionConflicts(t *testing.T) {
	r := resourceClusterUser()
	if err := r.InternalValidate(nil, true); err != nil {
		t.Fatalf("InternalValidate: %v", err)
	}
	both := terraform.NewResourceConfigRaw(map[string]interface{}{
		"database_connection": map[string]interface{}{"cluster_id": "c1", "login_user": "admin", "login_password": "pw"},
		"login_user":          "admin", "user_name": "u", "user_password": "Passw0rd!",
	})
	if diags := r.Validate(both); !diags.HasError() {
		t.Fatal("connection together with login_user must be rejected")
	}
	neither := terraform.NewResourceConfigRaw(map[string]interface{}{"user_name": "u", "user_password": "Passw0rd!"})
	if diags := r.Validate(neither); !diags.HasError() {
		t.Fatal("a config with neither connection nor login_user must be rejected")
	}
	legacy := terraform.NewResourceConfigRaw(map[string]interface{}{
		"cluster_id": "c1", "login_user": "admin", "login_password": "pw", "user_name": "u", "user_password": "Passw0rd!",
	})
	if diags := r.Validate(legacy); diags.HasError() {
		t.Fatalf("the legacy fields must stay valid: %v", diags)
	}
}

func TestIsAuthError(t *testing.T) {
	if !isAuthError(errors.New("Error 1045 (28000): Access denied for user 'admin'")) {
		t.Fatal("1045 must be an auth error")
	}
	if !isAuthError(errors.New("Access denied for user 'admin'@'10.0.0.1' (using password: YES)")) {
		t.Fatal("a rejected login must be an auth error")
	}
	for _, err := range []error{
		errors.New("cluster not found"),
		errors.New("Access denied; you need (at least one of) the GRANT privilege(s) on SYSTEM for this operation"),
		errors.New("cluster[c-1045] not found"),
		nil,
	} {
		if isAuthError(err) {
			t.Fatalf("%v is not an auth error", err)
		}
	}
}

// A cluster being replaced has an unknown id at plan time: the database object
// must be replaced too, but an unknown login alone must not replace it.
func TestForceNewOnUnknownCluster(t *testing.T) {
	// hcl2shim.UnknownVariableValue, which is internal to the SDK.
	unknown := "74D93920-ED26-11E3-AC10-0800200C9A66"

	r := connectionTestResource()
	r.CustomizeDiff = forceNewOnConnectionCluster()
	diff := diffConnection(t, r, connectionAttrs("c1", "pw"), map[string]interface{}{
		"database_connection": map[string]interface{}{"cluster_id": unknown, "login_user": "admin", "login_password": "pw"},
	})
	if diff == nil || !diff.RequiresNew() {
		t.Fatalf("an unknown cluster_id must force new, diff=%v", diff)
	}
	// SDKv2 turns a map with any unknown element into an unknown map, so an unknown
	// password is indistinguishable from an unknown cluster id and also replaces.
	diff = diffConnection(t, r, connectionAttrs("c1", "pw"), map[string]interface{}{
		"database_connection": map[string]interface{}{"cluster_id": "c1", "login_user": "admin", "login_password": unknown},
	})
	if diff == nil || !diff.RequiresNew() {
		t.Fatalf("an unknown connection must force new, diff=%v", diff)
	}

	user := resourceClusterUser()
	state := map[string]string{
		"id": "x", "cluster_id": "c1", "login_user": "admin", "login_password": "pw",
		"user_name": "u", "user_password": "Passw0rd!",
	}
	diff = diffConnection(t, user, state, map[string]interface{}{
		"cluster_id": unknown, "login_user": "admin", "login_password": "pw",
		"user_name": "u", "user_password": "Passw0rd!",
	})
	if diff == nil || !diff.RequiresNew() {
		t.Fatalf("an unknown legacy cluster_id must force new, diff=%v", diff)
	}
}

// A failed password change must keep the old password in state, so the next plan
// tries the change again.
func TestClusterUserFailedPasswordChangeKeepsState(t *testing.T) {
	r := resourceClusterUser()
	cfg := map[string]interface{}{"database_connection": testConnection(), "user_name": "u", "user_password": "OldPassw0rd!"}
	d := schema.TestResourceDataRaw(t, r.Schema, cfg)
	d.SetId("x")
	st := d.State()

	cfg["user_password"] = "NewPassw0rd!"
	diff, err := r.Diff(context.Background(), st, terraform.NewResourceConfigRaw(cfg), nil)
	if err != nil {
		t.Fatal(err)
	}
	api := newFakeDatabaseAPI()
	api.err = errors.New("reset failed")
	newState, diags := r.Apply(context.Background(), st, diff, api)
	if !diags.HasError() {
		t.Fatal("a failed password change must fail the apply")
	}
	if got := r.Data(newState).Get("user_password").(string); got != "OldPassw0rd!" {
		t.Fatalf("state user_password after a failed change = %q, want the old one", got)
	}
}
