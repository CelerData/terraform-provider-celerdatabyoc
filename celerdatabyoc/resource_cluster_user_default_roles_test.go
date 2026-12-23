package celerdatabyoc

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"testing"

	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	"github.com/hashicorp/terraform-plugin-sdk/v2/terraform"

	"terraform-provider-celerdatabyoc/celerdata-sdk/service/cluster"
)

func defaultRolesTestData(t *testing.T, r *schema.Resource, roles ...interface{}) *schema.ResourceData {
	t.Helper()
	return schema.TestResourceDataRaw(t, r.Schema, map[string]interface{}{
		"db_connection": testConnection(), "user_name": "alice", "roles": roles,
	})
}

func sortedRoles(req *cluster.SetDatabaseUserDefaultRolesReq) []string {
	roles := append([]string{}, req.Roles...)
	sort.Strings(roles)
	return roles
}

func TestClusterUserDefaultRolesSchema(t *testing.T) {
	if err := resourceClusterUserDefaultRoles().InternalValidate(nil, true); err != nil {
		t.Fatalf("InternalValidate: %v", err)
	}
	if _, ok := resourceClusterUser().Schema["default_roles"]; ok {
		t.Fatal("cluster_user must no longer carry default_roles")
	}
}

func TestClusterUserDefaultRolesCreate(t *testing.T) {
	api := newFakeDatabaseAPI()
	r := resourceClusterUserDefaultRoles()
	d := defaultRolesTestData(t, r, "etl", "analyst")

	requireNoErrorDiags(t, r.CreateContext(context.Background(), d, api))
	if d.Id() != "c1/alice" {
		t.Fatalf("id = %q, want c1/alice", d.Id())
	}
	req := api.defaultRoleReq[0]
	if req.ClusterId != "c1" || req.UserName != "alice" || req.LoginUserInfo != testLogin {
		t.Fatalf("request = %+v", req)
	}
	if got := sortedRoles(req); !reflect.DeepEqual(got, []string{"analyst", "etl"}) {
		t.Fatalf("roles = %v", got)
	}
}

func TestClusterUserDefaultRolesRead(t *testing.T) {
	api := newFakeDatabaseAPI()
	api.userExists = true
	api.defaultRoles = []string{"etl", "other"}
	r := resourceClusterUserDefaultRoles()
	d := defaultRolesTestData(t, r, "etl")
	d.SetId("c1/alice")

	requireNoErrorDiags(t, r.ReadContext(context.Background(), d, api))
	got := setToStrings(d.Get("roles"))
	sort.Strings(got)
	if !reflect.DeepEqual(got, []string{"etl", "other"}) {
		t.Fatalf("read must report the actual default roles for drift, got %v", got)
	}

	api.userExists = false
	requireNoErrorDiags(t, r.ReadContext(context.Background(), d, api))
	if d.Id() != "" {
		t.Fatalf("a dropped user must leave state, id = %q", d.Id())
	}
}

func TestClusterUserDefaultRolesReadAuthFailureKeepsState(t *testing.T) {
	api := newFakeDatabaseAPI()
	api.err = errors.New("Error 1045 (28000): Access denied for user 'admin'@'%'")
	r := resourceClusterUserDefaultRoles()
	d := defaultRolesTestData(t, r, "etl")
	d.SetId("c1/alice")

	diags := r.ReadContext(context.Background(), d, api)
	requireNoErrorDiags(t, diags)
	if !hasWarning(diags) || d.Id() != "c1/alice" {
		t.Fatalf("auth failure must warn and keep state, id = %q diags = %+v", d.Id(), diags)
	}
}

func TestClusterUserDefaultRolesUpdate(t *testing.T) {
	api := newFakeDatabaseAPI()
	r := resourceClusterUserDefaultRoles()
	state := &terraform.InstanceState{ID: "c1/alice", Attributes: map[string]string{
		"id": "c1/alice", "user_name": "alice",
		"db_connection.%": "3", "db_connection.cluster_id": "c1", "db_connection.login_user": "admin", "db_connection.login_password": "pw",
		"roles.#": "0",
	}}
	seed := r.Data(state)
	if err := seed.Set("roles", []interface{}{"etl"}); err != nil {
		t.Fatal(err)
	}
	state = seed.State()
	cfg := terraform.NewResourceConfigRaw(map[string]interface{}{
		"db_connection": testConnection(), "user_name": "alice", "roles": []interface{}{"etl", "analyst"},
	})
	diff, err := r.Diff(context.Background(), state, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	d, err := schema.InternalMap(r.Schema).Data(state, diff)
	if err != nil {
		t.Fatal(err)
	}
	if diff.RequiresNew() {
		t.Fatal("changing roles must update in place")
	}
	requireNoErrorDiags(t, r.UpdateContext(context.Background(), d, api))
	if got := sortedRoles(api.defaultRoleReq[0]); !reflect.DeepEqual(got, []string{"analyst", "etl"}) {
		t.Fatalf("update roles = %v", got)
	}
}

func TestClusterUserDefaultRolesDeleteSetsNone(t *testing.T) {
	api := newFakeDatabaseAPI()
	api.userExists = true
	r := resourceClusterUserDefaultRoles()
	d := defaultRolesTestData(t, r, "etl")
	d.SetId("c1/alice")

	requireNoErrorDiags(t, r.DeleteContext(context.Background(), d, api))
	if len(api.defaultRoleReq) != 1 || len(api.defaultRoleReq[0].Roles) != 0 {
		t.Fatalf("delete must set the default role to NONE, got %+v", api.defaultRoleReq)
	}
}

func TestClusterUserDefaultRolesDeleteMissingUser(t *testing.T) {
	api := newFakeDatabaseAPI()
	r := resourceClusterUserDefaultRoles()
	d := defaultRolesTestData(t, r, "etl")
	d.SetId("c1/alice")

	requireNoErrorDiags(t, r.DeleteContext(context.Background(), d, api))
	if len(api.defaultRoleReq) != 0 {
		t.Fatal("delete must not touch a user that no longer exists")
	}
}

func TestClusterUserDefaultRolesImport(t *testing.T) {
	d := importState(t, resourceClusterUserDefaultRoles(), "c1/alice")
	if got := d.Get("user_name").(string); got != "alice" {
		t.Fatalf("user_name = %q", got)
	}
}

func TestClusterUserDefaultRolesReadUnknownKeepsState(t *testing.T) {
	api := newFakeDatabaseAPI()
	api.userExists = true
	api.rolesUnknown = true
	r := resourceClusterUserDefaultRoles()
	d := defaultRolesTestData(t, r, "etl")
	d.SetId("c1/alice")

	diags := r.ReadContext(context.Background(), d, api)
	requireNoErrorDiags(t, diags)
	if !hasWarning(diags) {
		t.Fatal("unreadable default roles must be reported as a warning")
	}
	if got := setToStrings(d.Get("roles")); !reflect.DeepEqual(got, []string{"etl"}) {
		t.Fatalf("unreadable default roles must keep state, got %v", got)
	}
}
