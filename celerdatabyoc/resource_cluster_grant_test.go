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

func sorted(s []string) []string {
	out := append([]string{}, s...)
	sort.Strings(out)
	return out
}

func TestPrivilegeDiff(t *testing.T) {
	added, removed := privilegeDiff([]string{"SELECT", "insert"}, []string{"INSERT", "create_table"})
	if !reflect.DeepEqual(added, []string{"create_table"}) || !reflect.DeepEqual(removed, []string{"SELECT"}) {
		t.Fatalf("privilegeDiff = %v, %v", added, removed)
	}
}

func TestIntersectPrivileges(t *testing.T) {
	got := intersectPrivileges([]string{"create_table", "Select", "DROP"}, []string{"CREATE TABLE", "SELECT", "ALTER"})
	if !reflect.DeepEqual(sorted(got), []string{"Select", "create_table"}) {
		t.Fatalf("intersectPrivileges = %v", got)
	}
}

func grantConfig() map[string]interface{} {
	return map[string]interface{}{
		"database_connection": testConnection(),
		"role":                "etl",
		"object_type":         "table",
		"database":            "db",
		"privileges":          []interface{}{"SELECT", "INSERT"},
	}
}

func TestClusterGrantCreate(t *testing.T) {
	api := newFakeDatabaseAPI()
	r := resourceClusterGrant()
	d := schema.TestResourceDataRaw(t, r.Schema, grantConfig())

	requireNoErrorDiags(t, r.CreateContext(context.Background(), d, api))
	req := api.privilegeReqs[0]
	if req.ClusterId != "c1" || req.LoginUserInfo != testLogin || req.Grantee != (cluster.DatabaseGrantee{Role: "etl"}) ||
		req.Scope != (cluster.DatabasePrivilegeScope{ObjectType: "table", Database: "db"}) ||
		!reflect.DeepEqual(sorted(req.Privileges), []string{"INSERT", "SELECT"}) {
		t.Fatalf("unexpected grant request %+v", req)
	}
	if d.Id() != "c1/role/etl/table//db//false" {
		t.Fatalf("id = %q", d.Id())
	}
}

func TestClusterGrantReadIntersects(t *testing.T) {
	api := newFakeDatabaseAPI()
	api.privileges = []string{"SELECT", "DELETE"}
	r := resourceClusterGrant()
	d := schema.TestResourceDataRaw(t, r.Schema, grantConfig())
	d.SetId("c1/role/etl/table//db//false")

	requireNoErrorDiags(t, r.ReadContext(context.Background(), d, api))
	if got := setToStrings(d.Get("privileges")); !reflect.DeepEqual(got, []string{"SELECT"}) {
		t.Fatalf("privileges = %v, want [SELECT]", got)
	}
}

func TestClusterGrantReadEmptyRemovesState(t *testing.T) {
	api := newFakeDatabaseAPI()
	r := resourceClusterGrant()
	d := schema.TestResourceDataRaw(t, r.Schema, grantConfig())
	d.SetId("c1/role/etl/table//db//false")

	requireNoErrorDiags(t, r.ReadContext(context.Background(), d, api))
	if d.Id() != "" {
		t.Fatalf("a grant revoked outside Terraform must leave state, id = %q", d.Id())
	}
}

func TestClusterGrantReadAfterImportTakesActual(t *testing.T) {
	api := newFakeDatabaseAPI()
	api.privileges = []string{"SELECT", "DELETE"}
	r := resourceClusterGrant()
	d := importState(t, r, "c1/role/etl/table//db//false")
	if err := d.Set("database_connection", testConnection()); err != nil {
		t.Fatal(err)
	}

	requireNoErrorDiags(t, r.ReadContext(context.Background(), d, api))
	if got := sorted(setToStrings(d.Get("privileges"))); !reflect.DeepEqual(got, []string{"DELETE", "SELECT"}) {
		t.Fatalf("privileges after import = %v", got)
	}
}

func TestClusterGrantUpdateGrantsAndRevokes(t *testing.T) {
	r := resourceClusterGrant()
	state := &terraform.InstanceState{ID: "c1/role/etl/table//db//false", Attributes: map[string]string{
		"id":                                 "c1/role/etl/table//db//false",
		"database_connection.%":              "3",
		"database_connection.cluster_id":     "c1",
		"database_connection.login_user":     "admin",
		"database_connection.login_password": "pw",
		"role":                               "etl",
		"object_type":                        "table",
		"database":                           "db",
		"with_grant_option":                  "false",
	}}
	run := func(old, new []interface{}) *fakeDatabaseAPI {
		t.Helper()
		st := state.DeepCopy()
		oldSet := schema.NewSet(privilegeHash, old)
		st.Attributes["privileges.#"] = "0"
		d := r.Data(st)
		if err := d.Set("privileges", oldSet); err != nil {
			t.Fatal(err)
		}
		st = d.State()
		cfg := grantConfig()
		cfg["privileges"] = new
		diff, err := r.Diff(context.Background(), st, terraform.NewResourceConfigRaw(cfg), nil)
		if err != nil {
			t.Fatal(err)
		}
		if diff.RequiresNew() {
			t.Fatalf("a privilege change must update in place: %v", diff)
		}
		d, err = schema.InternalMap(r.Schema).Data(st, diff)
		if err != nil {
			t.Fatal(err)
		}
		api := newFakeDatabaseAPI()
		requireNoErrorDiags(t, r.UpdateContext(context.Background(), d, api))
		return api
	}

	api := run([]interface{}{"SELECT"}, []interface{}{"SELECT", "INSERT"})
	if len(api.privilegeReqs) != 1 || api.calls[len(api.calls)-1] != "GrantDatabasePrivileges" ||
		!reflect.DeepEqual(api.privilegeReqs[0].Privileges, []string{"INSERT"}) {
		t.Fatalf("adding INSERT: calls=%v reqs=%+v", api.calls, api.privilegeReqs)
	}

	api = run([]interface{}{"SELECT", "INSERT"}, []interface{}{"INSERT"})
	if len(api.privilegeReqs) != 1 || api.calls[len(api.calls)-1] != "RevokeDatabasePrivileges" ||
		!reflect.DeepEqual(api.privilegeReqs[0].Privileges, []string{"SELECT"}) {
		t.Fatalf("removing SELECT: calls=%v reqs=%+v", api.calls, api.privilegeReqs)
	}
}

func TestClusterGrantDeleteRevokesDeclared(t *testing.T) {
	api := newFakeDatabaseAPI()
	r := resourceClusterGrant()
	d := schema.TestResourceDataRaw(t, r.Schema, grantConfig())
	d.SetId("c1/role/etl/table//db//false")

	requireNoErrorDiags(t, r.DeleteContext(context.Background(), d, api))
	if api.calls[len(api.calls)-1] != "RevokeDatabasePrivileges" ||
		!reflect.DeepEqual(sorted(api.privilegeReqs[0].Privileges), []string{"INSERT", "SELECT"}) {
		t.Fatalf("delete: calls=%v reqs=%+v", api.calls, api.privilegeReqs)
	}
}

func TestClusterGrantIDRoundTrip(t *testing.T) {
	g := grantIdentity{
		ClusterID: "c1", Grantee: cluster.DatabaseGrantee{User: "u@x"},
		Scope: cluster.DatabasePrivilegeScope{ObjectType: "table", Catalog: "default_catalog", Database: "a/b", ObjectName: "t 1", WithGrantOption: true},
	}
	id := g.id()
	d := importState(t, resourceClusterGrant(), id)
	got, err := grantIdentityFromData(d)
	if err != nil {
		t.Fatal(err)
	}
	if got != g {
		t.Fatalf("round trip of %q = %+v, want %+v", id, got, g)
	}
}

func TestClusterGrantSchema(t *testing.T) {
	r := resourceClusterGrant()
	if err := r.InternalValidate(nil, true); err != nil {
		t.Fatalf("InternalValidate: %v", err)
	}
	cfg := grantConfig()
	cfg["user"] = "u"
	if diags := r.Validate(terraform.NewResourceConfigRaw(cfg)); !diags.HasError() {
		t.Fatal("role together with user must be rejected")
	}
	// The same privilege spelled two ways is one set element.
	set := schema.NewSet(privilegeHash, []interface{}{"create_table", "CREATE TABLE"})
	if set.Len() != 1 {
		t.Fatalf("privilege spellings must hash equal, set=%v", set.List())
	}
}

// A failed revoke must keep the privilege in state, or the next plan would never
// try to revoke it again while it stays granted.
func TestClusterGrantFailedRevokeKeepsState(t *testing.T) {
	r := resourceClusterGrant()
	d := schema.TestResourceDataRaw(t, r.Schema, grantConfig())
	d.SetId("c1/role/etl/table//db//false")
	st := d.State()

	cfg := grantConfig()
	cfg["privileges"] = []interface{}{"INSERT"}
	diff, err := r.Diff(context.Background(), st, terraform.NewResourceConfigRaw(cfg), nil)
	if err != nil {
		t.Fatal(err)
	}
	api := newFakeDatabaseAPI()
	api.err = errors.New("revoke failed")
	newState, diags := r.Apply(context.Background(), st, diff, api)
	if !diags.HasError() {
		t.Fatal("a failed revoke must fail the apply")
	}
	got := sorted(setToStrings(r.Data(newState).Get("privileges")))
	if !reflect.DeepEqual(got, []string{"INSERT", "SELECT"}) {
		t.Fatalf("state privileges after a failed revoke = %v, want [INSERT SELECT]", got)
	}
}
