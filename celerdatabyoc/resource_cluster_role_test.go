package celerdatabyoc

import (
	"context"
	"errors"
	"testing"

	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"

	"terraform-provider-celerdatabyoc/celerdata-sdk/service/cluster"
)

func TestClusterRoleCreateRead(t *testing.T) {
	api := newFakeDatabaseAPI()
	api.roleExists = true
	r := resourceClusterRole()
	d := schema.TestResourceDataRaw(t, r.Schema, map[string]interface{}{
		"database_connection": testConnection(), "role_name": "etl",
	})

	requireNoErrorDiags(t, r.CreateContext(context.Background(), d, api))
	if d.Id() != "c1/etl" {
		t.Fatalf("id = %q, want c1/etl", d.Id())
	}
	want := cluster.DatabaseRoleReq{ClusterId: "c1", LoginUserInfo: testLogin, RoleName: "etl"}
	if *api.roleReqs[0] != want {
		t.Fatalf("create request = %+v, want %+v", *api.roleReqs[0], want)
	}

	requireNoErrorDiags(t, r.ReadContext(context.Background(), d, api))
	if d.Id() != "c1/etl" {
		t.Fatalf("read must keep an existing role, id = %q", d.Id())
	}

	requireNoErrorDiags(t, r.DeleteContext(context.Background(), d, api))
	if last := api.calls[len(api.calls)-1]; last != "DropDatabaseRole" {
		t.Fatalf("delete called %s, want DropDatabaseRole", last)
	}
}

func TestClusterRoleReadMissingRemovesState(t *testing.T) {
	api := newFakeDatabaseAPI()
	r := resourceClusterRole()
	d := schema.TestResourceDataRaw(t, r.Schema, map[string]interface{}{
		"database_connection": testConnection(), "role_name": "etl",
	})
	d.SetId("c1/etl")

	requireNoErrorDiags(t, r.ReadContext(context.Background(), d, api))
	if d.Id() != "" {
		t.Fatalf("a role dropped outside Terraform must leave state, id = %q", d.Id())
	}
}

func TestClusterRoleReadReleasedClusterRemovesState(t *testing.T) {
	api := newFakeDatabaseAPI()
	api.clusterState = ""
	r := resourceClusterRole()
	d := schema.TestResourceDataRaw(t, r.Schema, map[string]interface{}{
		"database_connection": testConnection(), "role_name": "etl",
	})
	d.SetId("c1/etl")

	requireNoErrorDiags(t, r.ReadContext(context.Background(), d, api))
	if d.Id() != "" {
		t.Fatalf("a role in a released cluster must leave state, id = %q", d.Id())
	}
}

func TestReadWithoutConnectionKeepsState(t *testing.T) {
	api := newFakeDatabaseAPI()
	r := resourceClusterRole()
	d := importState(t, r, "c1/etl")

	diags := r.ReadContext(context.Background(), d, api)
	requireNoErrorDiags(t, diags)
	if d.Id() != "c1/etl" {
		t.Fatalf("read without a connection must keep state, id = %q", d.Id())
	}
	if len(api.calls) != 0 {
		t.Fatalf("read without a connection must not call the API, got %v", api.calls)
	}
}

func TestReadAuthFailureKeepsState(t *testing.T) {
	api := newFakeDatabaseAPI()
	api.err = errors.New("Error 1045 (28000): Access denied for user 'admin'@'%'")
	r := resourceClusterRole()
	d := schema.TestResourceDataRaw(t, r.Schema, map[string]interface{}{
		"database_connection": testConnection(), "role_name": "etl",
	})
	d.SetId("c1/etl")

	diags := r.ReadContext(context.Background(), d, api)
	requireNoErrorDiags(t, diags)
	if !hasWarning(diags) {
		t.Fatal("an auth failure must be reported as a warning")
	}
	if d.Id() != "c1/etl" {
		t.Fatalf("an auth failure must keep state, id = %q", d.Id())
	}
}

func TestReadOtherErrorFails(t *testing.T) {
	api := newFakeDatabaseAPI()
	api.err = errors.New("Not Found")
	r := resourceClusterRole()
	d := schema.TestResourceDataRaw(t, r.Schema, map[string]interface{}{
		"database_connection": testConnection(), "role_name": "etl",
	})
	d.SetId("c1/etl")

	if diags := r.ReadContext(context.Background(), d, api); !diags.HasError() {
		t.Fatal("a non-auth error must fail the read")
	}
}

func TestClusterRoleImportParsesID(t *testing.T) {
	d := importState(t, resourceClusterRole(), "c1/etl%2Fx")
	if got := d.Get("role_name").(string); got != "etl/x" {
		t.Fatalf("role_name = %q, want etl/x", got)
	}
	if _, err := resourceClusterRole().Importer.StateContext(context.Background(), func() *schema.ResourceData {
		bad := resourceClusterRole().TestResourceData()
		bad.SetId("only-one-part")
		return bad
	}(), nil); err == nil {
		t.Fatal("a malformed id must be rejected")
	}
}

func TestClusterRoleSchema(t *testing.T) {
	if err := resourceClusterRole().InternalValidate(nil, true); err != nil {
		t.Fatalf("InternalValidate: %v", err)
	}
}
