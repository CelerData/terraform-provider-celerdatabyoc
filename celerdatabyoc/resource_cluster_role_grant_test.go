package celerdatabyoc

import (
	"context"
	"testing"

	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	"github.com/hashicorp/terraform-plugin-sdk/v2/terraform"

	"terraform-provider-celerdatabyoc/celerdata-sdk/service/cluster"
)

func TestClusterRoleGrantCreateReadDelete(t *testing.T) {
	cases := []struct {
		name    string
		config  map[string]interface{}
		grantee cluster.DatabaseGrantee
		id      string
	}{
		{"user", map[string]interface{}{"user": "alice"}, cluster.DatabaseGrantee{User: "alice"}, "c1/etl/user/alice"},
		{"parent role", map[string]interface{}{"parent_role": "admin_r"}, cluster.DatabaseGrantee{Role: "admin_r"}, "c1/etl/role/admin_r"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			api := newFakeDatabaseAPI()
			api.roleGrantExists = true
			r := resourceClusterRoleGrant()
			cfg := map[string]interface{}{"database_connection": testConnection(), "role": "etl"}
			for k, v := range tc.config {
				cfg[k] = v
			}
			d := schema.TestResourceDataRaw(t, r.Schema, cfg)

			requireNoErrorDiags(t, r.CreateContext(context.Background(), d, api))
			want := cluster.DatabaseRoleGrantReq{ClusterId: "c1", LoginUserInfo: testLogin, RoleName: "etl", Grantee: tc.grantee}
			if *api.roleGrantReqs[0] != want {
				t.Fatalf("grant request = %+v, want %+v", *api.roleGrantReqs[0], want)
			}
			if d.Id() != tc.id {
				t.Fatalf("id = %q, want %q", d.Id(), tc.id)
			}

			requireNoErrorDiags(t, r.ReadContext(context.Background(), d, api))
			if d.Id() != tc.id {
				t.Fatalf("read must keep an existing grant, id = %q", d.Id())
			}

			requireNoErrorDiags(t, r.DeleteContext(context.Background(), d, api))
			if last := api.calls[len(api.calls)-1]; last != "RevokeDatabaseRole" {
				t.Fatalf("delete called %s, want RevokeDatabaseRole", last)
			}
			if *api.roleGrantReqs[len(api.roleGrantReqs)-1] != want {
				t.Fatalf("revoke request = %+v", *api.roleGrantReqs[len(api.roleGrantReqs)-1])
			}
		})
	}
}

func TestClusterRoleGrantReadMissingRemovesState(t *testing.T) {
	api := newFakeDatabaseAPI()
	r := resourceClusterRoleGrant()
	d := schema.TestResourceDataRaw(t, r.Schema, map[string]interface{}{
		"database_connection": testConnection(), "role": "etl", "user": "alice",
	})
	d.SetId("c1/etl/user/alice")

	requireNoErrorDiags(t, r.ReadContext(context.Background(), d, api))
	if d.Id() != "" {
		t.Fatalf("a role grant revoked outside Terraform must leave state, id = %q", d.Id())
	}
}

func TestClusterRoleGrantIDRoundTrip(t *testing.T) {
	d := importState(t, resourceClusterRoleGrant(), "c1/etl%2Fx/role/p%20r")
	if d.Get("role").(string) != "etl/x" || d.Get("parent_role").(string) != "p r" || d.Get("user").(string) != "" {
		t.Fatalf("import parsed role=%q parent_role=%q user=%q", d.Get("role"), d.Get("parent_role"), d.Get("user"))
	}
	d = importState(t, resourceClusterRoleGrant(), "c1/etl/user/alice")
	if d.Get("user").(string) != "alice" {
		t.Fatalf("import parsed user=%q", d.Get("user"))
	}
}

func TestClusterRoleGrantSchema(t *testing.T) {
	r := resourceClusterRoleGrant()
	if err := r.InternalValidate(nil, true); err != nil {
		t.Fatalf("InternalValidate: %v", err)
	}
	both := terraform.NewResourceConfigRaw(map[string]interface{}{
		"database_connection": testConnection(), "role": "etl", "user": "alice", "parent_role": "p",
	})
	if diags := r.Validate(both); !diags.HasError() {
		t.Fatal("user together with parent_role must be rejected")
	}
}
