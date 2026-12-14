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
		{"to_user", map[string]interface{}{"to_user": "alice"}, cluster.DatabaseGrantee{User: "alice"}, "c1/etl/user/alice"},
		{"to_role", map[string]interface{}{"to_role": "admin_r"}, cluster.DatabaseGrantee{Role: "admin_r"}, "c1/etl/role/admin_r"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			api := newFakeDatabaseAPI()
			api.roleGrantExists = true
			r := resourceClusterRoleGrant()
			cfg := map[string]interface{}{"db_connection": testConnection(), "role_name": "etl"}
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
		"db_connection": testConnection(), "role_name": "etl", "to_user": "alice",
	})
	d.SetId("c1/etl/user/alice")

	requireNoErrorDiags(t, r.ReadContext(context.Background(), d, api))
	if d.Id() != "" {
		t.Fatalf("a role grant revoked outside Terraform must leave state, id = %q", d.Id())
	}
}

func TestClusterRoleGrantIDRoundTrip(t *testing.T) {
	d := importState(t, resourceClusterRoleGrant(), "c1/etl%2Fx/role/p%20r")
	if d.Get("role_name").(string) != "etl/x" || d.Get("to_role").(string) != "p r" || d.Get("to_user").(string) != "" {
		t.Fatalf("import parsed role_name=%q to_role=%q to_user=%q", d.Get("role_name"), d.Get("to_role"), d.Get("to_user"))
	}
	d = importState(t, resourceClusterRoleGrant(), "c1/etl/user/alice")
	if d.Get("to_user").(string) != "alice" {
		t.Fatalf("import parsed to_user=%q", d.Get("to_user"))
	}
}

func TestClusterRoleGrantSchema(t *testing.T) {
	r := resourceClusterRoleGrant()
	if err := r.InternalValidate(nil, true); err != nil {
		t.Fatalf("InternalValidate: %v", err)
	}
	both := terraform.NewResourceConfigRaw(map[string]interface{}{
		"db_connection": testConnection(), "role_name": "etl", "to_user": "alice", "to_role": "p",
	})
	if diags := r.Validate(both); !diags.HasError() {
		t.Fatal("to_user together with to_role must be rejected")
	}
}
