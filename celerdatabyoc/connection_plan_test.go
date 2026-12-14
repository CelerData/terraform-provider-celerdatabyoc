package celerdatabyoc

import (
	"context"
	"testing"

	"github.com/hashicorp/go-cty/cty"
	"github.com/hashicorp/go-cty/cty/msgpack"
	"github.com/hashicorp/terraform-plugin-go/tfprotov5"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
)

// planRequiresReplace runs PlanResourceChange the way Terraform does, through the
// gRPC server, so the raw configuration reaches CustomizeDiff, and reports whether
// the plan replaces the resource.
func planRequiresReplace(t *testing.T, typeName string, prior, config map[string]cty.Value) bool {
	t.Helper()
	provider := Provider()
	ty := provider.ResourcesMap[typeName].CoreConfigSchema().ImpliedType()

	object := func(values map[string]cty.Value) cty.Value {
		attrs := make(map[string]cty.Value, len(ty.AttributeTypes()))
		for name, attrType := range ty.AttributeTypes() {
			attrs[name] = cty.NullVal(attrType)
		}
		for name, v := range values {
			attrs[name] = v
		}
		return cty.ObjectVal(attrs)
	}
	encode := func(v cty.Value) *tfprotov5.DynamicValue {
		b, err := msgpack.Marshal(v, ty)
		if err != nil {
			t.Fatalf("msgpack.Marshal: %v", err)
		}
		return &tfprotov5.DynamicValue{MsgPack: b}
	}

	priorVal := object(prior)
	// Terraform proposes the configuration plus the computed id from the prior state.
	proposed := make(map[string]cty.Value, len(config)+1)
	for k, v := range config {
		proposed[k] = v
	}
	proposed["id"] = priorVal.GetAttr("id")

	resp, err := schema.NewGRPCProviderServer(provider).PlanResourceChange(context.Background(), &tfprotov5.PlanResourceChangeRequest{
		TypeName:         typeName,
		PriorState:       encode(priorVal),
		ProposedNewState: encode(object(proposed)),
		Config:           encode(object(config)),
	})
	if err != nil {
		t.Fatalf("PlanResourceChange: %v", err)
	}
	for _, d := range resp.Diagnostics {
		if d.Severity == tfprotov5.DiagnosticSeverityError {
			t.Fatalf("PlanResourceChange diagnostic: %s: %s", d.Summary, d.Detail)
		}
	}
	return len(resp.RequiresReplace) > 0
}

func connectionVal(clusterID, password cty.Value) cty.Value {
	return cty.MapVal(map[string]cty.Value{
		"cluster_id":     clusterID,
		"login_user":     cty.StringVal("admin"),
		"login_password": password,
	})
}

// No change of the connection replaces a database object: a new login updates in
// place, and a new or unknown cluster id moves the object in the Update instead.
// Replacing on an unknown cluster id is not an option: Terraform rejects a final plan
// that turns the planned update into a replacement once the id is known.
func TestPlanNeverReplacesOnConnectionChange(t *testing.T) {
	strs := func(s ...string) cty.Value {
		vals := make([]cty.Value, len(s))
		for i, v := range s {
			vals[i] = cty.StringVal(v)
		}
		return cty.SetVal(vals)
	}
	resources := map[string]map[string]cty.Value{
		"celerdatabyoc_cluster_role": {"role_name": cty.StringVal("analyst")},
		"celerdatabyoc_cluster_grant": {
			"role": cty.StringVal("analyst"), "object_type": cty.StringVal("database"),
			"object_name": cty.StringVal("sales"), "privileges": strs("SELECT"),
		},
		"celerdatabyoc_cluster_role_grant":         {"role": cty.StringVal("analyst"), "user": cty.StringVal("alice")},
		"celerdatabyoc_cluster_user_default_roles": {"user_name": cty.StringVal("alice"), "roles": strs("analyst")},
		"celerdatabyoc_cluster_user":               {"user_name": cty.StringVal("alice"), "user_password": cty.StringVal("Passw0rd!")},
	}
	unknown := cty.UnknownVal(cty.String)
	cases := []struct {
		name string
		conn cty.Value
	}{
		{"same cluster, new password", connectionVal(cty.StringVal("c1"), cty.StringVal("new"))},
		{"same cluster, unknown password", connectionVal(cty.StringVal("c1"), unknown)},
		{"unknown cluster", connectionVal(unknown, cty.StringVal("pw"))},
		{"unknown cluster and password", connectionVal(unknown, unknown)},
		{"other cluster, unknown password", connectionVal(cty.StringVal("c2"), unknown)},
		{"whole connection unknown", cty.UnknownVal(cty.Map(cty.String))},
	}
	for typeName, attrs := range resources {
		for _, tc := range cases {
			t.Run(typeName+"/"+tc.name, func(t *testing.T) {
				prior := map[string]cty.Value{"id": cty.StringVal("x"), "db_connection": connectionVal(cty.StringVal("c1"), cty.StringVal("pw"))}
				config := map[string]cty.Value{"db_connection": tc.conn}
				for k, v := range attrs {
					prior[k], config[k] = v, v
				}
				if typeName == "celerdatabyoc_cluster_grant" {
					prior["with_grant_option"] = cty.False
				}
				if planRequiresReplace(t, typeName, prior, config) {
					t.Fatal("a connection change must not replace the resource")
				}
			})
		}
	}
}

// Moving cluster_user from the legacy arguments to db_connection does not replace
// the user, on the same cluster or on another one.
func TestPlanClusterUserLegacyToConnectionUnknownPassword(t *testing.T) {
	prior := map[string]cty.Value{
		"id": cty.StringVal("x"), "cluster_id": cty.StringVal("c1"), "login_user": cty.StringVal("admin"),
		"login_password": cty.StringVal("pw"), "user_name": cty.StringVal("alice"), "user_password": cty.StringVal("Passw0rd!"),
	}
	config := map[string]cty.Value{
		"db_connection": connectionVal(cty.StringVal("c1"), cty.UnknownVal(cty.String)),
		"user_name":     cty.StringVal("alice"), "user_password": cty.StringVal("Passw0rd!"),
	}
	if planRequiresReplace(t, "celerdatabyoc_cluster_user", prior, config) {
		t.Fatal("moving to db_connection on the same cluster must not replace the user")
	}
	config["db_connection"] = connectionVal(cty.StringVal("c2"), cty.UnknownVal(cty.String))
	if planRequiresReplace(t, "celerdatabyoc_cluster_user", prior, config) {
		t.Fatal("moving to db_connection on another cluster must not replace the user either")
	}
	delete(config, "db_connection")
	for k, v := range map[string]cty.Value{"cluster_id": cty.UnknownVal(cty.String), "login_user": cty.StringVal("admin"), "login_password": cty.StringVal("pw")} {
		config[k] = v
	}
	if planRequiresReplace(t, "celerdatabyoc_cluster_user", prior, config) {
		t.Fatal("an unknown legacy cluster_id must not replace the user")
	}
}
