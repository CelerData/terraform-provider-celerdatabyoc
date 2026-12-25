package celerdatabyoc

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"

	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	"github.com/hashicorp/terraform-plugin-sdk/v2/terraform"
)

func rangerConfigRaw() map[string]interface{} {
	return map[string]interface{}{"name": "r", "scope": 0, "ranger_starrocks_security_xml_path": "s3://b/security.xml"}
}

// refreshRangerConfig refreshes a state made from raw against a control plane that answers with
// stored.
func refreshRangerConfig(t *testing.T, raw, stored map[string]interface{}) *terraform.InstanceState {
	t.Helper()
	c, _ := stubOpenAPI(t, func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"code": 20000, "data": map[string]interface{}{"ranger_config": stored}})
	})
	r := resourceRangerConfig()
	d := schema.TestResourceDataRaw(t, r.Schema, raw)
	d.SetId("r-1")
	state, diags := r.RefreshWithoutUpgrade(context.Background(), d.State(), c)
	if diags.HasError() {
		t.Fatal(diags)
	}
	return state
}

func planRangerConfig(t *testing.T, state *terraform.InstanceState) *terraform.InstanceDiff {
	t.Helper()
	diff, err := resourceRangerConfig().Diff(context.Background(), state, terraform.NewResourceConfigRaw(rangerConfigRaw()), nil)
	if err != nil {
		t.Fatal(err)
	}
	return diff
}

// Every argument of the resource, also one added later, has to come from the control plane.
func TestRangerConfigRead_StoresEveryArgument(t *testing.T) {
	stored := map[string]interface{}{"biz_id": "r-1"}
	for key, s := range resourceRangerConfig().Schema {
		if s.Type == schema.TypeInt {
			stored[key] = 1
		} else {
			stored[key] = "stored " + key
		}
	}

	state := refreshRangerConfig(t, rangerConfigRaw(), stored)

	for key := range resourceRangerConfig().Schema {
		if got, want := state.Attributes[key], fmt.Sprint(stored[key]); got != want {
			t.Errorf("%s = %q after a refresh, the control plane has %q", key, got, want)
		}
	}
}

// A state that is ahead of the control plane, as provider versions up to 1.12.0 left it after a
// refused update, shows the change again.
func TestRangerConfigRead_StateAheadOfControlPlane(t *testing.T) {
	state := refreshRangerConfig(t, rangerConfigRaw(), map[string]interface{}{
		"biz_id": "r-1", "name": "r", "scope": 1, "ranger_starrocks_security_xml_path": "s3://b/security.xml",
	})

	diff := planRangerConfig(t, state)

	if diff.Empty() || diff.Attributes["scope"] == nil {
		t.Fatalf("diff = %v, want scope 1 -> 0", diff)
	}
	if scope := diff.Attributes["scope"]; scope.Old != "1" || scope.New != "0" || diff.RequiresNew() {
		t.Fatalf("diff = %v, want scope 1 -> 0 in place", diff)
	}
}

// The control plane leaves empty fields and scope 0 out of its answer.
func TestRangerConfigRead_SameValuesPlanNothing(t *testing.T) {
	state := refreshRangerConfig(t, rangerConfigRaw(), map[string]interface{}{
		"biz_id": "r-1", "name": "r", "account_id": "a", "ranger_starrocks_security_xml_path": "s3://b/security.xml",
	})

	if diff := planRangerConfig(t, state); !diff.Empty() {
		t.Fatalf("diff = %v, want none", diff)
	}
}

// Left out of the answer means empty or scope 0, not "unknown".
func TestRangerConfigRead_ClearedValuesAreCleared(t *testing.T) {
	raw := rangerConfigRaw()
	raw["scope"] = 1
	raw["ranger_starrocks_audit_xml_path"] = "s3://b/audit.xml"

	state := refreshRangerConfig(t, raw, map[string]interface{}{
		"biz_id": "r-1", "name": "r", "ranger_starrocks_security_xml_path": "s3://b/security.xml",
	})

	if got := state.Attributes["scope"]; got != "0" {
		t.Errorf("scope = %q, want 0", got)
	}
	if got := state.Attributes["ranger_starrocks_audit_xml_path"]; got != "" {
		t.Errorf("ranger_starrocks_audit_xml_path = %q, want it empty", got)
	}
}

func TestRangerConfigRead_GoneIsRemovedFromState(t *testing.T) {
	if state := refreshRangerConfig(t, rangerConfigRaw(), map[string]interface{}{}); state != nil {
		t.Fatalf("state = %v, want the resource removed", state)
	}
}
