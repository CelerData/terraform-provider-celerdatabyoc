package celerdatabyoc

import (
	"context"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	"github.com/hashicorp/terraform-plugin-sdk/v2/terraform"
)

// An update the control plane refuses changed nothing, so the state must keep the old values and
// the next plan must show the change again. The resources here have at least one argument that
// their Read cannot correct afterwards.
func TestRefusedUpdate_KeepsOldState(t *testing.T) {
	with := func(base map[string]interface{}, key string, value interface{}) map[string]interface{} {
		out := map[string]interface{}{key: value}
		for k, v := range base {
			if k != key {
				out[k] = v
			}
		}
		return out
	}
	ranger := map[string]interface{}{"name": "r", "scope": 1, "ranger_starrocks_security_xml_path": "s3://b/old.xml"}
	awsData := map[string]interface{}{"name": "c", "role_arn": "r", "instance_profile_arn": "p", "bucket_name": "b", "policy_version": "v1"}
	awsRole := map[string]interface{}{"name": "c", "role_arn": "r", "external_id": "e", "policy_version": "v1"}
	azure := map[string]interface{}{"name": "c", "application_id": "a", "directory_id": "d", "client_secret_value": "old", "ssh_key_resource_id": "k"}
	pagerDuty := map[string]interface{}{"name": "p", "integration_key": "old", "default_severity": "critical"}

	tests := []struct {
		name  string
		res   *schema.Resource
		old   map[string]interface{}
		key   string
		value interface{}
	}{
		{"ranger_config scope", resourceRangerConfig(), ranger, "scope", 0},
		{"ranger_config path", resourceRangerConfig(), ranger, "ranger_starrocks_security_xml_path", "s3://b/new.xml"},
		{"aws_data_credential", resourceDataCredential(), awsData, "policy_version", "v2"},
		{"aws_deployment_role_credential", resourceDeploymentRoleCredential(), awsRole, "policy_version", "v2"},
		{"azure_deployment_credential", azureResourceDeploymentCredential(), azure, "client_secret_value", "new"},
		{"pagerduty_integration", resourcePagerDutyIntegration(), pagerDuty, "integration_key", "new"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, calls := stubOpenAPI(t, func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(`{"code":40001,"message":"refused by the control plane"}`))
			})
			d := schema.TestResourceDataRaw(t, tt.res.Schema, tt.old)
			d.SetId("id-1")
			before := d.State()
			wanted := terraform.NewResourceConfigRaw(with(tt.old, tt.key, tt.value))
			diff, err := tt.res.Diff(context.Background(), before, wanted, c)
			if err != nil {
				t.Fatal(err)
			}
			if diff.RequiresNew() {
				t.Fatalf("changing %s must update in place, diff = %v", tt.key, diff)
			}

			after, diags := tt.res.Apply(context.Background(), before, diff, c)

			if !diags.HasError() || !strings.Contains(diags[0].Summary, "refused by the control plane") {
				t.Fatalf("diags = %v, want the control plane's refusal", diags)
			}
			if len(calls()) == 0 {
				t.Fatal("the update was never sent")
			}
			if !reflect.DeepEqual(after.Attributes, before.Attributes) {
				t.Errorf("state after a refused update:\n got %v\nwant %v", after.Attributes, before.Attributes)
			}
			if again, err := tt.res.Diff(context.Background(), after, wanted, c); err != nil || again.Empty() {
				t.Errorf("the next plan shows no change, diff = %v, err = %v", again, err)
			}
		})
	}
}
