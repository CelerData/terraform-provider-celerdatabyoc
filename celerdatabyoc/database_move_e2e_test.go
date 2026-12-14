package celerdatabyoc

import (
	"context"
	"fmt"
	"os/exec"
	"reflect"
	"regexp"
	"testing"

	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/resource"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	"github.com/hashicorp/terraform-plugin-sdk/v2/terraform"

	"terraform-provider-celerdatabyoc/celerdata-sdk/service/cluster"
)

// moveE2EConfig feeds the role's cluster id from terraform_data, whose output is
// unknown at plan time whenever it is replaced (triggers_replace changes): the same
// shape as a cluster being replaced, or a cluster id read during the apply.
func moveE2EConfig(clusterID, trigger string) string {
	return fmt.Sprintf(`
resource "terraform_data" "cluster" {
  input            = %q
  triggers_replace = %q
}

resource "celerdatabyoc_cluster_role" "r" {
  db_connection = {
    cluster_id     = terraform_data.cluster.output
    login_user     = "admin"
    login_password = "pw"
  }
  role_name = "analyst"
}
`, clusterID, trigger)
}

// TestMoveE2E runs real Terraform: a cluster id that is unknown at plan time must
// plan an in-place update (not a replacement Terraform would reject once the id is
// known), move the role when the id changes, and do nothing when it does not.
func TestMoveE2E(t *testing.T) {
	if _, err := exec.LookPath("terraform"); err != nil {
		t.Skip("terraform binary not found")
	}
	t.Setenv("CELERDATA_CLIENT_ID", "test")
	t.Setenv("CELERDATA_CLIENT_SECRET", "test")
	api := newFakeDatabaseAPI()
	api.roleExists = true

	// creates checks the clusters CreateDatabaseRole was called on, in order.
	creates := func(want ...string) resource.TestCheckFunc {
		return func(*terraform.State) error {
			var created []string
			i := 0
			for _, c := range api.calls {
				if c == "Get" {
					continue
				}
				if c == "CreateDatabaseRole" {
					created = append(created, api.callClusters[i])
				}
				i++
			}
			if !reflect.DeepEqual(created, want) {
				return fmt.Errorf("roles created in %v, want %v", created, want)
			}
			return nil
		}
	}

	resource.UnitTest(t, resource.TestCase{
		ProviderFactories: map[string]func() (*schema.Provider, error){
			"celerdatabyoc": func() (*schema.Provider, error) {
				p := Provider()
				p.ConfigureContextFunc = func(context.Context, *schema.ResourceData) (interface{}, diag.Diagnostics) {
					return api, nil
				}
				return p, nil
			},
		},
		Steps: []resource.TestStep{
			{
				Config: moveE2EConfig("c1", "a"),
				Check: resource.ComposeTestCheckFunc(
					resource.TestCheckResourceAttr("celerdatabyoc_cluster_role.r", "id", "c1/analyst"),
					creates("c1"),
				),
			},
			{
				// Unknown at plan time, then a new cluster: the role moves to c2.
				Config: moveE2EConfig("c2", "b"),
				Check: resource.ComposeTestCheckFunc(
					resource.TestCheckResourceAttr("celerdatabyoc_cluster_role.r", "id", "c2/analyst"),
					creates("c1", "c2"),
				),
			},
			{
				// Unknown at plan time, but the same cluster: nothing is created.
				Config: moveE2EConfig("c2", "c"),
				Check: resource.ComposeTestCheckFunc(
					resource.TestCheckResourceAttr("celerdatabyoc_cluster_role.r", "id", "c2/analyst"),
					creates("c1", "c2"),
				),
			},
			{
				// Known at plan time and changed: still an in-place move.
				Config: moveE2EConfig("c3", "c"),
				Check: resource.ComposeTestCheckFunc(
					resource.TestCheckResourceAttr("celerdatabyoc_cluster_role.r", "id", "c3/analyst"),
					creates("c1", "c2", "c3"),
				),
			},
		},
	})
}

func abandonE2EConfig(policy string) string {
	return fmt.Sprintf(`
resource "celerdatabyoc_cluster_role" "r" {
  db_connection = {
    cluster_id     = "c1"
    login_user     = "admin"
    login_password = "pw"
  }
  role_name       = "analyst"
  deletion_policy = %q
}
`, policy)
}

// TestAbandonE2E: on a stopped cluster a destroy fails; after switching to ABANDON
// it succeeds without any database call.
func TestAbandonE2E(t *testing.T) {
	if _, err := exec.LookPath("terraform"); err != nil {
		t.Skip("terraform binary not found")
	}
	t.Setenv("CELERDATA_CLIENT_ID", "test")
	t.Setenv("CELERDATA_CLIENT_SECRET", "test")
	api := newFakeDatabaseAPI()
	api.roleExists = true

	resource.UnitTest(t, resource.TestCase{
		ProviderFactories: map[string]func() (*schema.Provider, error){
			"celerdatabyoc": func() (*schema.Provider, error) {
				p := Provider()
				p.ConfigureContextFunc = func(context.Context, *schema.ResourceData) (interface{}, diag.Diagnostics) {
					return api, nil
				}
				return p, nil
			},
		},
		CheckDestroy: func(*terraform.State) error {
			for _, c := range api.calls {
				if c != "Get" { // refresh still reads the cluster status
					return fmt.Errorf("ABANDON destroy must make no database call, got %v", api.calls)
				}
			}
			return nil
		},
		Steps: []resource.TestStep{
			{
				Config: abandonE2EConfig("DELETE"),
			},
			{
				PreConfig:   func() { api.clusterState = cluster.ClusterStateSuspended },
				Config:      abandonE2EConfig("DELETE"),
				Destroy:     true,
				ExpectError: regexp.MustCompile(`cluster not in "running" state`),
			},
			{
				Config: abandonE2EConfig("ABANDON"),
				Check: resource.ComposeTestCheckFunc(
					resource.TestCheckResourceAttr("celerdatabyoc_cluster_role.r", "deletion_policy", "ABANDON"),
					func(*terraform.State) error { api.calls, api.callClusters = nil, nil; return nil },
				),
			},
		},
	})
}
