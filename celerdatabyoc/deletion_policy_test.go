package celerdatabyoc

import (
	"context"
	"strings"
	"testing"

	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	"github.com/hashicorp/terraform-plugin-sdk/v2/terraform"

	"terraform-provider-celerdatabyoc/celerdata-sdk/service/cluster"
)

func withAbandon(cfg map[string]interface{}) map[string]interface{} {
	out := map[string]interface{}{deletionPolicyKey: deletionPolicyAbandon}
	for k, v := range cfg {
		out[k] = v
	}
	return out
}

// ABANDON deletes without any API call, so a stopped cluster does not block it.
func TestDeleteAbandonMakesNoCall(t *testing.T) {
	for _, c := range moveCases() {
		t.Run(c.name, func(t *testing.T) {
			api := newFakeDatabaseAPI()
			api.clusterState = cluster.ClusterStateSuspended
			oldCfg, _ := c.configs()
			r := c.resource()
			d := schema.TestResourceDataRaw(t, r.Schema, withAbandon(oldCfg))
			d.SetId(c.oldID)
			requireNoErrorDiags(t, r.DeleteContext(context.Background(), d, api))
			if len(api.calls) != 0 {
				t.Fatalf("ABANDON must not call the API, got %v", api.calls)
			}
		})
	}
}

// ABANDON skips the old-cluster cleanup on a move.
func TestMoveAbandonSkipsCleanup(t *testing.T) {
	for _, c := range moveCases() {
		t.Run(c.name, func(t *testing.T) {
			api := newFakeDatabaseAPI()
			c.exists(api)
			oldCfg, newCfg := c.configs()
			st, diags := applyUpdate(t, c.resource(), c.oldID, withAbandon(oldCfg), withAbandon(newCfg), api)
			requireNoErrorDiags(t, diags)
			if st.ID != c.newID {
				t.Fatalf("ID = %q, want %q", st.ID, c.newID)
			}
			if len(api.clusterCalls("c2")) == 0 {
				t.Fatal("the object must still be created in the new cluster")
			}
			if got := api.clusterCalls("c1"); len(got) != 0 {
				t.Fatalf("ABANDON must leave the old cluster alone, got %v", got)
			}
		})
	}
}

// Old state gets the default on refresh, so upgrading plans no diff.
func TestDeletionPolicyBackfilledOnRead(t *testing.T) {
	for _, c := range moveCases() {
		t.Run(c.name, func(t *testing.T) {
			api := newFakeDatabaseAPI()
			c.exists(api)
			api.privileges = []string{"SELECT"} // the grant case reads them back
			oldCfg, _ := c.configs()
			r := c.resource()
			d := schema.TestResourceDataRaw(t, r.Schema, oldCfg)
			d.SetId(c.oldID)
			st := d.State()
			delete(st.Attributes, deletionPolicyKey)
			if got := r.Data(st).Get(deletionPolicyKey); got != "" {
				t.Fatalf("test setup: old state must lack deletion_policy, got %q", got)
			}

			refreshed, diags := r.RefreshWithoutUpgrade(context.Background(), st, api)
			requireNoErrorDiags(t, diags)
			if refreshed == nil {
				t.Fatal("Read must keep an object that exists")
			}
			if got := refreshed.Attributes[deletionPolicyKey]; got != deletionPolicyDelete {
				t.Fatalf("refreshed deletion_policy = %q, want %q", got, deletionPolicyDelete)
			}
			diff, err := r.Diff(context.Background(), refreshed, terraform.NewResourceConfigRaw(oldCfg), api)
			if err != nil {
				t.Fatal(err)
			}
			if diff != nil {
				if a, ok := diff.Attributes[deletionPolicyKey]; ok {
					t.Fatalf("upgrade must not plan a deletion_policy change: %+v", a)
				}
			}
		})
	}
}

func TestDeletionPolicyValidation(t *testing.T) {
	s := deletionPolicySchema()
	for _, v := range []string{deletionPolicyDelete, deletionPolicyAbandon} {
		if _, errs := s.ValidateFunc(v, deletionPolicyKey); len(errs) != 0 {
			t.Fatalf("%s must be valid: %v", v, errs)
		}
	}
	if _, errs := s.ValidateFunc("abandon", deletionPolicyKey); len(errs) == 0 {
		t.Fatal("values are case-sensitive")
	}
}

// Switching to ABANDON must work on a stopped cluster.
func TestSetAbandonOnStoppedCluster(t *testing.T) {
	for _, c := range moveCases() {
		t.Run(c.name, func(t *testing.T) {
			api := newFakeDatabaseAPI()
			api.clusterState = cluster.ClusterStateSuspended
			oldCfg, _ := c.configs()
			st, diags := applyUpdate(t, c.resource(), c.oldID, oldCfg, withAbandon(oldCfg), api)
			requireNoErrorDiags(t, diags)
			if got := st.Attributes[deletionPolicyKey]; got != deletionPolicyAbandon {
				t.Fatalf("deletion_policy = %q, want ABANDON", got)
			}
			if len(api.callClusters) != 0 {
				t.Fatalf("changing only deletion_policy must not touch the cluster, got %v", api.calls)
			}
		})
	}
}

// The DELETE error on a stopped cluster names every way out.
func TestDeleteStoppedClusterErrorHints(t *testing.T) {
	_, diags := runDelete(t, moveCases()[0], func(f *fakeDatabaseAPI) { f.clusterState = cluster.ClusterStateSuspended })
	if !diags.HasError() {
		t.Fatal("want an error")
	}
	for _, hint := range []string{"Resume the cluster", "`removed` block", "terraform state rm", "ABANDON"} {
		if !strings.Contains(diags[0].Detail, hint) {
			t.Fatalf("error detail lacks %q: %s", hint, diags[0].Detail)
		}
	}
}
