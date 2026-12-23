package celerdatabyoc

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	"github.com/hashicorp/terraform-plugin-sdk/v2/terraform"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"terraform-provider-celerdatabyoc/celerdata-sdk/service/cluster"
)

func connectionTo(clusterID string) map[string]interface{} {
	return map[string]interface{}{"cluster_id": clusterID, "login_user": "admin", "login_password": "pw"}
}

// applyUpdate creates state from oldCfg, then applies newCfg as an update against
// api, the way Terraform does for an in-place change.
func applyUpdate(t *testing.T, r *schema.Resource, id string, oldCfg, newCfg map[string]interface{}, api *fakeDatabaseAPI) (*terraform.InstanceState, diag.Diagnostics) {
	t.Helper()
	d := schema.TestResourceDataRaw(t, r.Schema, oldCfg)
	d.SetId(id)
	st := d.State()
	diff, err := r.Diff(context.Background(), st, terraform.NewResourceConfigRaw(newCfg), nil)
	if err != nil {
		t.Fatal(err)
	}
	if diff == nil {
		t.Fatal("expected a diff")
	}
	if diff.RequiresNew() {
		t.Fatalf("a connection change must update in place, diff=%v", diff)
	}
	return r.Apply(context.Background(), st, diff, api)
}

// clusterCalls returns the database calls made against clusterID.
func (f *fakeDatabaseAPI) clusterCalls(clusterID string) []string {
	var dbCalls []string
	for _, c := range f.calls {
		if c != "Get" {
			dbCalls = append(dbCalls, c)
		}
	}
	var out []string
	for i, c := range f.callClusters {
		if c == clusterID && i < len(dbCalls) {
			out = append(out, dbCalls[i])
		}
	}
	return out
}

type moveCase struct {
	name     string
	resource func() *schema.Resource
	attrs    map[string]interface{}
	oldID    string
	newID    string
	// exists makes the fake report the object (or the user) as present.
	exists func(*fakeDatabaseAPI)
	// wantNew and wantOld are the database calls expected on c2 and c1.
	wantNew, wantOld []string
}

func moveCases() []moveCase {
	return []moveCase{
		{
			name: "role", resource: resourceClusterRole,
			attrs: map[string]interface{}{"role_name": "etl"},
			oldID: "c1/etl", newID: "c2/etl",
			exists:  func(f *fakeDatabaseAPI) { f.roleExists = true },
			wantNew: []string{"CreateDatabaseRole"}, wantOld: []string{"CheckDatabaseRole", "DropDatabaseRole"},
		},
		{
			name: "role grant", resource: resourceClusterRoleGrant,
			attrs: map[string]interface{}{"role_name": "etl", "to_user": "alice"},
			oldID: "c1/etl/user/alice", newID: "c2/etl/user/alice",
			exists:  func(f *fakeDatabaseAPI) { f.roleGrantExists = true },
			wantNew: []string{"GrantDatabaseRole"}, wantOld: []string{"CheckDatabaseRoleGrant", "RevokeDatabaseRole"},
		},
		{
			name: "grant", resource: resourceClusterGrant,
			attrs: map[string]interface{}{"to_role": "etl", "object_type": "database", "object_name": "sales", "privileges": []interface{}{"SELECT"}},
			oldID: "c1/role/etl/database///sales/false", newID: "c2/role/etl/database///sales/false",
			exists:  func(*fakeDatabaseAPI) {},
			wantNew: []string{"GrantDatabasePrivileges"}, wantOld: []string{"RevokeDatabasePrivileges"},
		},
		{
			name: "default roles", resource: resourceClusterUserDefaultRoles,
			attrs: map[string]interface{}{"user_name": "alice", "roles": []interface{}{"etl"}},
			oldID: "c1/alice", newID: "c2/alice",
			exists:  func(f *fakeDatabaseAPI) { f.userExists = true },
			wantNew: []string{"SetDatabaseUserDefaultRoles"}, wantOld: []string{"CheckDatabaseUser", "SetDatabaseUserDefaultRoles"},
		},
		{
			name: "user", resource: resourceClusterUser,
			attrs: map[string]interface{}{"user_name": "alice", "user_password": "Passw0rd!"},
			oldID: genDatabaseUserId("c1", "alice"), newID: genDatabaseUserId("c2", "alice"),
			exists:  func(f *fakeDatabaseAPI) { f.userExists = true },
			wantNew: []string{"CreateDatabaseUser"}, wantOld: []string{"CheckDatabaseUser", "DropDatabaseUser"},
		},
	}
}

func (c moveCase) configs() (map[string]interface{}, map[string]interface{}) {
	oldCfg := map[string]interface{}{"db_connection": connectionTo("c1")}
	newCfg := map[string]interface{}{"db_connection": connectionTo("c2")}
	for k, v := range c.attrs {
		oldCfg[k], newCfg[k] = v, v
	}
	return oldCfg, newCfg
}

// A new cluster id moves the object: it is created in the new cluster, removed from
// the old one, and the ID follows the new cluster.
func TestMoveToNewCluster(t *testing.T) {
	for _, c := range moveCases() {
		t.Run(c.name, func(t *testing.T) {
			api := newFakeDatabaseAPI()
			c.exists(api)
			oldCfg, newCfg := c.configs()
			st, diags := applyUpdate(t, c.resource(), c.oldID, oldCfg, newCfg, api)
			requireNoErrorDiags(t, diags)
			if hasWarning(diags) {
				t.Fatalf("unexpected warnings: %+v", diags)
			}
			if st.ID != c.newID {
				t.Fatalf("ID = %q, want %q", st.ID, c.newID)
			}
			if got := api.clusterCalls("c2"); !reflect.DeepEqual(got, c.wantNew) {
				t.Fatalf("calls on the new cluster = %v, want %v", got, c.wantNew)
			}
			if got := api.clusterCalls("c1"); !reflect.DeepEqual(got, c.wantOld) {
				t.Fatalf("calls on the old cluster = %v, want %v", got, c.wantOld)
			}
		})
	}
}

// An old cluster that is gone (the usual case: it was replaced) needs no cleanup.
func TestMoveFromGoneCluster(t *testing.T) {
	for _, c := range moveCases() {
		t.Run(c.name, func(t *testing.T) {
			api := newFakeDatabaseAPI()
			c.exists(api)
			api.clusterStates = map[string]cluster.ClusterState{"c1": ""}
			oldCfg, newCfg := c.configs()
			st, diags := applyUpdate(t, c.resource(), c.oldID, oldCfg, newCfg, api)
			requireNoErrorDiags(t, diags)
			if hasWarning(diags) {
				t.Fatalf("a gone old cluster needs no warning: %+v", diags)
			}
			if st.ID != c.newID {
				t.Fatalf("ID = %q, want %q", st.ID, c.newID)
			}
			if got := api.clusterCalls("c1"); len(got) != 0 {
				t.Fatalf("a gone old cluster must not be called, got %v", got)
			}
		})
	}
}

// An old cluster that is not running keeps the old object, with a warning.
func TestMoveFromStoppedClusterWarns(t *testing.T) {
	api := newFakeDatabaseAPI()
	api.clusterStates = map[string]cluster.ClusterState{"c1": cluster.ClusterStateSuspended}
	c := moveCases()[0]
	oldCfg, newCfg := c.configs()
	st, diags := applyUpdate(t, c.resource(), c.oldID, oldCfg, newCfg, api)
	requireNoErrorDiags(t, diags)
	if !hasWarning(diags) {
		t.Fatal("a stopped old cluster must leave a warning")
	}
	if st.ID != c.newID {
		t.Fatalf("ID = %q, want %q", st.ID, c.newID)
	}
}

// A failed cleanup of the old cluster is a warning: the object already exists in the
// new cluster.
func TestMoveCleanupFailureWarns(t *testing.T) {
	api := newFakeDatabaseAPI()
	api.roleExists = true
	c := moveCases()[0]
	oldCfg, newCfg := c.configs()
	api.hook = func(name string) error {
		if name == "DropDatabaseRole" {
			return errors.New("drop failed")
		}
		return nil
	}
	st, diags := applyUpdate(t, c.resource(), c.oldID, oldCfg, newCfg, api)
	requireNoErrorDiags(t, diags)
	if !hasWarning(diags) {
		t.Fatal("a failed cleanup must leave a warning")
	}
	if st.ID != c.newID {
		t.Fatalf("ID = %q, want %q", st.ID, c.newID)
	}
}

// A failed create in the new cluster fails the apply and keeps the old state, so the
// next plan tries the move again.
func TestMoveCreateFailureKeepsState(t *testing.T) {
	for _, c := range moveCases() {
		t.Run(c.name, func(t *testing.T) {
			api := newFakeDatabaseAPI()
			api.err = errors.New("create failed")
			oldCfg, newCfg := c.configs()
			st, diags := applyUpdate(t, c.resource(), c.oldID, oldCfg, newCfg, api)
			if !diags.HasError() {
				t.Fatal("a failed create must fail the apply")
			}
			if st.ID != c.oldID {
				t.Fatalf("ID = %q, want the old %q", st.ID, c.oldID)
			}
			if got := st.Attributes["db_connection.cluster_id"]; got != "c1" {
				t.Fatalf("state cluster_id = %q, want the old c1", got)
			}
		})
	}
}

// The new cluster must be running for a move.
func TestMoveToStoppedClusterFails(t *testing.T) {
	api := newFakeDatabaseAPI()
	api.clusterStates = map[string]cluster.ClusterState{"c2": cluster.ClusterStateSuspended}
	c := moveCases()[0]
	oldCfg, newCfg := c.configs()
	st, diags := applyUpdate(t, c.resource(), c.oldID, oldCfg, newCfg, api)
	if !diags.HasError() {
		t.Fatal("moving to a stopped cluster must fail")
	}
	requireOldState(t, st, c.oldID)
	if got := api.clusterCalls("c2"); len(got) != 0 {
		t.Fatalf("a stopped new cluster must not be called, got %v", got)
	}
}

// A new login on the same cluster makes no database call.
func TestSameClusterNewLoginMakesNoCall(t *testing.T) {
	for _, c := range moveCases() {
		t.Run(c.name, func(t *testing.T) {
			api := newFakeDatabaseAPI()
			oldCfg, newCfg := c.configs()
			newCfg["db_connection"] = map[string]interface{}{"cluster_id": "c1", "login_user": "admin", "login_password": "new"}
			st, diags := applyUpdate(t, c.resource(), c.oldID, oldCfg, newCfg, api)
			requireNoErrorDiags(t, diags)
			if len(api.callClusters) != 0 {
				t.Fatalf("a new login must make no database call, got %v", api.calls)
			}
			if st.ID != c.oldID {
				t.Fatalf("ID = %q, want %q", st.ID, c.oldID)
			}
		})
	}
}

// cluster_user moving from the legacy attributes to db_connection on another
// cluster moves the user, reading the old login from the legacy attributes.
func TestMoveClusterUserFromLegacyAttributes(t *testing.T) {
	api := newFakeDatabaseAPI()
	api.userExists = true
	oldCfg := map[string]interface{}{"cluster_id": "c1", "login_user": "admin", "login_password": "pw", "user_name": "alice", "user_password": "Passw0rd!"}
	newCfg := map[string]interface{}{"db_connection": connectionTo("c2"), "user_name": "alice", "user_password": "Passw0rd!"}
	st, diags := applyUpdate(t, resourceClusterUser(), genDatabaseUserId("c1", "alice"), oldCfg, newCfg, api)
	requireNoErrorDiags(t, diags)
	if st.ID != genDatabaseUserId("c2", "alice") {
		t.Fatalf("ID = %q, want the c2 user id", st.ID)
	}
	if got := api.clusterCalls("c1"); !reflect.DeepEqual(got, []string{"CheckDatabaseUser", "DropDatabaseUser"}) {
		t.Fatalf("calls on the old cluster = %v", got)
	}
}

// runDelete runs a resource's Delete with the fake configured by setup.
func runDelete(t *testing.T, c moveCase, setup func(*fakeDatabaseAPI)) (*fakeDatabaseAPI, diag.Diagnostics) {
	t.Helper()
	api := newFakeDatabaseAPI()
	setup(api)
	oldCfg, _ := c.configs()
	r := c.resource()
	d := schema.TestResourceDataRaw(t, r.Schema, oldCfg)
	d.SetId(c.oldID)
	return api, r.DeleteContext(context.Background(), d, api)
}

// A cluster that no longer exists (NotFound or released) means nothing is left
// to delete; a cluster that exists but is not running fails the Delete.
func TestDeleteClusterStates(t *testing.T) {
	for _, c := range moveCases() {
		t.Run(c.name+"/not found", func(t *testing.T) {
			api, diags := runDelete(t, c, func(f *fakeDatabaseAPI) { f.getErr = status.Error(codes.NotFound, "cluster not found") })
			requireNoErrorDiags(t, diags)
			if len(api.callClusters) != 0 {
				t.Fatalf("a deleted cluster must not be called, got %v", api.calls)
			}
		})
		t.Run(c.name+"/released", func(t *testing.T) {
			api, diags := runDelete(t, c, func(f *fakeDatabaseAPI) { f.clusterState = cluster.ClusterStateReleased })
			requireNoErrorDiags(t, diags)
			if len(api.callClusters) != 0 {
				t.Fatalf("a released cluster must not be called, got %v", api.calls)
			}
		})
		t.Run(c.name+"/not running", func(t *testing.T) {
			api, diags := runDelete(t, c, func(f *fakeDatabaseAPI) { f.clusterState = cluster.ClusterStateSuspended })
			if !diags.HasError() {
				t.Fatal("a cluster that is not running must fail the delete")
			}
			if len(api.callClusters) != 0 {
				t.Fatalf("a stopped cluster must not be called, got %v", api.calls)
			}
		})
		t.Run(c.name+"/other error", func(t *testing.T) {
			_, diags := runDelete(t, c, func(f *fakeDatabaseAPI) { f.getErr = errors.New("boom") })
			if !diags.HasError() {
				t.Fatal("any other error must fail the delete")
			}
		})
	}
}

// An object that is already gone counts as deleted: no DROP or REVOKE is sent.
func TestDeleteMissingObjectSucceeds(t *testing.T) {
	for _, c := range moveCases() {
		if c.name == "grant" {
			continue // the backend revokes only what is still granted
		}
		t.Run(c.name, func(t *testing.T) {
			api, diags := runDelete(t, c, func(*fakeDatabaseAPI) {})
			requireNoErrorDiags(t, diags)
			for _, call := range api.calls {
				switch call {
				case "DropDatabaseRole", "RevokeDatabaseRole", "SetDatabaseUserDefaultRoles", "DropDatabaseUser":
					t.Fatalf("a missing object must not be removed again, got %v", api.calls)
				}
			}
		})
	}
}

// A failed existence check fails the delete.
func TestDeleteCheckFailureFails(t *testing.T) {
	for _, c := range moveCases() {
		t.Run(c.name, func(t *testing.T) {
			_, diags := runDelete(t, c, func(f *fakeDatabaseAPI) { f.err = errors.New("check failed") })
			if !diags.HasError() {
				t.Fatal("a failed check must fail the delete")
			}
		})
	}
}

// Reads treat a cluster the API no longer knows as released.
func TestReadNotFoundClusterRemovesState(t *testing.T) {
	for _, c := range moveCases() {
		t.Run(c.name, func(t *testing.T) {
			api := newFakeDatabaseAPI()
			api.getErr = status.Error(codes.NotFound, "cluster not found")
			oldCfg, _ := c.configs()
			r := c.resource()
			d := schema.TestResourceDataRaw(t, r.Schema, oldCfg)
			d.SetId(c.oldID)
			requireNoErrorDiags(t, r.ReadContext(context.Background(), d, api))
			if d.Id() != "" {
				t.Fatal("a cluster that is not found must remove the resource from state")
			}
		})
	}
}

// requireOldState checks that a failed move kept the old cluster in state, so the
// next plan tries the move again.
func requireOldState(t *testing.T, st *terraform.InstanceState, oldID string) {
	t.Helper()
	if st.ID != oldID {
		t.Fatalf("ID = %q, want the old %q", st.ID, oldID)
	}
	if got := st.Attributes["db_connection.cluster_id"]; got != "c1" {
		t.Fatalf("state cluster_id = %q, want the old c1", got)
	}
}

// A privilege change that fails on a stopped cluster keeps the old privileges in
// state, so a removed privilege is still revoked by a later apply.
func TestClusterGrantUpdateOnStoppedClusterKeepsState(t *testing.T) {
	api := newFakeDatabaseAPI()
	api.clusterState = cluster.ClusterStateSuspended
	c := moveCases()[2]
	oldCfg, _ := c.configs()
	oldCfg["privileges"] = []interface{}{"SELECT", "INSERT"}
	newCfg := map[string]interface{}{}
	for k, v := range oldCfg {
		newCfg[k] = v
	}
	newCfg["privileges"] = []interface{}{"SELECT"}
	st, diags := applyUpdate(t, c.resource(), c.oldID, oldCfg, newCfg, api)
	if !diags.HasError() {
		t.Fatal("a privilege change on a stopped cluster must fail")
	}
	got := setToStrings(c.resource().Data(st).Get("privileges"))
	if len(got) != 2 {
		t.Fatalf("state privileges = %v, want the old SELECT and INSERT", got)
	}
}

// A password change that fails on a stopped cluster keeps the old password in state.
func TestClusterUserPasswordChangeOnStoppedClusterKeepsState(t *testing.T) {
	api := newFakeDatabaseAPI()
	api.clusterState = cluster.ClusterStateSuspended
	oldCfg := map[string]interface{}{"db_connection": testConnection(), "user_name": "alice", "user_password": "OldPassw0rd!"}
	newCfg := map[string]interface{}{"db_connection": testConnection(), "user_name": "alice", "user_password": "NewPassw0rd!"}
	st, diags := applyUpdate(t, resourceClusterUser(), "x", oldCfg, newCfg, api)
	if !diags.HasError() {
		t.Fatal("a password change on a stopped cluster must fail")
	}
	if got := resourceClusterUser().Data(st).Get("user_password").(string); got != "OldPassw0rd!" {
		t.Fatalf("state user_password = %q, want the old one", got)
	}
}
