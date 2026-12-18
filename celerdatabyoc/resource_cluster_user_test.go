package celerdatabyoc

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	"github.com/hashicorp/terraform-plugin-sdk/v2/terraform"

	"terraform-provider-celerdatabyoc/celerdata-sdk/service/cluster"
)

func clusterUserTestData(t *testing.T) *schema.ResourceData {
	t.Helper()
	return schema.TestResourceDataRaw(t, resourceClusterUser().Schema, map[string]interface{}{
		"db_connection": testConnection(), "user_name": "alice", "user_password": "Passw0rd!",
	})
}

func TestClusterUserCreate(t *testing.T) {
	api := newFakeDatabaseAPI()
	d := clusterUserTestData(t)
	requireNoErrorDiags(t, createDatabaseUser(context.Background(), d, api))
	if d.Id() != genDatabaseUserId("c1", "alice") {
		t.Fatalf("ID = %q", d.Id())
	}

	api = newFakeDatabaseAPI()
	api.err = errors.New("create failed")
	d = clusterUserTestData(t)
	if !createDatabaseUser(context.Background(), d, api).HasError() {
		t.Fatal("a failed create must fail")
	}

	api = newFakeDatabaseAPI()
	api.clusterState = ""
	if !createDatabaseUser(context.Background(), clusterUserTestData(t), api).HasError() {
		t.Fatal("a missing cluster must fail the create")
	}

	d = schema.TestResourceDataRaw(t, resourceClusterUser().Schema, map[string]interface{}{"user_name": "alice", "user_password": "Passw0rd!"})
	if !createDatabaseUser(context.Background(), d, newFakeDatabaseAPI()).HasError() {
		t.Fatal("a create without a connection must fail")
	}
}

func TestClusterUserRead(t *testing.T) {
	read := func(setup func(*fakeDatabaseAPI)) (*schema.ResourceData, bool, bool) {
		api := newFakeDatabaseAPI()
		setup(api)
		d := clusterUserTestData(t)
		d.SetId("x")
		diags := queryDatabaseUser(context.Background(), d, api)
		return d, diags.HasError(), hasWarning(diags)
	}

	if d, failed, _ := read(func(f *fakeDatabaseAPI) { f.userExists = true }); failed || d.Id() != genDatabaseUserId("c1", "alice") {
		t.Fatalf("an existing user must keep its state, id=%q", d.Id())
	}
	if d, failed, _ := read(func(*fakeDatabaseAPI) {}); failed || d.Id() != "" {
		t.Fatal("a missing user must be removed from state")
	}
	if d, failed, warned := read(func(f *fakeDatabaseAPI) { f.err = errors.New("Error 1045: Access denied for user 'admin'") }); failed || !warned || d.Id() != "x" {
		t.Fatal("a rejected login must keep the state with a warning")
	}
	if _, failed, _ := read(func(f *fakeDatabaseAPI) { f.err = errors.New("boom") }); !failed {
		t.Fatal("any other error must fail the read")
	}
	if d, failed, warned := read(func(f *fakeDatabaseAPI) { f.clusterState = cluster.ClusterStateSuspended }); failed || !warned || d.Id() != "x" {
		t.Fatal("a cluster that is not running must keep the state with a warning")
	}
	if _, failed, _ := read(func(f *fakeDatabaseAPI) { f.getErr = errors.New("boom") }); !failed {
		t.Fatal("a failed cluster lookup must fail the read")
	}

	d := schema.TestResourceDataRaw(t, resourceClusterUser().Schema, map[string]interface{}{"user_name": "alice", "user_password": "Passw0rd!"})
	d.SetId("x")
	diags := queryDatabaseUser(context.Background(), d, newFakeDatabaseAPI())
	if diags.HasError() || !hasWarning(diags) || d.Id() != "x" {
		t.Fatal("a read without a connection must keep the state with a warning")
	}
}

func TestClusterUserPasswordChange(t *testing.T) {
	api := newFakeDatabaseAPI()
	oldCfg := map[string]interface{}{"db_connection": testConnection(), "user_name": "alice", "user_password": "OldPassw0rd!"}
	newCfg := map[string]interface{}{"db_connection": testConnection(), "user_name": "alice", "user_password": "NewPassw0rd!"}
	st, diags := applyUpdate(t, resourceClusterUser(), "x", oldCfg, newCfg, api)
	requireNoErrorDiags(t, diags)
	if got := resourceClusterUser().Data(st).Get("user_password").(string); got != "NewPassw0rd!" {
		t.Fatalf("user_password = %q", got)
	}
	if got := api.clusterCalls("c1"); len(got) != 1 || got[0] != "ResetDatabaseUserPassword" {
		t.Fatalf("calls = %v, want one ResetDatabaseUserPassword", got)
	}

	api = newFakeDatabaseAPI()
	api.clusterState = cluster.ClusterStateSuspended
	if _, diags := applyUpdate(t, resourceClusterUser(), "x", oldCfg, newCfg, api); !diags.HasError() {
		t.Fatal("a password change on a stopped cluster must fail")
	}
}

// Moving to a cluster that no longer exists fails without touching either cluster.
func TestMoveToGoneClusterFails(t *testing.T) {
	api := newFakeDatabaseAPI()
	api.clusterStates = map[string]cluster.ClusterState{"c2": ""}
	c := moveCases()[0]
	oldCfg, newCfg := c.configs()
	st, diags := applyUpdate(t, c.resource(), c.oldID, oldCfg, newCfg, api)
	if !diags.HasError() {
		t.Fatal("moving to a cluster that does not exist must fail")
	}
	requireOldState(t, st, c.oldID)
	if len(api.callClusters) != 0 {
		t.Fatalf("no database call is expected, got %v", api.calls)
	}
}

// A failed lookup of the old cluster leaves the old object with a warning.
func TestMoveOldClusterLookupFailureWarns(t *testing.T) {
	api := newFakeDatabaseAPI()
	c := moveCases()[0]
	oldCfg, newCfg := c.configs()
	wrapped := &lookupFailingAPI{fakeDatabaseAPI: api, failOn: "c1"}
	r := c.resource()
	d := schema.TestResourceDataRaw(t, r.Schema, oldCfg)
	d.SetId(c.oldID)
	st := d.State()
	diff, err := r.Diff(context.Background(), st, terraform.NewResourceConfigRaw(newCfg), nil)
	if err != nil {
		t.Fatal(err)
	}
	newState, diags := r.Apply(context.Background(), st, diff, wrapped)
	requireNoErrorDiags(t, diags)
	if !hasWarning(diags) {
		t.Fatal("a failed lookup of the old cluster must leave a warning")
	}
	if newState.ID != c.newID {
		t.Fatalf("ID = %q, want %q", newState.ID, c.newID)
	}
}

// lookupFailingAPI fails Get for one cluster.
type lookupFailingAPI struct {
	*fakeDatabaseAPI
	failOn string
}

func (l *lookupFailingAPI) Get(ctx context.Context, req *cluster.GetReq) (*cluster.GetResp, error) {
	if req.ClusterID == l.failOn {
		return nil, errors.New("lookup failed")
	}
	return l.fakeDatabaseAPI.Get(ctx, req)
}

func TestClusterUserImportParsesID(t *testing.T) {
	d := importState(t, resourceClusterUser(), "c1/etl%2Fx")
	if got := d.Get("user_name").(string); got != "etl/x" {
		t.Fatalf("user_name = %q, want etl/x", got)
	}
	// The state keeps the ID format that create and read set.
	if d.Id() != genDatabaseUserId("c1", "etl/x") {
		t.Fatalf("id = %q, want %q", d.Id(), genDatabaseUserId("c1", "etl/x"))
	}
	for _, id := range []string{"only-one-part", genDatabaseUserId("c1", "alice"), "c1/alice/extra", "c1/", "/alice"} {
		bad := resourceClusterUser().TestResourceData()
		bad.SetId(id)
		if _, err := resourceClusterUser().Importer.StateContext(context.Background(), bad, nil); err == nil {
			t.Fatalf("import id %q must be rejected", id)
		}
	}
}

// Terraform reads right after an import; with no connection in the state yet
// the read only warns and keeps the imported state.
func TestClusterUserReadAfterImportKeepsState(t *testing.T) {
	r := resourceClusterUser()
	d := importState(t, r, "c1/alice")
	api := newFakeDatabaseAPI()
	diags := r.ReadContext(context.Background(), d, api)
	requireNoErrorDiags(t, diags)
	if !hasWarning(diags) {
		t.Fatal("a read without a connection must warn")
	}
	if d.Id() != genDatabaseUserId("c1", "alice") {
		t.Fatalf("id = %q", d.Id())
	}
	if got := d.Get(deletionPolicyKey).(string); got != deletionPolicyDelete {
		t.Fatalf("deletion_policy = %q, want %s", got, deletionPolicyDelete)
	}
	if len(api.calls) != 0 {
		t.Fatalf("calls = %v, want none", api.calls)
	}
}

func applyAfterImport(t *testing.T, cfg map[string]interface{}, api *fakeDatabaseAPI) (*terraform.InstanceState, diag.Diagnostics) {
	t.Helper()
	r := resourceClusterUser()
	st := importState(t, r, "c1/alice").State()
	diff, err := r.Diff(context.Background(), st, terraform.NewResourceConfigRaw(cfg), nil)
	if err != nil {
		t.Fatal(err)
	}
	if diff == nil || diff.RequiresNew() {
		t.Fatalf("the first apply after an import must update in place, diff=%v", diff)
	}
	return r.Apply(context.Background(), st, diff, api)
}

var importedUserConfigs = map[string]map[string]interface{}{
	"db_connection": {"db_connection": testConnection(), "user_name": "alice", "user_password": "Passw0rd!"},
	"legacy login": {"cluster_id": "c1", "login_user": "admin", "login_password": "secret",
		"user_name": "alice", "user_password": "Passw0rd!"},
}

// The first apply after an import adopts the user: it updates in place and
// sets the configured password, without creating, dropping or moving the user.
func TestClusterUserFirstApplyAfterImport(t *testing.T) {
	for name, cfg := range importedUserConfigs {
		t.Run(name, func(t *testing.T) {
			api := newFakeDatabaseAPI()
			api.userExists = true
			st, diags := applyAfterImport(t, cfg, api)
			requireNoErrorDiags(t, diags)
			want := []string{"CheckDatabaseUser", "ResetDatabaseUserPassword"}
			if calls := api.clusterCalls("c1"); len(calls) != 2 || calls[0] != want[0] || calls[1] != want[1] {
				t.Fatalf("calls = %v, want %v", calls, want)
			}
			if st.ID != genDatabaseUserId("c1", "alice") {
				t.Fatalf("id = %q", st.ID)
			}
			// The connection must reach the state, so later reads refresh the user.
			if conn, ok, err := resolveConnection(resourceClusterUser().Data(st)); err != nil || !ok || conn.ClusterID != "c1" {
				t.Fatalf("connection after apply = %+v, %v, %v", conn, ok, err)
			}
		})
	}
}

// Importing a user that does not exist fails the first apply with an error
// that names the import, instead of a failed password change.
func TestClusterUserFirstApplyAfterImportMissingUser(t *testing.T) {
	for name, cfg := range importedUserConfigs {
		t.Run(name, func(t *testing.T) {
			api := newFakeDatabaseAPI()
			_, diags := applyAfterImport(t, cfg, api)
			if !diags.HasError() || !strings.Contains(diags[0].Summary, "terraform state rm") {
				t.Fatalf("diags = %+v, want an error that suggests terraform state rm", diags)
			}
			if calls := api.clusterCalls("c1"); len(calls) != 1 || calls[0] != "CheckDatabaseUser" {
				t.Fatalf("calls = %v, want only CheckDatabaseUser", calls)
			}

			api = newFakeDatabaseAPI()
			api.err = errors.New("boom")
			if _, diags := applyAfterImport(t, cfg, api); !diags.HasError() {
				t.Fatal("a failed user check must fail the apply")
			}
		})
	}
}
