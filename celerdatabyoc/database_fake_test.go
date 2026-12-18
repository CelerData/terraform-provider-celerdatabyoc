package celerdatabyoc

import (
	"context"
	"testing"

	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"

	"terraform-provider-celerdatabyoc/celerdata-sdk/service/cluster"
)

// fakeDatabaseAPI answers the database role/grant calls from in-memory state and
// records every request. The embedded interface panics on anything else.
type fakeDatabaseAPI struct {
	cluster.IClusterAPI

	clusterState  cluster.ClusterState            // empty: the cluster does not exist
	clusterStates map[string]cluster.ClusterState // per-cluster override of clusterState
	getErr        error                           // returned by Get when set
	err           error                           // returned by every database call when set
	hook          func(name string) error         // when set, its result is returned by each database call

	roleExists      bool
	roleGrantExists bool
	privileges      []string
	userExists      bool
	defaultRoles    []string
	rolesUnknown    bool

	calls          []string
	callClusters   []string // the cluster of each database call, in call order
	roleReqs       []*cluster.DatabaseRoleReq
	privilegeReqs  []*cluster.DatabasePrivilegesReq
	roleGrantReqs  []*cluster.DatabaseRoleGrantReq
	defaultRoleReq []*cluster.SetDatabaseUserDefaultRolesReq
}

func newFakeDatabaseAPI() *fakeDatabaseAPI {
	return &fakeDatabaseAPI{clusterState: cluster.ClusterStateRunning}
}

func (f *fakeDatabaseAPI) Get(_ context.Context, req *cluster.GetReq) (*cluster.GetResp, error) {
	f.calls = append(f.calls, "Get")
	if f.getErr != nil {
		return nil, f.getErr
	}
	state, ok := f.clusterStates[req.ClusterID]
	if !ok {
		state = f.clusterState
	}
	if state == "" {
		return &cluster.GetResp{}, nil
	}
	return &cluster.GetResp{Cluster: &cluster.Cluster{ClusterID: req.ClusterID, ClusterName: req.ClusterID, ClusterState: state}}, nil
}

// on records the cluster of a database call, so tests can tell which cluster a
// move touched.
func (f *fakeDatabaseAPI) on(clusterID string) {
	f.callClusters = append(f.callClusters, clusterID)
}

func (f *fakeDatabaseAPI) CreateDatabaseUser(_ context.Context, req *cluster.CreateDatabaseUserReq) (*cluster.CreateDatabaseUserResp, error) {
	f.on(req.ClusterId)
	if err := f.record("CreateDatabaseUser"); err != nil {
		return nil, err
	}
	return &cluster.CreateDatabaseUserResp{}, nil
}

func (f *fakeDatabaseAPI) DropDatabaseUser(_ context.Context, req *cluster.DropDatabaseUserReq) (*cluster.DropDatabaseUserResp, error) {
	f.on(req.ClusterId)
	if err := f.record("DropDatabaseUser"); err != nil {
		return nil, err
	}
	return &cluster.DropDatabaseUserResp{}, nil
}

func (f *fakeDatabaseAPI) record(name string) error {
	f.calls = append(f.calls, name)
	if f.hook != nil {
		return f.hook(name)
	}
	return f.err
}

func (f *fakeDatabaseAPI) CreateDatabaseRole(_ context.Context, req *cluster.DatabaseRoleReq) error {
	f.on(req.ClusterId)
	f.roleReqs = append(f.roleReqs, req)
	return f.record("CreateDatabaseRole")
}

func (f *fakeDatabaseAPI) DropDatabaseRole(_ context.Context, req *cluster.DatabaseRoleReq) error {
	f.on(req.ClusterId)
	f.roleReqs = append(f.roleReqs, req)
	return f.record("DropDatabaseRole")
}

func (f *fakeDatabaseAPI) CheckDatabaseRole(_ context.Context, req *cluster.DatabaseRoleReq) (*cluster.DatabaseExistResp, error) {
	f.on(req.ClusterId)
	f.roleReqs = append(f.roleReqs, req)
	if err := f.record("CheckDatabaseRole"); err != nil {
		return nil, err
	}
	return &cluster.DatabaseExistResp{Exist: f.roleExists}, nil
}

func (f *fakeDatabaseAPI) GrantDatabasePrivileges(_ context.Context, req *cluster.DatabasePrivilegesReq) error {
	f.on(req.ClusterId)
	f.privilegeReqs = append(f.privilegeReqs, req)
	return f.record("GrantDatabasePrivileges")
}

func (f *fakeDatabaseAPI) RevokeDatabasePrivileges(_ context.Context, req *cluster.DatabasePrivilegesReq) error {
	f.on(req.ClusterId)
	f.privilegeReqs = append(f.privilegeReqs, req)
	return f.record("RevokeDatabasePrivileges")
}

func (f *fakeDatabaseAPI) GetDatabasePrivileges(_ context.Context, req *cluster.DatabasePrivilegesReq) (*cluster.GetDatabasePrivilegesResp, error) {
	f.on(req.ClusterId)
	f.privilegeReqs = append(f.privilegeReqs, req)
	if err := f.record("GetDatabasePrivileges"); err != nil {
		return nil, err
	}
	return &cluster.GetDatabasePrivilegesResp{Privileges: f.privileges}, nil
}

func (f *fakeDatabaseAPI) GrantDatabaseRole(_ context.Context, req *cluster.DatabaseRoleGrantReq) error {
	f.on(req.ClusterId)
	f.roleGrantReqs = append(f.roleGrantReqs, req)
	return f.record("GrantDatabaseRole")
}

func (f *fakeDatabaseAPI) RevokeDatabaseRole(_ context.Context, req *cluster.DatabaseRoleGrantReq) error {
	f.on(req.ClusterId)
	f.roleGrantReqs = append(f.roleGrantReqs, req)
	return f.record("RevokeDatabaseRole")
}

func (f *fakeDatabaseAPI) CheckDatabaseRoleGrant(_ context.Context, req *cluster.DatabaseRoleGrantReq) (*cluster.DatabaseExistResp, error) {
	f.on(req.ClusterId)
	f.roleGrantReqs = append(f.roleGrantReqs, req)
	if err := f.record("CheckDatabaseRoleGrant"); err != nil {
		return nil, err
	}
	return &cluster.DatabaseExistResp{Exist: f.roleGrantExists}, nil
}

func testConnection() map[string]interface{} {
	return map[string]interface{}{"cluster_id": "c1", "login_user": "admin", "login_password": "pw"}
}

var testLogin = cluster.DatabaseUserInfo{UserName: "admin", Password: "pw"}

func requireNoErrorDiags(t *testing.T, diags diag.Diagnostics) {
	t.Helper()
	if diags.HasError() {
		t.Fatalf("unexpected error diagnostics: %+v", diags)
	}
}

func hasWarning(diags diag.Diagnostics) bool {
	for _, d := range diags {
		if d.Severity == diag.Warning {
			return true
		}
	}
	return false
}

// importState runs the resource's importer for id and returns the imported data.
func importState(t *testing.T, r *schema.Resource, id string) *schema.ResourceData {
	t.Helper()
	d := r.TestResourceData()
	d.SetId(id)
	out, err := r.Importer.StateContext(context.Background(), d, nil)
	if err != nil {
		t.Fatalf("import %q: %v", id, err)
	}
	if len(out) != 1 {
		t.Fatalf("import %q returned %d states", id, len(out))
	}
	return out[0]
}

func (f *fakeDatabaseAPI) ResetDatabaseUserPassword(_ context.Context, req *cluster.ResetDatabaseUserPasswordReq) (*cluster.ResetDatabaseUserPasswordResp, error) {
	f.on(req.ClusterId)
	if err := f.record("ResetDatabaseUserPassword"); err != nil {
		return nil, err
	}
	return &cluster.ResetDatabaseUserPasswordResp{}, nil
}

func (f *fakeDatabaseAPI) SetDatabaseUserDefaultRoles(_ context.Context, req *cluster.SetDatabaseUserDefaultRolesReq) error {
	f.on(req.ClusterId)
	f.defaultRoleReq = append(f.defaultRoleReq, req)
	return f.record("SetDatabaseUserDefaultRoles")
}

func (f *fakeDatabaseAPI) CheckDatabaseUser(_ context.Context, req *cluster.CheckDatabaseUserReq) (*cluster.CheckDatabaseUserResp, error) {
	f.on(req.ClusterId)
	if err := f.record("CheckDatabaseUser"); err != nil {
		return nil, err
	}
	return &cluster.CheckDatabaseUserResp{Exist: f.userExists, DefaultRoles: f.defaultRoles, DefaultRolesKnown: !f.rolesUnknown}, nil
}
