package celerdatabyoc

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/resource"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	"github.com/hashicorp/terraform-plugin-sdk/v2/terraform"

	"terraform-provider-celerdatabyoc/celerdata-sdk/service/cluster"
)

// These tests run the real terraform binary against an in-memory API, so they
// need no cloud account. The provider sleeps after every cluster read, so they
// take over a minute and only run on request:
//
//	TF_ACC=1 FAKE_API_TESTS=1 go test ./celerdatabyoc -run TestAccWarehousePlacement -parallel 14

// fakeAPI holds one cluster and applies placement changes the way the backend
// does, including rejecting a change that changes nothing.
type fakeAPI struct {
	mu         sync.Mutex
	unhandled  []string
	calls      []string
	fe         *cluster.Module
	warehouses []*cluster.Warehouse
}

func (f *fakeAPI) place(wh *cluster.Warehouse, policy, az string, azs []string) error {
	wh.CngroupCount = 1
	if policy == "" {
		policy = CROSSING_AZ // the backend's default on a multi-AZ network
	}
	switch policy {
	case SPECIFY_AZ:
		if az == "" {
			return fmt.Errorf("specify az is empty")
		}
	case MULTI_AZ:
		if len(azs) < 2 || len(azs) > 3 {
			return fmt.Errorf("multi_az requires 2-3 specified_azs")
		}
		wh.CngroupCount = uint32(len(azs))
	case CROSSING_AZ:
		if len(azs) == 1 || len(azs) > 3 {
			return fmt.Errorf("crossing_az requires 2-3 specified_azs")
		}
	default:
		return fmt.Errorf("distribution policy %q is invalid", policy)
	}
	wh.DistributionPolicyStr, wh.SpecifyAZ, wh.SpecifiedAZs = policy, az, azs
	return nil
}

func (f *fakeAPI) serve(method, path string, body []byte) (interface{}, error) {
	type m = map[string]interface{}
	wh := func() *cluster.Warehouse {
		for _, w := range f.warehouses {
			if strings.Contains(path, "/warehouses/"+w.Id+"/") {
				return w
			}
		}
		return nil
	}
	switch {
	case strings.HasSuffix(path, "/ping"):
		return nil, nil
	case strings.HasSuffix(path, "/vm-instance/info"):
		return m{"vm_info": m{"arch": "x86_64", "is_instance_store": false}}, nil
	case strings.Contains(path, "/networks/"):
		return m{"network": m{"biz_id": "net", "multi_az": true}}, nil
	case method == http.MethodPost && strings.HasSuffix(path, "/clusters"):
		req := &cluster.DeployReq{}
		if err := json.Unmarshal(body, req); err != nil {
			return nil, err
		}
		for _, item := range req.ClusterConf.ClusterItems {
			module := &cluster.Module{Num: item.Num, InstanceType: item.InstanceType}
			if item.Type != cluster.ClusterModuleTypeWarehouse {
				f.fe = module
				continue
			}
			w := &cluster.Warehouse{Id: "wh-0", Name: DEFAULT_WAREHOUSE_NAME, IsDefaultWarehouse: true, State: cluster.ClusterStateRunning, Module: module}
			if err := f.place(w, item.DistributionPolicy, item.SpecifyAZ, item.SpecifiedAZs); err != nil {
				return nil, err
			}
			f.warehouses = append(f.warehouses, w)
			f.calls = append(f.calls, fmt.Sprintf("deploy %s az=%s azs=%v n=%d", item.DistributionPolicy, item.SpecifyAZ, item.SpecifiedAZs, item.Num))
		}
		return m{"cluster_id": "c-1", "action_id": "act", "default_warehouse_id": "wh-0"}, nil
	case method == http.MethodPost && strings.HasSuffix(path, "/warehouses"):
		req := &cluster.CreateWarehouseReq{}
		if err := json.Unmarshal(body, req); err != nil {
			return nil, err
		}
		w := &cluster.Warehouse{Id: fmt.Sprintf("wh-%d", len(f.warehouses)), Name: req.Name, State: cluster.ClusterStateRunning,
			Module: &cluster.Module{Num: uint32(req.VmNum), InstanceType: req.VmCate}}
		if err := f.place(w, req.DistributionPolicy, req.SpecifyAZ, req.SpecifiedAZs); err != nil {
			return nil, err
		}
		f.warehouses = append(f.warehouses, w)
		f.calls = append(f.calls, fmt.Sprintf("create %s az=%s azs=%v n=%d", req.DistributionPolicy, req.SpecifyAZ, req.SpecifiedAZs, req.VmNum))
		return m{"warehouse_id": w.Id, "action_id": "act"}, nil
	case strings.HasSuffix(path, "/change-distribution"):
		req := &cluster.ChangeWarehouseDistributionReq{}
		if err := json.Unmarshal(body, req); err != nil {
			return nil, err
		}
		w := wh()
		f.calls = append(f.calls, fmt.Sprintf("change %s %s az=%s azs=%v n=%d", w.Id, req.DistributionPolicy, req.SpecifyAz, req.SpecifiedAZs, req.ComputeNodeCount))
		old := warehousePlacement{policy: w.DistributionPolicyStr, specifyAZ: w.SpecifyAZ, specifiedAZs: w.SpecifiedAZs}
		if old.equal(warehousePlacement{policy: req.DistributionPolicy, specifyAZ: req.SpecifyAz, specifiedAZs: req.SpecifiedAZs}) {
			return nil, fmt.Errorf("no change in distribution policy")
		}
		if err := f.place(w, req.DistributionPolicy, req.SpecifyAz, req.SpecifiedAZs); err != nil {
			return nil, err
		}
		if old.policy != req.DistributionPolicy {
			w.Module.Num = req.ComputeNodeCount
		} else if old.policy == MULTI_AZ {
			w.Module.Num = w.Module.Num / uint32(len(old.specifiedAZs)) * uint32(len(req.SpecifiedAZs))
		}
		return m{"infra_action_id": "act"}, nil
	case strings.HasSuffix(path, "/scale-num"):
		req := &cluster.ScaleWarehouseNumReq{}
		if err := json.Unmarshal(body, req); err != nil {
			return nil, err
		}
		w := wh()
		w.Module.Num = uint32(req.VmNum)
		f.calls = append(f.calls, fmt.Sprintf("scale %s n=%d", w.Id, req.VmNum))
		return m{"action_id": "act"}, nil
	case method == http.MethodDelete && strings.HasSuffix(path, "/clusters/c-1"):
		f.warehouses = nil
		return m{"action_id": "act"}, nil
	case strings.HasSuffix(path, "/clusters/c-1/state"):
		state := cluster.ClusterStateRunning
		if f.warehouses == nil {
			state = cluster.ClusterStateReleased
		}
		return m{"cluster_state": string(state)}, nil
	case method == http.MethodGet && strings.HasSuffix(path, "/clusters/c-1"):
		return &cluster.GetResp{Cluster: &cluster.Cluster{
			ClusterID: "c-1", ClusterName: "placement", ClusterState: cluster.ClusterStateRunning, Csp: "aws", Region: "us-west-2",
			FeModule: f.fe, NetIfaceID: "net", DeployCredID: "deploy", DataCredID: "data", QueryPort: 9030, Warehouses: f.warehouses,
		}}, nil
	case method == http.MethodGet && strings.HasSuffix(path, "/scheduling-policies"):
		return []interface{}{}, nil
	case method == http.MethodPost && strings.HasSuffix(path, "/volume/autoscaling"):
		return nil, nil // sent on every create
	case strings.HasSuffix(path, "/unlock-free-tier"):
		return nil, nil // sent on every update
	case method == http.MethodGet:
		return m{}, nil // remaining settings are all unset
	}
	f.unhandled = append(f.unhandled, method+" "+path)
	return m{}, nil
}

func (f *fakeAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	if strings.HasSuffix(r.URL.Path, "/token") {
		fmt.Fprint(w, `{"access_token":"t","token_type":"Bearer","expires_in":3600}`)
		return
	}
	var body json.RawMessage
	_ = json.NewDecoder(r.Body).Decode(&body)
	data, err := f.serve(r.Method, r.URL.Path, body)
	if err != nil {
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"code": 30000, "message": err.Error()})
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]interface{}{"code": 20000, "data": data})
}

// wantCalls checks the placement calls made since the previous check, in any
// order: which warehouse goes first does not matter.
func (f *fakeAPI) wantCalls(want ...string) resource.TestCheckFunc {
	return func(*terraform.State) error {
		f.mu.Lock()
		defer f.mu.Unlock()
		got := f.calls
		f.calls = nil
		if len(f.unhandled) > 0 {
			return fmt.Errorf("unexpected requests: %v", f.unhandled)
		}
		want = append([]string(nil), want...)
		sort.Strings(got)
		sort.Strings(want)
		if len(got) == 0 && len(want) == 0 {
			return nil
		}
		if !reflect.DeepEqual(got, want) {
			return fmt.Errorf("API calls:\n got %q\nwant %q", got, want)
		}
		return nil
	}
}

type placementStep struct {
	placement string // attributes of every warehouse block
	count     int
	calls     []string
	err       string
}

const (
	legacySingle   = `distribution_policy = "specify_az"` + "\n" + `specify_az = "us-west-2a"`
	legacyMulti    = `distribution_policy = "multi_az"` + "\n" + `specified_azs = ["us-west-2a", "us-west-2b"]`
	legacyCrossing = `distribution_policy = "crossing_az"`
	groupOne       = `deployment_mode = "Group"` + "\n" + `specified_azs = ["us-west-2a"]`
	groupTwo       = `deployment_mode = "Group"` + "\n" + `specified_azs = ["us-west-2a", "us-west-2b"]`
	groupThree     = `deployment_mode = "Group"` + "\n" + `specified_azs = ["us-west-2a", "us-west-2b", "us-west-2c"]`
	nodeMode       = `deployment_mode = "Node"`
	nodeTwo        = `deployment_mode = "Node"` + "\n" + `specified_azs = ["us-west-2a", "us-west-2b"]`
	nodeThree      = `deployment_mode = "Node"` + "\n" + `specified_azs = ["us-west-2a", "us-west-2b", "us-west-2c"]`
)

func runPlacementSteps(t *testing.T, steps ...placementStep) {
	t.Helper()
	if os.Getenv("FAKE_API_TESTS") == "" {
		t.Skip("set TF_ACC=1 and FAKE_API_TESTS=1 to run")
	}
	api := &fakeAPI{}
	srv := httptest.NewServer(api)
	t.Cleanup(srv.Close)

	tc := resource.TestCase{
		ProviderFactories: map[string]func() (*schema.Provider, error){
			"celerdatabyoc": func() (*schema.Provider, error) {
				p := Provider()
				// host only accepts celerdata.com; the fake API is on localhost.
				p.Schema["host"].ValidateFunc = nil
				p.Schema["host"].ValidateDiagFunc = nil
				return p, nil
			},
		},
	}
	for _, s := range steps {
		wh := fmt.Sprintf("compute_node_size = \"m6i.xlarge\"\ncompute_node_count = %d\n%s", s.count, s.placement)
		step := resource.TestStep{Config: fmt.Sprintf(`
provider "celerdatabyoc" {
  host          = %q
  client_id     = "id"
  client_secret = "secret"
}
resource "celerdatabyoc_elastic_cluster_v2" "c" {
  cluster_name             = "placement"
  csp                      = "aws"
  region                   = "us-west-2"
  coordinator_node_size    = "m6i.xlarge"
  coordinator_node_count   = 3
  deployment_credential_id = "deploy"
  data_credential_id       = "data"
  network_id               = "net"
  default_admin_password   = "Passw0rd@123"
  expected_cluster_state   = "Running"
  query_port               = 9030
  default_warehouse {
    %s
  }
  warehouse {
    name = "wh1"
    %s
  }
}`, srv.URL, wh, wh)}
		if s.err != "" {
			step.ExpectError = regexp.MustCompile(s.err)
			step.PlanOnly = true
		} else {
			// The framework also fails the step if a second plan is not empty.
			step.Check = api.wantCalls(s.calls...)
		}
		tc.Steps = append(tc.Steps, step)
	}
	resource.ParallelTest(t, tc)
}

func TestAccWarehousePlacementMigrateSingleAZ(t *testing.T) {
	runPlacementSteps(t,
		placementStep{placement: legacySingle, count: 2, calls: []string{
			"deploy specify_az az=us-west-2a azs=[] n=2", "create specify_az az=us-west-2a azs=[] n=2"}},
		placementStep{placement: groupOne, count: 2},
	)
}

func TestAccWarehousePlacementMigrateMultiAZ(t *testing.T) {
	runPlacementSteps(t,
		placementStep{placement: legacyMulti, count: 2, calls: []string{
			"deploy multi_az az= azs=[us-west-2a us-west-2b] n=2", "create multi_az az= azs=[us-west-2a us-west-2b] n=2"}},
		placementStep{placement: groupTwo, count: 2},
		placementStep{placement: `deployment_mode = "Group"` + "\n" + `specified_azs = ["us-west-2b", "us-west-2a"]`, count: 2},
	)
}

func TestAccWarehousePlacementMigrateCrossingAZ(t *testing.T) {
	runPlacementSteps(t,
		placementStep{placement: legacyCrossing, count: 3, calls: []string{
			"deploy crossing_az az= azs=[] n=3", "create crossing_az az= azs=[] n=3"}},
		placementStep{placement: nodeMode, count: 3},
	)
}

func TestAccWarehousePlacementMigrateAndScale(t *testing.T) {
	runPlacementSteps(t,
		placementStep{placement: legacyMulti, count: 2, calls: []string{
			"deploy multi_az az= azs=[us-west-2a us-west-2b] n=2", "create multi_az az= azs=[us-west-2a us-west-2b] n=2"}},
		placementStep{placement: groupTwo, count: 4, calls: []string{"scale wh-0 n=4", "scale wh-1 n=4"}},
	)
}

func TestAccWarehousePlacementGroupOneToTwo(t *testing.T) {
	runPlacementSteps(t,
		placementStep{placement: groupOne, count: 1, calls: []string{
			"deploy specify_az az=us-west-2a azs=[] n=1", "create specify_az az=us-west-2a azs=[] n=1"}},
		placementStep{placement: groupTwo, count: 3, err: `positive\s+multiple\s+of\s+len\(specified_azs\)`},
		placementStep{placement: groupTwo, count: 4, err: `requires\s+compute_node_count\s+to\s+be\s+2`},
		placementStep{placement: groupTwo, count: 2, calls: []string{
			"change wh-0 multi_az az= azs=[us-west-2a us-west-2b] n=2", "change wh-1 multi_az az= azs=[us-west-2a us-west-2b] n=2"}},
	)
}

func TestAccWarehousePlacementGroupTwoToThree(t *testing.T) {
	runPlacementSteps(t,
		placementStep{placement: groupTwo, count: 2, calls: []string{
			"deploy multi_az az= azs=[us-west-2a us-west-2b] n=2", "create multi_az az= azs=[us-west-2a us-west-2b] n=2"}},
		placementStep{placement: groupThree, count: 3, calls: []string{
			"change wh-0 multi_az az= azs=[us-west-2a us-west-2b us-west-2c] n=3", "change wh-1 multi_az az= azs=[us-west-2a us-west-2b us-west-2c] n=3"}},
	)
}

func TestAccWarehousePlacementGroupToNode(t *testing.T) {
	runPlacementSteps(t,
		placementStep{placement: groupTwo, count: 4, calls: []string{
			"deploy multi_az az= azs=[us-west-2a us-west-2b] n=4", "create multi_az az= azs=[us-west-2a us-west-2b] n=4"}},
		placementStep{placement: nodeMode, count: 4, calls: []string{
			"change wh-0 crossing_az az= azs=[] n=4", "change wh-1 crossing_az az= azs=[] n=4"}},
	)
}

// Moving the AZs of a Node warehouse keeps its node count, so a new count in the
// same apply still has to be scaled.
func TestAccWarehousePlacementNodeAZs(t *testing.T) {
	runPlacementSteps(t,
		placementStep{placement: nodeTwo, count: 3, calls: []string{
			"deploy crossing_az az= azs=[us-west-2a us-west-2b] n=3", "create crossing_az az= azs=[us-west-2a us-west-2b] n=3"}},
		placementStep{placement: nodeThree, count: 4, calls: []string{
			"change wh-0 crossing_az az= azs=[us-west-2a us-west-2b us-west-2c] n=4", "change wh-1 crossing_az az= azs=[us-west-2a us-west-2b us-west-2c] n=4",
			"scale wh-0 n=4", "scale wh-1 n=4"}},
		placementStep{placement: nodeMode, count: 4},
		placementStep{placement: nodeThree, count: 4},
		placementStep{placement: nodeTwo, count: 4, calls: []string{
			"change wh-0 crossing_az az= azs=[us-west-2a us-west-2b] n=4", "change wh-1 crossing_az az= azs=[us-west-2a us-west-2b] n=4"}},
		placementStep{placement: nodeMode, count: 4, calls: []string{
			"change wh-0 crossing_az az= azs=[] n=4", "change wh-1 crossing_az az= azs=[] n=4"}},
	)
}

func TestAccWarehousePlacementGroupToNodeTwoAZs(t *testing.T) {
	runPlacementSteps(t,
		placementStep{placement: groupTwo, count: 4, calls: []string{
			"deploy multi_az az= azs=[us-west-2a us-west-2b] n=4", "create multi_az az= azs=[us-west-2a us-west-2b] n=4"}},
		placementStep{placement: nodeTwo, count: 3, calls: []string{
			"change wh-0 crossing_az az= azs=[us-west-2a us-west-2b] n=3", "change wh-1 crossing_az az= azs=[us-west-2a us-west-2b] n=3"}},
	)
}

// Dropping specified_azs from the block, rather than setting it to [], must
// take it out of the plan in the deprecated form too.
func TestAccWarehousePlacementLegacyMultiToSingleAZ(t *testing.T) {
	runPlacementSteps(t,
		placementStep{placement: legacyMulti, count: 2, calls: []string{
			"deploy multi_az az= azs=[us-west-2a us-west-2b] n=2", "create multi_az az= azs=[us-west-2a us-west-2b] n=2"}},
		placementStep{placement: legacySingle, count: 1, calls: []string{
			"change wh-0 specify_az az=us-west-2a azs=[] n=1", "change wh-1 specify_az az=us-west-2a azs=[] n=1"}},
	)
}

func TestAccWarehousePlacementNodeToGroup(t *testing.T) {
	runPlacementSteps(t,
		placementStep{placement: nodeMode, count: 3, calls: []string{
			"deploy crossing_az az= azs=[] n=3", "create crossing_az az= azs=[] n=3"}},
		placementStep{placement: groupOne, count: 3, calls: []string{
			"change wh-0 specify_az az=us-west-2a azs=[] n=3", "change wh-1 specify_az az=us-west-2a azs=[] n=3"}},
	)
}

// A block that declares no placement keeps the one the backend gave it, and can
// take up deployment_mode later without moving a node.
func TestAccWarehousePlacementUndeclared(t *testing.T) {
	runPlacementSteps(t,
		placementStep{placement: ``, count: 3, calls: []string{
			"deploy  az= azs=[] n=3", "create  az= azs=[] n=3"}},
		placementStep{placement: nodeMode, count: 3},
		placementStep{placement: ``, count: 4, calls: []string{"scale wh-0 n=4", "scale wh-1 n=4"}},
	)
}

// The AZs of a Node warehouse do not show in the deprecated form, so naming
// them is a change the API answers with "no change".
func TestAccWarehousePlacementLegacyCrossingSubset(t *testing.T) {
	runPlacementSteps(t,
		placementStep{placement: nodeTwo, count: 3, calls: []string{
			"deploy crossing_az az= azs=[us-west-2a us-west-2b] n=3", "create crossing_az az= azs=[us-west-2a us-west-2b] n=3"}},
		placementStep{placement: ``, count: 3},
		placementStep{placement: nodeTwo, count: 3, calls: []string{
			"change wh-0 crossing_az az= azs=[us-west-2a us-west-2b] n=3", "change wh-1 crossing_az az= azs=[us-west-2a us-west-2b] n=3"}},
	)
}

func TestAccWarehousePlacementRejected(t *testing.T) {
	runPlacementSteps(t,
		placementStep{placement: `deployment_mode = "group"`, count: 1, err: `expected`},
		placementStep{placement: `deployment_mode = "Group"`, count: 1, err: `must\s+contain\s+1\s+to\s+3\s+AZs`},
		placementStep{placement: nodeMode + "\n" + `specified_azs = ["us-west-2a"]`, count: 2, err: `must\s+contain\s+2\s+or\s+3\s+AZs`},
		placementStep{placement: groupTwo + "\n" + `distribution_policy = "multi_az"`, count: 2, err: `cannot\s+be\s+used\s+together`},
	)
}
