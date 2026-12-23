package celerdatabyoc

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	"github.com/hashicorp/terraform-plugin-sdk/v2/terraform"
)

// These tests run the resources' own Create and Update functions against a stub of the OpenAPI,
// to pin that a storage warning travels all the way out of an apply and stops nothing on its way.

const stubbedRefresh = "refresh is stubbed out"

// storageStub answers the calls a cluster apply makes. The four storage endpoints carry
// warnings. Reading the cluster back fails with stubbedRefresh: the final refresh of an apply is
// not what these tests are about, and it is the only error they accept.
func storageStub(warnings []string) func(w http.ResponseWriter, r *http.Request) {
	reply := func(w http.ResponseWriter, data map[string]interface{}) {
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"code": 20000, "data": data})
	}
	return func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimPrefix(r.URL.Path, "/api/1.0")
		get, post := r.Method == http.MethodGet, r.Method == http.MethodPost
		switch {
		case get && strings.HasSuffix(path, "/infra-action/state"):
			reply(w, map[string]interface{}{"infra_action_state": "Succeeded"})
		case get && strings.HasSuffix(path, "/state"):
			reply(w, map[string]interface{}{"cluster_state": "Running"})
		case get && path == "/clusters/c-1":
			_, _ = w.Write([]byte(`{"code":50000,"message":"` + stubbedRefresh + `"}`))
		case get && strings.HasPrefix(path, "/networks/"):
			reply(w, map[string]interface{}{"network": map[string]interface{}{"biz_id": "net-1"}})
		case get && path == "/vm-instance/info":
			reply(w, map[string]interface{}{"vm_info": map[string]interface{}{
				"arch": "arm64", "max_data_disk_count": 16,
				"vm_volume_infos": []interface{}{map[string]interface{}{"volume_cate": "gp3"}},
			}})
		case post && path == "/clusters":
			reply(w, map[string]interface{}{
				"cluster_id": "c-1", "action_id": "a-deploy", "default_warehouse_id": "wh-default", "warnings": warnings,
			})
		case post && path == "/warehouses":
			reply(w, map[string]interface{}{"warehouse_id": "wh-new", "warnings": warnings})
		case post && strings.HasSuffix(path, "/volume"):
			reply(w, map[string]interface{}{"action_id": "a-volume", "warnings": warnings})
		default:
			reply(w, map[string]interface{}{})
		}
	}
}

func countCalls(calls []string, want string) int {
	n := 0
	for _, c := range calls {
		if c == want {
			n++
		}
	}
	return n
}

// requireApplyWarnings checks the diagnostics of an apply: one storage warning per target, in
// order, and no error other than the stubbed refresh when refreshes is true.
func requireApplyWarnings(t *testing.T, diags diag.Diagnostics, refreshes bool, targets ...string) {
	t.Helper()
	var warnings, errs diag.Diagnostics
	for _, dg := range diags {
		if dg.Severity == diag.Error {
			errs = append(errs, dg)
		} else {
			warnings = append(warnings, dg)
		}
	}
	switch {
	case !refreshes && len(errs) != 0:
		t.Fatalf("unexpected errors: %+v", errs)
	case refreshes && (len(errs) != 1 || !strings.Contains(errs[0].Summary, stubbedRefresh)):
		t.Fatalf("want only the stubbed refresh error, got %+v", errs)
	}
	requireStorageWarnings(t, warnings, "c-1", targets...)
}

// resourceChange builds the ResourceData of an update of res from state to cfg, without running
// CustomizeDiff.
func resourceChange(t *testing.T, res *schema.Resource, state *terraform.InstanceState, cfg map[string]interface{}) *schema.ResourceData {
	t.Helper()
	res.CustomizeDiff = nil
	diff, err := res.Diff(context.Background(), state, terraform.NewResourceConfigRaw(cfg), nil)
	if err != nil {
		t.Fatalf("diff: %v", err)
	}
	d, err := schema.InternalMap(res.Schema).Data(state, diff)
	if err != nil {
		t.Fatalf("data: %v", err)
	}
	return d
}

// The arguments every cluster resource needs, as configuration and as stored state.
func clusterBaseConfig() map[string]interface{} {
	return map[string]interface{}{
		"csp": "aws", "region": "us-west-2", "cluster_name": "tf-test",
		"network_id": "net-1", "data_credential_id": "dc-1", "deployment_credential_id": "dep-1",
		"default_admin_password": "Passw0rd!",
	}
}

func clusterBaseState(extra map[string]string) *terraform.InstanceState {
	attrs := map[string]string{
		"csp": "aws", "region": "us-west-2", "cluster_name": "tf-test",
		"network_id": "net-1", "data_credential_id": "dc-1", "deployment_credential_id": "dep-1",
		"default_admin_password": "Passw0rd!", "query_port": "9030", "release_version": "stable",
		"expected_cluster_state": "Running",
	}
	for k, v := range extra {
		attrs[k] = v
	}
	return &terraform.InstanceState{ID: "c-1", Attributes: attrs}
}

func withConfig(base map[string]interface{}, extra map[string]interface{}) map[string]interface{} {
	for k, v := range extra {
		base[k] = v
	}
	return base
}

func TestElasticClusterV2Update_StorageWarningsDoNotStopTheApply(t *testing.T) {
	noSettleDelay(t)
	state := el2Stored("wh1")
	for k, v := range clusterBaseState(nil).Attributes {
		state.Attributes[k] = v
	}
	bigger := map[string]interface{}{"vol_number": 2, "vol_size": 2000}
	d := el2Change(t, state, withConfig(clusterBaseConfig(), map[string]interface{}{
		"coordinator_node_volume_config": volBlock(map[string]interface{}{"vol_size": 300}),
		"default_warehouse":              volBlock(whConfig("", "r8g.8xlarge", bigger)),
		"warehouse": []interface{}{
			whConfig("wh1", "r8g.8xlarge", bigger),
			whConfig("wh2", "r8g.8xlarge", bigger),
		},
	}))
	c, calls := stubOpenAPI(t, storageStub(bothWarnings))

	diags := resourceElasticClusterV2Update(context.Background(), d, c)

	if got := countCalls(calls(), "POST /api/1.0/clusters/c-1/volume"); got != 3 {
		t.Errorf("want the coordinator, wh1 and default warehouse volumes modified, got %d modify calls in %v", got, calls())
	}
	if got := countCalls(calls(), "POST /api/1.0/warehouses"); got != 1 {
		t.Errorf("want wh2 created, got %d create calls in %v", got, calls())
	}
	requireApplyWarnings(t, diags, true,
		"coordinator nodes", `warehouse "wh1"`, `warehouse "default_warehouse"`, `warehouse "wh2"`)
}

func TestElasticClusterV2Create_SurfacesStorageWarnings(t *testing.T) {
	noSettleDelay(t)
	volume := map[string]interface{}{"vol_number": 2, "vol_size": 20000, "iops": 80000, "throughput": 2000}
	d := schema.TestResourceDataRaw(t, resourceElasticClusterV2().Schema, withConfig(clusterBaseConfig(), map[string]interface{}{
		"coordinator_node_size": "m6i.4xlarge",
		"default_warehouse":     volBlock(whConfig("", "r8g.8xlarge", volume)),
		"warehouse":             volBlock(whConfig("wh1", "r8g.8xlarge", volume)),
	}))
	c, calls := stubOpenAPI(t, storageStub(bothWarnings))

	diags := resourceElasticClusterV2Create(context.Background(), d, c)

	if d.Id() != "c-1" {
		t.Errorf("the cluster must be in state, id = %q", d.Id())
	}
	if got := countCalls(calls(), "POST /api/1.0/warehouses"); got != 1 {
		t.Errorf("want wh1 created, got %d create calls in %v", got, calls())
	}
	requireApplyWarnings(t, diags, true, "coordinator nodes and default warehouse", `warehouse "wh1"`)
}

func TestClassicCluster_SurfacesStorageWarnings(t *testing.T) {
	noSettleDelay(t)
	nodes := map[string]interface{}{"fe_instance_type": "m6i.4xlarge", "be_instance_type": "r8g.8xlarge"}

	t.Run("create", func(t *testing.T) {
		d := schema.TestResourceDataRaw(t, resourceClassicCluster().Schema, withConfig(clusterBaseConfig(), withConfig(nodes, map[string]interface{}{
			"be_volume_config": volBlock(map[string]interface{}{"vol_number": 2, "vol_size": 20000, "iops": 80000, "throughput": 2000}),
		})))
		c, _ := stubOpenAPI(t, storageStub(bothWarnings))

		diags := resourceClusterCreate(context.Background(), d, c)

		if d.Id() != "c-1" {
			t.Errorf("the cluster must be in state, id = %q", d.Id())
		}
		requireApplyWarnings(t, diags, true, "FE and BE nodes")
	})

	t.Run("update", func(t *testing.T) {
		state := clusterBaseState(map[string]string{
			"fe_instance_type": "m6i.4xlarge", "be_instance_type": "r8g.8xlarge",
			"fe_volume_config.#": "1", "fe_volume_config.0.vol_size": "150",
			"fe_volume_config.0.iops": "20000", "fe_volume_config.0.throughput": "2000",
			"be_volume_config.#": "1", "be_volume_config.0.vol_number": "2", "be_volume_config.0.vol_size": "1000",
			"be_volume_config.0.iops": "20000", "be_volume_config.0.throughput": "2000",
		})
		d := resourceChange(t, resourceClassicCluster(), state, withConfig(clusterBaseConfig(), withConfig(nodes, map[string]interface{}{
			"fe_volume_config": volBlock(map[string]interface{}{"vol_size": 300}),
			"be_volume_config": volBlock(map[string]interface{}{"vol_number": 2, "vol_size": 2000}),
		})))
		c, calls := stubOpenAPI(t, storageStub(bothWarnings))

		diags := resourceClusterUpdate(context.Background(), d, c)

		if got := countCalls(calls(), "POST /api/1.0/clusters/c-1/volume"); got != 2 {
			t.Errorf("want the FE and BE volumes modified, got %d modify calls in %v", got, calls())
		}
		requireApplyWarnings(t, diags, false, "FE nodes", "BE nodes")
	})
}

func TestElasticCluster_SurfacesStorageWarnings(t *testing.T) {
	noSettleDelay(t)
	nodes := map[string]interface{}{"coordinator_node_size": "m6i.4xlarge", "compute_node_size": "r8g.8xlarge"}

	t.Run("create", func(t *testing.T) {
		d := schema.TestResourceDataRaw(t, resourceElasticCluster().Schema, withConfig(clusterBaseConfig(), withConfig(nodes, map[string]interface{}{
			"compute_node_volume_config": volBlock(map[string]interface{}{"vol_number": 2, "vol_size": 20000, "iops": 80000, "throughput": 2000}),
		})))
		c, _ := stubOpenAPI(t, storageStub(bothWarnings))

		diags := resourceElasticClusterCreate(context.Background(), d, c)

		if d.Id() != "c-1" {
			t.Errorf("the cluster must be in state, id = %q", d.Id())
		}
		requireApplyWarnings(t, diags, true, "coordinator and compute nodes")
	})

	t.Run("update", func(t *testing.T) {
		state := clusterBaseState(map[string]string{
			"coordinator_node_size": "m6i.4xlarge", "compute_node_size": "r8g.8xlarge",
			"coordinator_node_volume_config.#": "1", "coordinator_node_volume_config.0.vol_size": "150",
			"coordinator_node_volume_config.0.iops": "20000", "coordinator_node_volume_config.0.throughput": "2000",
			"compute_node_volume_config.#": "1", "compute_node_volume_config.0.vol_number": "2", "compute_node_volume_config.0.vol_size": "1000",
			"compute_node_volume_config.0.iops": "20000", "compute_node_volume_config.0.throughput": "2000",
		})
		d := resourceChange(t, resourceElasticCluster(), state, withConfig(clusterBaseConfig(), withConfig(nodes, map[string]interface{}{
			"coordinator_node_volume_config": volBlock(map[string]interface{}{"vol_size": 300}),
			"compute_node_volume_config":     volBlock(map[string]interface{}{"vol_number": 2, "vol_size": 2000}),
		})))
		c, calls := stubOpenAPI(t, storageStub(bothWarnings))

		diags := resourceElasticClusterUpdate(context.Background(), d, c)

		if got := countCalls(calls(), "POST /api/1.0/clusters/c-1/volume"); got != 2 {
			t.Errorf("want the coordinator and compute volumes modified, got %d modify calls in %v", got, calls())
		}
		requireApplyWarnings(t, diags, false, "coordinator nodes", "compute nodes")
	})
}

func TestClusterModifyVolumeDetail_SurfacesStorageWarnings(t *testing.T) {
	d := schema.TestResourceDataRaw(t, resourceClusterModifyVolume().Schema, map[string]interface{}{
		"cluster_id": "c-1", "node_type": "BE", "vol_size": 20000, "iops": 80000, "throughput": 2000,
	})
	c, _ := stubOpenAPI(t, storageStub(bothWarnings))

	diags := resourceClusterModifyVolumeCreate(context.Background(), d, c)

	if d.Id() != "a-volume" {
		t.Errorf("the resource must be in state under its action id, id = %q", d.Id())
	}
	if got := d.Get("result"); got != "Succeeded" {
		t.Errorf("result = %v, want Succeeded", got)
	}
	requireApplyWarnings(t, diags, false, "BE nodes")
}

// apiFailure is a rejection by the control plane: an HTTP status and the code and message of the
// response body.
type apiFailure struct {
	status, code int
	message      string
}

// withFailures answers the requests named in failures (keyed "METHOD path") with that rejection
// and hands everything else to next.
func withFailures(next func(w http.ResponseWriter, r *http.Request), failures map[string]apiFailure) func(w http.ResponseWriter, r *http.Request) {
	return func(w http.ResponseWriter, r *http.Request) {
		f, ok := failures[r.Method+" "+r.URL.Path]
		if !ok {
			next(w, r)
			return
		}
		w.WriteHeader(f.status)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"code": f.code, "message": f.message})
	}
}

// requireOnlyError fails unless diags is exactly one error whose summary is want.
func requireOnlyError(t *testing.T, diags diag.Diagnostics, want string) {
	t.Helper()
	if len(diags) != 1 || diags[0].Severity != diag.Error {
		t.Fatalf("want exactly one error, got %+v", diags)
	}
	if diags[0].Summary != want {
		t.Fatalf("error = %q, want the control plane's own words %q", diags[0].Summary, want)
	}
}

const limitViolation = "disk IOPS 25001 exceeds the maximum of 25000 allowed for a 50 GB disk (500 IOPS per GB)"

// The provider does not check IOPS or throughput itself, and plan-time parameter verification
// checks nothing, so a limit violation is found by the control plane when the request is sent.
// On create it answers with code 30000 and the reason. The user must see that reason unchanged,
// and a rejected deploy must leave nothing in state.
func TestClusterCreate_ShowsTheControlPlanesRejection(t *testing.T) {
	tooManyIops := map[string]interface{}{"vol_number": 2, "vol_size": 50, "iops": 25001}
	resources := []struct {
		name   string
		res    *schema.Resource
		cfg    map[string]interface{}
		create func(context.Context, *schema.ResourceData, interface{}) diag.Diagnostics
	}{
		{"celerdatabyoc_elastic_cluster_v2", resourceElasticClusterV2(), map[string]interface{}{
			"coordinator_node_size": "m6i.4xlarge",
			"default_warehouse":     volBlock(whConfig("", "r8g.8xlarge", tooManyIops)),
		}, resourceElasticClusterV2Create},
		{"celerdatabyoc_elastic_cluster", resourceElasticCluster(), map[string]interface{}{
			"coordinator_node_size": "m6i.4xlarge", "compute_node_size": "r8g.8xlarge",
			"compute_node_volume_config": volBlock(tooManyIops),
		}, resourceElasticClusterCreate},
		{"celerdatabyoc_classic_cluster", resourceClassicCluster(), map[string]interface{}{
			"fe_instance_type": "m6i.4xlarge", "be_instance_type": "r8g.8xlarge",
			"be_volume_config": volBlock(tooManyIops),
		}, resourceClusterCreate},
	}
	for _, tt := range resources {
		// The text must get through whatever HTTP status carries it.
		for _, status := range []int{http.StatusOK, http.StatusBadRequest} {
			t.Run(tt.name+" "+http.StatusText(status), func(t *testing.T) {
				d := schema.TestResourceDataRaw(t, tt.res.Schema, withConfig(clusterBaseConfig(), tt.cfg))
				c, calls := stubOpenAPI(t, withFailures(storageStub(nil), map[string]apiFailure{
					"POST /api/1.0/clusters": {status, 30000, limitViolation},
				}))

				diags := tt.create(context.Background(), d, c)

				requireOnlyError(t, diags, limitViolation)
				if d.Id() != "" {
					t.Errorf("a rejected deploy must leave nothing in state, id = %q", d.Id())
				}
				if got := calls(); got[len(got)-1] != "POST /api/1.0/clusters" {
					t.Errorf("nothing may follow the rejected deploy, got %v", got)
				}
			})
		}
	}
}

func TestElasticClusterV2Update_ShowsTheControlPlanesRejection(t *testing.T) {
	noSettleDelay(t)
	stored := func() *terraform.InstanceState {
		state := el2Stored()
		for k, v := range clusterBaseState(nil).Attributes {
			state.Attributes[k] = v
		}
		return state
	}

	t.Run("modify volume", func(t *testing.T) {
		d := el2Change(t, stored(), withConfig(clusterBaseConfig(), map[string]interface{}{
			"coordinator_node_volume_config": volBlock(map[string]interface{}{"vol_size": 150, "iops": 80000}),
		}))
		c, _ := stubOpenAPI(t, withFailures(storageStub(nil), map[string]apiFailure{
			"POST /api/1.0/clusters/c-1/volume": {http.StatusOK, 30000, limitViolation},
		}))

		diags := resourceElasticClusterV2Update(context.Background(), d, c)

		requireOnlyError(t, diags, limitViolation)
	})

	t.Run("new warehouse", func(t *testing.T) {
		d := el2Change(t, stored(), withConfig(clusterBaseConfig(), map[string]interface{}{
			"warehouse": volBlock(whConfig("wh1", "r8g.8xlarge", map[string]interface{}{"vol_number": 2, "vol_size": 50, "iops": 25001})),
		}))
		c, _ := stubOpenAPI(t, withFailures(storageStub(nil), map[string]apiFailure{
			"POST /api/1.0/warehouses": {http.StatusOK, 30000, limitViolation},
		}))

		diags := resourceElasticClusterV2Update(context.Background(), d, c)

		requireOnlyError(t, diags, limitViolation)
	})
}
