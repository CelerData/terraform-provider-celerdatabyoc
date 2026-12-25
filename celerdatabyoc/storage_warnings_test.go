package celerdatabyoc

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"terraform-provider-celerdatabyoc/celerdata-sdk/service/cluster"

	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	"github.com/hashicorp/terraform-plugin-sdk/v2/terraform"
)

const (
	throughputWarning = "r8g.8xlarge supports up to 10 Gbps (1250 MB/s) of EBS bandwidth, so each node will get less than 4000 MiB/s."
	iopsWarning       = "r8g.8xlarge supports up to 40000 EBS IOPS, so each node will get less than 160000 IOPS."
)

var bothWarnings = []string{throughputWarning, iopsWarning}

// requireStorageWarning fails unless diags holds no error and exactly one storage warning for
// each wanted target, each listing every server string.
func requireStorageWarnings(t *testing.T, diags diag.Diagnostics, clusterID string, targets ...string) {
	t.Helper()
	if diags.HasError() {
		t.Fatalf("a storage warning must not fail the apply, got %+v", diags)
	}
	if len(diags) != len(targets) {
		t.Fatalf("got %d diagnostics, want %d (%v): %+v", len(diags), len(targets), targets, diags)
	}
	for i, target := range targets {
		dg := diags[i]
		if dg.Severity != diag.Warning {
			t.Errorf("diagnostic %d severity = %v, want Warning", i, dg.Severity)
		}
		want := fmt.Sprintf("Storage settings exceed the instance type's EBS limits (cluster %s, %s)", clusterID, target)
		if dg.Summary != want {
			t.Errorf("diagnostic %d summary = %q, want %q", i, dg.Summary, want)
		}
		if dg.Detail != throughputWarning+"\n"+iopsWarning {
			t.Errorf("diagnostic %d detail = %q, want both server strings, one per line", i, dg.Detail)
		}
	}
}

func TestStorageWarnings(t *testing.T) {
	t.Run("nothing to report", func(t *testing.T) {
		for _, in := range [][]string{nil, {}, {"", "  "}} {
			if got := storageWarnings("c-1", "coordinator nodes", in); len(got) != 0 {
				t.Errorf("storageWarnings(%q) = %+v, want none", in, got)
			}
		}
	})

	t.Run("one warning that lists every server string", func(t *testing.T) {
		got := storageWarnings("c-1", "coordinator nodes", []string{throughputWarning, "", iopsWarning})
		requireStorageWarnings(t, got, "c-1", "coordinator nodes")
	})

	// Terraform merges warnings that share a summary and prints only the first one's detail, so
	// two targets, or two clusters, must never produce the same summary.
	t.Run("summary is unique per cluster and target", func(t *testing.T) {
		seen := map[string]bool{}
		for _, in := range [][2]string{
			{"c-1", "coordinator nodes"}, {"c-1", `warehouse "wh1"`}, {"c-1", `warehouse "wh2"`}, {"c-2", `warehouse "wh1"`},
		} {
			diags := storageWarnings(in[0], in[1], bothWarnings)
			if len(diags) != 1 {
				t.Fatalf("storageWarnings(%q, %q) returned %d diagnostics, want 1", in[0], in[1], len(diags))
			}
			summary := diags[0].Summary
			if seen[summary] {
				t.Errorf("summary %q is used twice", summary)
			}
			seen[summary] = true
		}
	})
}

// fakeStorageAPI records the storage requests the provider sends and answers each of them with
// warnings. The embedded interface covers the rest of IClusterAPI and panics if ever reached.
type fakeStorageAPI struct {
	cluster.IClusterAPI
	warnings      []string
	instanceStore map[string]bool // by instance type
	failCreate    map[string]bool // by warehouse name

	modified []*cluster.ModifyClusterVolumeReq
	scaled   []*cluster.ScaleWarehouseSizeReq
	created  []*cluster.CreateWarehouseReq
}

func (f *fakeStorageAPI) GetVmInfo(_ context.Context, req *cluster.GetVmInfoReq) (*cluster.GetVmInfoResp, error) {
	return &cluster.GetVmInfoResp{VmInfo: &cluster.VMInfo{
		VmCate: req.VmCate, MaxDataDiskCount: 16, IsInstanceStore: f.instanceStore[req.VmCate],
	}}, nil
}

// No action id is returned, so the provider has no infra action to wait for.
func (f *fakeStorageAPI) ModifyClusterVolume(_ context.Context, req *cluster.ModifyClusterVolumeReq) (*cluster.ModifyClusterVolumeResp, error) {
	f.modified = append(f.modified, req)
	return &cluster.ModifyClusterVolumeResp{Warnings: f.warnings}, nil
}

func (f *fakeStorageAPI) ScaleWarehouseSize(_ context.Context, req *cluster.ScaleWarehouseSizeReq) (*cluster.ScaleWarehouseSizeResp, error) {
	f.scaled = append(f.scaled, req)
	return &cluster.ScaleWarehouseSizeResp{ActionID: "a-scale", Warnings: f.warnings}, nil
}

func (f *fakeStorageAPI) CreateWarehouse(_ context.Context, req *cluster.CreateWarehouseReq) (*cluster.CreateWarehouseResp, error) {
	f.created = append(f.created, req)
	if f.failCreate[req.Name] {
		return nil, errors.New("quota exceeded")
	}
	return &cluster.CreateWarehouseResp{WarehouseId: "wh-" + req.Name, Warnings: f.warnings}, nil
}

func (f *fakeStorageAPI) GetState(context.Context, *cluster.GetStateReq) (*cluster.GetStateResp, error) {
	return &cluster.GetStateResp{ClusterState: string(cluster.ClusterStateRunning)}, nil
}

// noSettleDelay removes the pause the provider takes after a cluster reaches its target state.
func noSettleDelay(t *testing.T) {
	t.Helper()
	old := clusterStateSettleDelay
	clusterStateSettleDelay = 0
	t.Cleanup(func() { clusterStateSettleDelay = old })
}

// A warehouse as it is stored in state: two 1000 GB disks at 20000 IOPS / 2000 MiB/s.
func whState(prefix, name, size string) map[string]string {
	return map[string]string{
		prefix + ".name":                                    name,
		prefix + ".compute_node_size":                       size,
		prefix + ".compute_node_count":                      "3",
		prefix + ".effective_compute_node_count":            "3",
		prefix + ".expected_state":                          "Running",
		prefix + ".compute_node_volume_config.#":            "1",
		prefix + ".compute_node_volume_config.0.vol_number": "2",
		prefix + ".compute_node_volume_config.0.vol_size":   "1000",
		prefix + ".compute_node_volume_config.0.iops":       "20000",
		prefix + ".compute_node_volume_config.0.throughput": "2000",
	}
}

// whConfig is the configuration of that warehouse; volume overrides the disk arguments.
func whConfig(name, size string, volume map[string]interface{}) map[string]interface{} {
	wh := map[string]interface{}{
		"compute_node_size":  size,
		"compute_node_count": 3,
	}
	if name != "" {
		wh["name"] = name
	}
	if volume != nil {
		wh["compute_node_volume_config"] = volBlock(volume)
	}
	return wh
}

// el2Stored is an AWS elastic_cluster_v2 in state: a coordinator disk of 150 GB at 20000 IOPS /
// 2000 MiB/s, the default warehouse and the named extra warehouses.
func el2Stored(extraWarehouses ...string) *terraform.InstanceState {
	attrs := map[string]string{
		"csp":                              "aws",
		"region":                           "us-west-2",
		"cluster_name":                     "tf-test",
		"coordinator_node_size":            "m6i.4xlarge",
		"coordinator_node_volume_config.#": "1",
		"coordinator_node_volume_config.0.vol_size":         "150",
		"coordinator_node_volume_config.0.iops":             "20000",
		"coordinator_node_volume_config.0.throughput":       "2000",
		"default_warehouse.#":                               "1",
		"warehouse.#":                                       fmt.Sprint(len(extraWarehouses)),
		"warehouse_external_info.%":                         fmt.Sprint(len(extraWarehouses) + 1),
		"warehouse_external_info." + DEFAULT_WAREHOUSE_NAME: `{"id":"wh-default","is_default_warehouse":true}`,
	}
	for k, v := range whState("default_warehouse.0", DEFAULT_WAREHOUSE_NAME, "r8g.8xlarge") {
		attrs[k] = v
	}
	for i, name := range extraWarehouses {
		for k, v := range whState(fmt.Sprintf("warehouse.%d", i), name, "r8g.8xlarge") {
			attrs[k] = v
		}
		attrs["warehouse_external_info."+name] = fmt.Sprintf(`{"id":"wh-%s"}`, name)
	}
	return &terraform.InstanceState{ID: "c-1", Attributes: attrs}
}

// el2Change builds the ResourceData of an update of the elastic_cluster_v2 in state to cfg,
// without running CustomizeDiff. Arguments cfg leaves out keep what el2Stored holds, except
// `warehouse`: a stored warehouse that cfg does not list is removed.
func el2Change(t *testing.T, state *terraform.InstanceState, cfg map[string]interface{}) *schema.ResourceData {
	t.Helper()
	res := resourceElasticClusterV2()
	res.CustomizeDiff = nil

	for k, v := range map[string]interface{}{"csp": "aws", "region": "us-west-2", "cluster_name": "tf-test", "coordinator_node_size": "m6i.4xlarge"} {
		if _, ok := cfg[k]; !ok {
			cfg[k] = v
		}
	}
	// What el2Stored holds, so that a test changes only what it names.
	if _, ok := cfg["coordinator_node_volume_config"]; !ok {
		cfg["coordinator_node_volume_config"] = volBlock(map[string]interface{}{"vol_size": 150})
	}
	if _, ok := cfg["default_warehouse"]; !ok {
		cfg["default_warehouse"] = volBlock(whConfig("", "r8g.8xlarge", map[string]interface{}{"vol_number": 2, "vol_size": 1000}))
	}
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

// volumeEdits are the edits a user can make to a disk that is stored as size / 20000 IOPS /
// 2000 MiB/s, and the request each of them must produce: a field the user did not change is
// sent as 0, which the control plane reads as "keep the stored value" (contract C2).
func volumeEdits(storedSize int) []struct {
	name                               string
	volume                             map[string]interface{}
	wantSize, wantIops, wantThroughput int64
} {
	bigger := storedSize * 2
	return []struct {
		name                               string
		volume                             map[string]interface{}
		wantSize, wantIops, wantThroughput int64
	}{
		{"only vol_size, iops and throughput not in the config",
			map[string]interface{}{"vol_size": bigger}, int64(bigger), 0, 0},
		{"only vol_size, iops and throughput repeated in the config",
			map[string]interface{}{"vol_size": bigger, "iops": 20000, "throughput": 2000}, int64(bigger), 0, 0},
		{"only throughput",
			map[string]interface{}{"vol_size": storedSize, "iops": 20000, "throughput": 1500}, 0, 0, 1500},
		{"only iops",
			map[string]interface{}{"vol_size": storedSize, "iops": 30000, "throughput": 2000}, 0, 30000, 0},
		{"everything",
			map[string]interface{}{"vol_size": bigger, "iops": 80000, "throughput": 1000}, int64(bigger), 80000, 1000},
	}
}

func TestEl2CoordinatorVolumeUpdate_SendsOnlyChangedFields(t *testing.T) {
	for _, tt := range volumeEdits(150) {
		t.Run(tt.name, func(t *testing.T) {
			d := el2Change(t, el2Stored(), map[string]interface{}{
				"coordinator_node_volume_config": volBlock(tt.volume),
			})
			api := &fakeStorageAPI{}

			if diags := handleFEVolumeConfigChange(context.Background(), d, api, "c-1"); len(diags) != 0 {
				t.Fatalf("unexpected diagnostics: %+v", diags)
			}

			if len(api.modified) != 1 {
				t.Fatalf("want one ModifyClusterVolume call, got %d", len(api.modified))
			}
			req := api.modified[0]
			if req.ClusterId != "c-1" || req.Type != cluster.ClusterModuleTypeFE || req.WarehouseID != "" {
				t.Errorf("request targets %+v, want the coordinator nodes of c-1", req)
			}
			if req.VmVolSize != tt.wantSize || req.Iops != tt.wantIops || req.Throughput != tt.wantThroughput || req.VmVolNum != 0 {
				t.Errorf("sent size=%d iops=%d throughput=%d num=%d, want size=%d iops=%d throughput=%d num=0",
					req.VmVolSize, req.Iops, req.Throughput, req.VmVolNum, tt.wantSize, tt.wantIops, tt.wantThroughput)
			}
		})
	}
}

func TestEl2WarehouseVolumeUpdate_SendsOnlyChangedFields(t *testing.T) {
	for _, tt := range volumeEdits(1000) {
		tt.volume["vol_number"] = 2

		t.Run("default warehouse, "+tt.name, func(t *testing.T) {
			d := el2Change(t, el2Stored(), map[string]interface{}{
				"default_warehouse": volBlock(whConfig("", "r8g.8xlarge", tt.volume)),
			})
			api := &fakeStorageAPI{}

			if diags := handleDefaultWarehouseChange(context.Background(), d, api, "c-1", false, false); len(diags) != 0 {
				t.Fatalf("unexpected diagnostics: %+v", diags)
			}
			assertWarehouseVolumeReq(t, api, "wh-default", tt.wantSize, tt.wantIops, tt.wantThroughput)
		})

		t.Run("warehouse, "+tt.name, func(t *testing.T) {
			d := el2Change(t, el2Stored("wh1"), map[string]interface{}{
				"default_warehouse": volBlock(whConfig("", "r8g.8xlarge", map[string]interface{}{"vol_number": 2, "vol_size": 1000})),
				"warehouse":         volBlock(whConfig("wh1", "r8g.8xlarge", tt.volume)),
			})
			api := &fakeStorageAPI{}

			if diags := handleWarehousesChange(context.Background(), d, api, "c-1", false, false); len(diags) != 0 {
				t.Fatalf("unexpected diagnostics: %+v", diags)
			}
			assertWarehouseVolumeReq(t, api, "wh-wh1", tt.wantSize, tt.wantIops, tt.wantThroughput)
		})
	}

	t.Run("only vol_number", func(t *testing.T) {
		d := el2Change(t, el2Stored(), map[string]interface{}{
			"default_warehouse": volBlock(whConfig("", "r8g.8xlarge", map[string]interface{}{"vol_number": 4, "vol_size": 1000})),
		})
		api := &fakeStorageAPI{}

		if diags := handleDefaultWarehouseChange(context.Background(), d, api, "c-1", false, false); len(diags) != 0 {
			t.Fatalf("unexpected diagnostics: %+v", diags)
		}
		if len(api.modified) != 1 {
			t.Fatalf("want one ModifyClusterVolume call, got %d", len(api.modified))
		}
		if req := api.modified[0]; req.VmVolNum != 4 || req.VmVolSize != 0 || req.Iops != 0 || req.Throughput != 0 {
			t.Errorf("sent %+v, want only vm_vol_num = 4", req)
		}
	})
}

func assertWarehouseVolumeReq(t *testing.T, api *fakeStorageAPI, warehouseID string, wantSize, wantIops, wantThroughput int64) {
	t.Helper()
	if len(api.modified) != 1 {
		t.Fatalf("want one ModifyClusterVolume call, got %d", len(api.modified))
	}
	req := api.modified[0]
	if req.ClusterId != "c-1" || req.Type != cluster.ClusterModuleTypeWarehouse || req.WarehouseID != warehouseID {
		t.Errorf("request targets %+v, want warehouse %s of c-1", req, warehouseID)
	}
	if req.VmVolSize != wantSize || req.Iops != wantIops || req.Throughput != wantThroughput || req.VmVolNum != 0 {
		t.Errorf("sent size=%d iops=%d throughput=%d num=%d, want size=%d iops=%d throughput=%d num=0",
			req.VmVolSize, req.Iops, req.Throughput, req.VmVolNum, wantSize, wantIops, wantThroughput)
	}
}

func TestEl2CoordinatorVolumeUpdate_SurfacesStorageWarnings(t *testing.T) {
	d := el2Change(t, el2Stored(), map[string]interface{}{
		"coordinator_node_volume_config": volBlock(map[string]interface{}{"vol_size": 150, "iops": 80000, "throughput": 2000}),
	})
	api := &fakeStorageAPI{warnings: bothWarnings}

	diags := handleFEVolumeConfigChange(context.Background(), d, api, "c-1")

	requireStorageWarnings(t, diags, "c-1", "coordinator nodes")
}

func TestEl2DefaultWarehouseVolumeUpdate_SurfacesStorageWarnings(t *testing.T) {
	d := el2Change(t, el2Stored(), map[string]interface{}{
		"default_warehouse": volBlock(whConfig("", "r8g.8xlarge", map[string]interface{}{"vol_number": 2, "vol_size": 1000, "iops": 80000})),
	})
	api := &fakeStorageAPI{warnings: bothWarnings}

	diags := handleDefaultWarehouseChange(context.Background(), d, api, "c-1", false, false)

	requireStorageWarnings(t, diags, "c-1", `warehouse "default_warehouse"`)
}

// A warning for one warehouse used to end the loop: the warehouses after it were never updated.
func TestEl2WarehousesVolumeUpdate_WarningDoesNotStopTheOtherWarehouses(t *testing.T) {
	bigger := map[string]interface{}{"vol_number": 2, "vol_size": 2000}
	d := el2Change(t, el2Stored("wh1", "wh2"), map[string]interface{}{
		"warehouse": []interface{}{
			whConfig("wh1", "r8g.8xlarge", bigger),
			whConfig("wh2", "r8g.8xlarge", bigger),
		},
	})
	api := &fakeStorageAPI{warnings: bothWarnings}

	diags := handleWarehousesChange(context.Background(), d, api, "c-1", false, false)

	if len(api.modified) != 2 || api.modified[0].WarehouseID != "wh-wh1" || api.modified[1].WarehouseID != "wh-wh2" {
		t.Fatalf("want the volumes of wh1 and wh2 modified, got %+v", api.modified)
	}
	requireStorageWarnings(t, diags, "c-1", `warehouse "wh1"`, `warehouse "wh2"`)
}

// Moving a warehouse from an instance-store type to an EBS type sends the disk settings with the
// scale-size request, so that response can carry the warning too.
func TestEl2WarehouseScaleSize_SurfacesStorageWarnings(t *testing.T) {
	noSettleDelay(t)
	state := el2Stored("wh1")
	for k, v := range map[string]string{
		"warehouse.0.compute_node_size":            "i4i.8xlarge",
		"warehouse.0.compute_node_volume_config.#": "0",
		"warehouse_external_info.wh1":              `{"id":"wh-wh1","is_instance_store":true}`,
	} {
		state.Attributes[k] = v
	}
	for _, k := range []string{"vol_number", "vol_size", "iops", "throughput"} {
		delete(state.Attributes, "warehouse.0.compute_node_volume_config.0."+k)
	}
	d := el2Change(t, state, map[string]interface{}{
		"warehouse": volBlock(whConfig("wh1", "r8g.8xlarge", map[string]interface{}{
			"vol_number": 4, "vol_size": 20000, "iops": 80000, "throughput": 2000,
		})),
	})
	api := &fakeStorageAPI{warnings: bothWarnings, instanceStore: map[string]bool{"i4i.8xlarge": true}}

	diags := handleWarehousesChange(context.Background(), d, api, "c-1", false, false)

	if len(api.scaled) != 1 {
		t.Fatalf("want one ScaleWarehouseSize call, got %d", len(api.scaled))
	}
	if req := api.scaled[0]; req.WarehouseId != "wh-wh1" || req.VmCate != "r8g.8xlarge" ||
		req.VmVolNum != 4 || req.VmVolSize != 20000 || req.Iops != 80000 || req.Throughput != 2000 {
		t.Errorf("sent %+v, want r8g.8xlarge with 4 x 20000 GB at 80000 IOPS / 2000 MiB/s", req)
	}
	if len(api.modified) != 0 {
		t.Errorf("the disks are created by the scale-size request, got ModifyClusterVolume %+v", api.modified)
	}
	requireStorageWarnings(t, diags, "c-1", `warehouse "wh1"`)
}

func TestEl2AddWarehouses_SurfacesStorageWarnings(t *testing.T) {
	volume := map[string]interface{}{"vol_number": 2, "vol_size": 1000, "iops": 80000, "throughput": 2000}

	t.Run("on update, a warning does not stop the warehouses after it", func(t *testing.T) {
		d := el2Change(t, el2Stored(), map[string]interface{}{
			"warehouse": []interface{}{
				whConfig("wh1", "r8g.8xlarge", volume),
				whConfig("wh2", "r8g.8xlarge", volume),
			},
		})
		api := &fakeStorageAPI{warnings: bothWarnings}

		diags := handleCreateWarehouses(context.Background(), d, api, "c-1")

		if len(api.created) != 2 || api.created[0].Name != "wh1" || api.created[1].Name != "wh2" {
			t.Fatalf("want wh1 and wh2 created, got %+v", api.created)
		}
		if req := api.created[0]; req.VolumeNum != 2 || req.VolumeSizeGB != 1000 || req.Iops != 80000 || req.Throughput != 2000 {
			t.Errorf("sent %+v, want 2 x 1000 GB at 80000 IOPS / 2000 MiB/s", req)
		}
		requireStorageWarnings(t, diags, "c-1", `warehouse "wh1"`, `warehouse "wh2"`)
	})

	// The warehouse maps resourceElasticClusterV2Create hands over are the configured ones.
	newWarehouses := func(t *testing.T, names ...string) []map[string]interface{} {
		cfg := make([]interface{}, 0, len(names))
		for _, name := range names {
			cfg = append(cfg, whConfig(name, "r8g.8xlarge", volume))
		}
		d := schema.TestResourceDataRaw(t, resourceElasticClusterV2().Schema, map[string]interface{}{
			"csp": "aws", "default_warehouse": volBlock(whConfig("", "r8g.8xlarge", nil)), "warehouse": cfg,
		})
		out := make([]map[string]interface{}, 0, len(names))
		for _, wh := range d.Get("warehouse").([]interface{}) {
			out = append(out, wh.(map[string]interface{}))
		}
		return out
	}

	t.Run("on create, a warning does not stop the warehouses after it", func(t *testing.T) {
		api := &fakeStorageAPI{warnings: bothWarnings}

		diags := createWarehouses(context.Background(), api, "c-1", newWarehouses(t, "wh1", "wh2"))

		if len(api.created) != 2 {
			t.Fatalf("want wh1 and wh2 created, got %+v", api.created)
		}
		requireStorageWarnings(t, diags, "c-1", `warehouse "wh1"`, `warehouse "wh2"`)
	})

	t.Run("on create, a failure still stops and names the warehouse", func(t *testing.T) {
		api := &fakeStorageAPI{warnings: bothWarnings, failCreate: map[string]bool{"wh2": true}}

		diags := createWarehouses(context.Background(), api, "c-1", newWarehouses(t, "wh1", "wh2", "wh3"))

		if !diags.HasError() {
			t.Fatalf("want an error, got %+v", diags)
		}
		if len(api.created) != 2 {
			t.Fatalf("wh3 must not be attempted after wh2 failed, got %+v", api.created)
		}
		var errDiag diag.Diagnostic
		for _, dg := range diags {
			if dg.Severity == diag.Error {
				errDiag = dg
			}
		}
		if !strings.Contains(errDiag.Summary, "Create warehouse[wh2] failed") || !strings.Contains(errDiag.Summary, "quota exceeded") {
			t.Errorf("error summary = %q, want it to name wh2 and the cause", errDiag.Summary)
		}
	})
}
