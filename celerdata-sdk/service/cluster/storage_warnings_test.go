package cluster

import (
	"context"
	"net/http"
	"reflect"
	"testing"
)

// The control plane reports settings that exceed the instance type's baseline EBS limits as
// `"warnings": ["..."]` inside `data` of a successful response, and leaves the field out when
// there is nothing to report. Each of the four endpoints that carry it must decode both shapes.
func TestStorageWarningsDecode(t *testing.T) {
	ctx := context.Background()
	warnings := []string{
		"r8g.8xlarge supports up to 10 Gbps (1250 MB/s) of EBS bandwidth, so each node will get less than 4000 MiB/s.",
		"r8g.8xlarge supports up to 40000 EBS IOPS, so each node will get less than 160000 IOPS.",
	}
	asData := func(list []string) []interface{} {
		out := make([]interface{}, len(list))
		for i, s := range list {
			out[i] = s
		}
		return out
	}

	cases := []struct {
		name string
		path string
		// call runs the endpoint and returns the action id and the warnings it decoded.
		call func(api IClusterAPI) (string, []string, error)
	}{
		{"deploy", "/api/1.0/clusters", func(api IClusterAPI) (string, []string, error) {
			resp, err := api.Deploy(ctx, &DeployReq{ClusterConf: &ClusterConf{}})
			if err != nil {
				return "", nil, err
			}
			return resp.ActionID, resp.Warnings, nil
		}},
		{"create warehouse", "/api/1.0/warehouses", func(api IClusterAPI) (string, []string, error) {
			resp, err := api.CreateWarehouse(ctx, &CreateWarehouseReq{ClusterId: "c-1", Name: "wh1"})
			if err != nil {
				return "", nil, err
			}
			return resp.ActionID, resp.Warnings, nil
		}},
		{"modify volume", "/api/1.0/clusters/c-1/volume", func(api IClusterAPI) (string, []string, error) {
			resp, err := api.ModifyClusterVolume(ctx, &ModifyClusterVolumeReq{ClusterId: "c-1"})
			if err != nil {
				return "", nil, err
			}
			return resp.ActionID, resp.Warnings, nil
		}},
		{"scale warehouse size", "/api/1.0/warehouses/wh-1/scale-size", func(api IClusterAPI) (string, []string, error) {
			resp, err := api.ScaleWarehouseSize(ctx, &ScaleWarehouseSizeReq{WarehouseId: "wh-1"})
			if err != nil {
				return "", nil, err
			}
			return resp.ActionID, resp.Warnings, nil
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name+" with warnings", func(t *testing.T) {
			s := &databaseTestServer{data: map[string]interface{}{"action_id": "a-1", "warnings": asData(warnings)}}
			actionID, got, err := tc.call(newDatabaseTestAPI(t, s))
			if err != nil {
				t.Fatalf("a response that carries warnings must not fail: %v", err)
			}
			if s.method != http.MethodPost || s.path != tc.path {
				t.Fatalf("called %s %s, want POST %s", s.method, s.path, tc.path)
			}
			if actionID != "a-1" {
				t.Errorf("action id = %q, want a-1", actionID)
			}
			if !reflect.DeepEqual(got, warnings) {
				t.Errorf("warnings = %q, want %q", got, warnings)
			}
		})

		t.Run(tc.name+" without warnings", func(t *testing.T) {
			s := &databaseTestServer{data: map[string]interface{}{"action_id": "a-1"}}
			actionID, got, err := tc.call(newDatabaseTestAPI(t, s))
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if actionID != "a-1" {
				t.Errorf("action id = %q, want a-1", actionID)
			}
			if len(got) != 0 {
				t.Errorf("warnings = %q, want none", got)
			}
		})
	}
}
