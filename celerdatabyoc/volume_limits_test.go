package celerdatabyoc

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"terraform-provider-celerdatabyoc/celerdata-sdk/client"
	"terraform-provider-celerdatabyoc/celerdata-sdk/config"

	"github.com/hashicorp/go-cty/cty"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	"github.com/hashicorp/terraform-plugin-sdk/v2/terraform"
)

func volBlock(kv map[string]interface{}) []interface{} {
	return []interface{}{kv}
}

// Every `vol_size` argument of the cluster resources must accept the AWS gp3 limit at schema
// level; the bound of the cluster's own cloud is applied in CustomizeDiff.
func TestClusterResources_VolSizeSchemaAcceptsGp3Limit(t *testing.T) {
	nested := func(s *schema.Schema, key string) *schema.Schema {
		return s.Elem.(*schema.Resource).Schema[key]
	}
	v2 := resourceElasticClusterV2().Schema
	v1 := resourceElasticCluster().Schema
	classic := resourceClassicCluster().Schema

	fields := map[string]*schema.Schema{
		"elastic_cluster_v2 coordinator_node_volume_config": nested(v2["coordinator_node_volume_config"], "vol_size"),
		"elastic_cluster_v2 default_warehouse":              nested(nested(v2["default_warehouse"], "compute_node_volume_config"), "vol_size"),
		"elastic_cluster_v2 warehouse":                      nested(nested(v2["warehouse"], "compute_node_volume_config"), "vol_size"),
		"elastic_cluster coordinator_node_volume_config":    nested(v1["coordinator_node_volume_config"], "vol_size"),
		"elastic_cluster compute_node_volume_config":        nested(v1["compute_node_volume_config"], "vol_size"),
		"classic_cluster fe_volume_config":                  nested(classic["fe_volume_config"], "vol_size"),
		"classic_cluster be_volume_config":                  nested(classic["be_volume_config"], "vol_size"),
	}
	for name, s := range fields {
		if s == nil || s.ValidateDiagFunc == nil {
			t.Errorf("%s: vol_size has no validator", name)
			continue
		}
		if diags := s.ValidateDiagFunc(65536, cty.Path{}); diags.HasError() {
			t.Errorf("%s: vol_size = 65536 rejected: %s", name, diags[0].Detail)
		}
		if diags := s.ValidateDiagFunc(65537, cty.Path{}); !diags.HasError() {
			t.Errorf("%s: vol_size = 65537 accepted", name)
		}
	}

	autoscaling := v2["coordinator_node_volume_autoscaling"]
	for _, key := range []string{"max_size_per_node", "expansion_step_per_node"} {
		s := nested(autoscaling, key)
		if diags := s.ValidateDiagFunc(65536, cty.Path{}); diags.HasError() {
			t.Errorf("coordinator_node_volume_autoscaling.%s = 65536 rejected: %s", key, diags[0].Detail)
		}
		if diags := s.ValidateDiagFunc(65537, cty.Path{}); !diags.HasError() {
			t.Errorf("coordinator_node_volume_autoscaling.%s = 65537 accepted", key)
		}
	}
}

func TestCheckEl2VolumeSizeLimits(t *testing.T) {
	// raw builds an elastic_cluster_v2 config whose four size arguments are 100 GB unless overridden.
	raw := func(csp string, override func(coordinator, autoscaling, defaultWh, wh map[string]interface{})) map[string]interface{} {
		coordinator := map[string]interface{}{"vol_size": 100}
		autoscaling := map[string]interface{}{"max_size_per_node": 500, "expansion_step_per_node": 50}
		defaultWh := map[string]interface{}{"vol_size": 100}
		wh := map[string]interface{}{"vol_size": 100}
		if override != nil {
			override(coordinator, autoscaling, defaultWh, wh)
		}
		return map[string]interface{}{
			"csp":                                 csp,
			"coordinator_node_volume_config":      volBlock(coordinator),
			"coordinator_node_volume_autoscaling": volBlock(autoscaling),
			"default_warehouse": volBlock(map[string]interface{}{
				"compute_node_size":          "m6i.4xlarge",
				"compute_node_volume_config": volBlock(defaultWh),
			}),
			"warehouse": volBlock(map[string]interface{}{
				"name":                       "wh1",
				"compute_node_size":          "m6i.4xlarge",
				"compute_node_volume_config": volBlock(wh),
			}),
		}
	}

	tests := []struct {
		name        string
		raw         map[string]interface{}
		errContains []string // nil: no error
	}{
		{"aws, everything at the gp3 limit", raw("aws", func(c, a, d, w map[string]interface{}) {
			c["vol_size"], d["vol_size"], w["vol_size"] = 65536, 65536, 65536
			a["max_size_per_node"], a["expansion_step_per_node"] = 65536, 65536
		}), nil},
		{"azure at 16000", raw("azure", func(c, a, d, w map[string]interface{}) {
			c["vol_size"], d["vol_size"], w["vol_size"] = 16000, 16000, 16000
			a["max_size_per_node"], a["expansion_step_per_node"] = 16000, 16000
		}), nil},
		{"gcp at 16000", raw("gcp", func(c, a, d, w map[string]interface{}) {
			c["vol_size"], d["vol_size"], w["vol_size"] = 16000, 16000, 16000
		}), nil},
		{"azure coordinator above 16000", raw("azure", func(c, _, _, _ map[string]interface{}) {
			c["vol_size"] = 16001
		}), []string{"`coordinator_node_volume_config.vol_size`", "16001", "16000", "azure"}},
		{"gcp default warehouse above 16000", raw("gcp", func(_, _, d, _ map[string]interface{}) {
			d["vol_size"] = 20000
		}), []string{"`default_warehouse.compute_node_volume_config.vol_size`", "20000", "16000", "gcp"}},
		{"azure warehouse above 16000", raw("azure", func(_, _, _, w map[string]interface{}) {
			w["vol_size"] = 20000
		}), []string{`warehouse "wh1"`, "`compute_node_volume_config.vol_size`", "20000", "16000"}},
		{"gcp autoscaling maximum above 16000", raw("gcp", func(_, a, _, _ map[string]interface{}) {
			a["max_size_per_node"] = 32000
		}), []string{"`coordinator_node_volume_autoscaling.max_size_per_node`", "32000", "16000", "gcp"}},
		{"gcp autoscaling step above 16000", raw("gcp", func(_, a, _, _ map[string]interface{}) {
			a["expansion_step_per_node"] = 32000
		}), []string{"`coordinator_node_volume_autoscaling.expansion_step_per_node`", "32000", "16000", "gcp"}},
		{"no volume blocks at all", map[string]interface{}{
			"csp":               "azure",
			"default_warehouse": volBlock(map[string]interface{}{"compute_node_size": "Standard_D8s_v5"}),
		}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := schema.TestResourceDataRaw(t, resourceElasticClusterV2().Schema, tt.raw)
			err := checkEl2VolumeSizeLimits(d)
			assertLimitError(t, err, tt.errContains)
		})
	}
}

func TestCheckVolumeConfigSizeLimits(t *testing.T) {
	tests := []struct {
		name        string
		res         *schema.Resource
		blocks      []string
		csp         string
		block       string
		size        int
		errContains []string
	}{
		{"classic aws be at the gp3 limit", resourceClassicCluster(), []string{"fe_volume_config", "be_volume_config"},
			"aws", "be_volume_config", 65536, nil},
		{"classic azure fe above 16000", resourceClassicCluster(), []string{"fe_volume_config", "be_volume_config"},
			"azure", "fe_volume_config", 16001, []string{"`fe_volume_config.vol_size`", "16001", "16000", "azure"}},
		{"classic gcp be above 16000", resourceClassicCluster(), []string{"fe_volume_config", "be_volume_config"},
			"gcp", "be_volume_config", 16001, []string{"`be_volume_config.vol_size`", "16001", "16000", "gcp"}},
		{"elastic aws compute at the gp3 limit", resourceElasticCluster(), []string{"coordinator_node_volume_config", "compute_node_volume_config"},
			"aws", "compute_node_volume_config", 65536, nil},
		{"elastic azure coordinator above 16000", resourceElasticCluster(), []string{"coordinator_node_volume_config", "compute_node_volume_config"},
			"azure", "coordinator_node_volume_config", 16001, []string{"`coordinator_node_volume_config.vol_size`", "16001", "16000"}},
		{"elastic gcp compute above 16000", resourceElasticCluster(), []string{"coordinator_node_volume_config", "compute_node_volume_config"},
			"gcp", "compute_node_volume_config", 16001, []string{"`compute_node_volume_config.vol_size`", "16001", "16000"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := schema.TestResourceDataRaw(t, tt.res.Schema, map[string]interface{}{
				"csp":    tt.csp,
				tt.block: volBlock(map[string]interface{}{"vol_size": tt.size}),
			})
			err := checkVolumeConfigSizeLimits(d, tt.blocks...)
			assertLimitError(t, err, tt.errContains)
		})
	}
}

func assertLimitError(t *testing.T, err error, errContains []string) {
	t.Helper()
	if errContains == nil {
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		return
	}
	if err == nil {
		t.Fatalf("expected an error mentioning %q, got nil", errContains)
	}
	for _, want := range errContains {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %q", err.Error(), want)
		}
	}
}

// stubOpenAPI serves the token endpoint and hands every other request to handle. It returns a
// client for it and a function that lists the API paths that were called.
func stubOpenAPI(t *testing.T, handle func(w http.ResponseWriter, r *http.Request)) (*client.CelerdataClient, func() []string) {
	t.Helper()
	var mu sync.Mutex
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/token") {
			_, _ = w.Write([]byte(`{"access_token":"t","token_type":"Bearer","expires_in":3600}`))
			return
		}
		mu.Lock()
		paths = append(paths, r.Method+" "+r.URL.Path)
		mu.Unlock()
		handle(w, r)
	}))
	t.Cleanup(srv.Close)
	// The client's default of 15 requests a second would make an apply with a dozen calls take
	// most of a second.
	c, err := client.New(&config.Config{Host: srv.URL, ClientID: "id", ClientSecret: "secret", RetryTimeoutSeconds: 1, RateLimitPerSecond: 1000})
	if err != nil {
		t.Fatal(err)
	}
	return c, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), paths...)
	}
}

// The per-cloud bound is part of each cluster resource's CustomizeDiff, and it is checked before
// the plan asks the control plane anything.
func TestClusterResources_CustomizeDiffEnforcesCloudVolumeLimit(t *testing.T) {
	tests := []struct {
		name string
		res  *schema.Resource
		raw  map[string]interface{}
		want string
	}{
		{"celerdatabyoc_elastic_cluster_v2", resourceElasticClusterV2(), map[string]interface{}{
			"csp": "azure", "region": "eastus", "coordinator_node_size": "Standard_D8s_v5",
			"default_warehouse": volBlock(map[string]interface{}{
				"compute_node_size":          "Standard_D8s_v5",
				"compute_node_volume_config": volBlock(map[string]interface{}{"vol_size": 20000}),
			}),
		}, "`default_warehouse.compute_node_volume_config.vol_size` (20000) exceeds the maximum of 16000 GB"},
		{"celerdatabyoc_elastic_cluster", resourceElasticCluster(), map[string]interface{}{
			"csp": "gcp", "region": "us-central1", "coordinator_node_size": "n2-standard-8", "compute_node_size": "n2-standard-8",
			"compute_node_volume_config": volBlock(map[string]interface{}{"vol_size": 20000}),
		}, "`compute_node_volume_config.vol_size` (20000) exceeds the maximum of 16000 GB"},
		{"celerdatabyoc_classic_cluster", resourceClassicCluster(), map[string]interface{}{
			"csp": "azure", "region": "eastus", "fe_instance_type": "Standard_D8s_v5", "be_instance_type": "Standard_D8s_v5",
			"be_volume_config": volBlock(map[string]interface{}{"vol_size": 20000}),
		}, "`be_volume_config.vol_size` (20000) exceeds the maximum of 16000 GB"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, calls := stubOpenAPI(t, func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(`{"code":50000,"message":"the plan must fail before calling the API"}`))
			})

			_, err := tt.res.Diff(context.Background(), nil, terraform.NewResourceConfigRaw(tt.raw), c)

			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("Diff error = %v, want it to contain %q", err, tt.want)
			}
			if got := calls(); len(got) != 0 {
				t.Fatalf("the limit must be checked before any API call, got %v", got)
			}
		})
	}
}
