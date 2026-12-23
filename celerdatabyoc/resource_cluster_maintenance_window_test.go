package celerdatabyoc

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"terraform-provider-celerdatabyoc/celerdata-sdk/client"
	"terraform-provider-celerdatabyoc/celerdata-sdk/config"
	"terraform-provider-celerdatabyoc/celerdata-sdk/service/cluster"

	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	"github.com/hashicorp/terraform-plugin-sdk/v2/terraform"
	"github.com/mitchellh/mapstructure"
)

func TestParseMaintenanceWindowTime(t *testing.T) {
	tests := []struct {
		in      string
		want    int
		wantErr bool
	}{
		{"00:00", 0, false},
		{"02:30", 150, false},
		{"23:59", 1439, false},
		{"9:00", 0, true}, // must be zero-padded, backend reads back "09:00"
		{"24:00", 0, true},
		{"02:60", 0, true},
		{"0200", 0, true},
		{"", 0, true},
	}
	for _, tt := range tests {
		got, err := parseMaintenanceWindowTime(tt.in)
		if (err != nil) != tt.wantErr {
			t.Errorf("parseMaintenanceWindowTime(%q) err = %v, wantErr %v", tt.in, err, tt.wantErr)
			continue
		}
		if !tt.wantErr && got != tt.want {
			t.Errorf("parseMaintenanceWindowTime(%q) = %d, want %d", tt.in, got, tt.want)
		}
	}
}

func TestValidateMaintenanceWindowConfig(t *testing.T) {
	base := maintenanceWindowConfig{
		WindowType: "WEEKLY", DayOfWeek: "SUNDAY",
		StartTime: "02:00", EndTime: "05:00",
	}
	with := func(mut func(*maintenanceWindowConfig)) maintenanceWindowConfig {
		c := base
		mut(&c)
		return c
	}

	tests := []struct {
		name        string
		cfg         maintenanceWindowConfig
		errContains string
	}{
		{"valid weekly", base, ""},
		{"valid monthly", with(func(c *maintenanceWindowConfig) {
			c.WindowType, c.DayOfWeek, c.DayOfMonth = "MONTHLY", "", 15
		}), ""},
		{"exactly 120 minutes is ok", with(func(c *maintenanceWindowConfig) { c.EndTime = "04:00" }), ""},
		{"119 minutes rejected", with(func(c *maintenanceWindowConfig) { c.EndTime = "03:59" }), "at least 120 minutes"},
		{"end before start rejected", with(func(c *maintenanceWindowConfig) { c.EndTime = "01:00" }), "at least 120 minutes"},
		{"weekly needs day_of_week", with(func(c *maintenanceWindowConfig) { c.DayOfWeek = "" }), "day_of_week"},
		{"weekly rejects day_of_month", with(func(c *maintenanceWindowConfig) { c.DayOfMonth = 3 }), "day_of_month"},
		{"monthly needs day_of_month", with(func(c *maintenanceWindowConfig) {
			c.WindowType, c.DayOfWeek = "MONTHLY", ""
		}), "day_of_month"},
		{"monthly rejects day_of_week", with(func(c *maintenanceWindowConfig) {
			c.WindowType, c.DayOfMonth = "MONTHLY", 15
		}), "day_of_week"},
		{"bad start_time", with(func(c *maintenanceWindowConfig) { c.StartTime = "2:00" }), "start_time"},
		{"bad end_time", with(func(c *maintenanceWindowConfig) { c.EndTime = "5pm" }), "end_time"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateMaintenanceWindowConfig(tt.cfg)
			if tt.errContains == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tt.errContains)
			}
			if !strings.Contains(err.Error(), tt.errContains) {
				t.Fatalf("error %q does not contain %q", err.Error(), tt.errContains)
			}
		})
	}
}

func TestCheckMaintenanceWindowTypeConsistent(t *testing.T) {
	weekly := &cluster.MaintenanceWindow{WindowId: "w-1", WindowType: "WEEKLY"}
	monthly := &cluster.MaintenanceWindow{WindowId: "w-2", WindowType: "MONTHLY"}

	tests := []struct {
		name        string
		existing    []*cluster.MaintenanceWindow
		selfID      string
		windowType  string
		errContains string
	}{
		{"no existing windows", nil, "", "MONTHLY", ""},
		{"same type as siblings", []*cluster.MaintenanceWindow{weekly}, "", "WEEKLY", ""},
		{"different type rejected", []*cluster.MaintenanceWindow{weekly}, "", "MONTHLY", `existing window w-1 of type "WEEKLY"`},
		{"only window may switch type", []*cluster.MaintenanceWindow{weekly}, "w-1", "MONTHLY", ""},
		{"switch rejected while a sibling remains", []*cluster.MaintenanceWindow{weekly, monthly}, "w-2", "WEEKLY", ""},
		{"switch rejected by sibling of old type", []*cluster.MaintenanceWindow{weekly, {WindowId: "w-3", WindowType: "WEEKLY"}}, "w-1", "MONTHLY", "w-3"},
		{"nil entries ignored", []*cluster.MaintenanceWindow{nil, weekly}, "", "WEEKLY", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := checkMaintenanceWindowTypeConsistent(tt.existing, tt.selfID, tt.windowType)
			if tt.errContains == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tt.errContains)
			}
			if !strings.Contains(err.Error(), tt.errContains) {
				t.Fatalf("error %q does not contain %q", err.Error(), tt.errContains)
			}
		})
	}
}

func TestMaintenanceWindowIDRoundTrip(t *testing.T) {
	id := encodeMaintenanceWindowID("c-1", "w-1")
	if id != "c-1:w-1" {
		t.Fatalf("encode = %q", id)
	}
	c, w, err := decodeMaintenanceWindowID(id)
	if err != nil || c != "c-1" || w != "w-1" {
		t.Fatalf("decode = (%q, %q, %v)", c, w, err)
	}
	for _, bad := range []string{"", "c-1", ":w-1", "c-1:"} {
		if _, _, err := decodeMaintenanceWindowID(bad); err == nil {
			t.Errorf("decode(%q) expected error", bad)
		}
	}
	// A window id may itself contain ':' — only the first separator splits.
	c, w, err = decodeMaintenanceWindowID("c-1:w:1")
	if err != nil || c != "c-1" || w != "w:1" {
		t.Fatalf("decode with embedded sep = (%q, %q, %v)", c, w, err)
	}
}

func baseMaintenanceWindowRaw() map[string]interface{} {
	return map[string]interface{}{
		"cluster_id":  "c-1",
		"window_type": "WEEKLY",
		"day_of_week": "SUNDAY",
		"start_time":  "02:00",
		"end_time":    "05:00",
	}
}

func TestMaintenanceWindowPatchScopeSchema(t *testing.T) {
	s := resourceClusterMaintenanceWindow().Schema["patch_scope"]
	if s == nil {
		t.Fatal("patch_scope missing from schema")
	}
	if !s.Optional || s.Required || s.ForceNew || s.Computed {
		t.Fatalf("patch_scope must be Optional, updatable in place and not Computed: %+v", s)
	}
	if s.Default != "AMI_ONLY" {
		t.Fatalf("patch_scope default = %v, want AMI_ONLY", s.Default)
	}
	for _, ok := range []string{"AMI_ONLY", "STARROCKS_ONLY", "AMI_AND_STARROCKS"} {
		if _, errs := s.ValidateFunc(ok, "patch_scope"); len(errs) != 0 {
			t.Errorf("patch_scope %q rejected: %v", ok, errs)
		}
	}
	for _, bad := range []string{"", "ami_only", "ALL", "STARROCKS", "BOTH"} {
		if _, errs := s.ValidateFunc(bad, "patch_scope"); len(errs) == 0 {
			t.Errorf("patch_scope %q accepted, want error", bad)
		}
	}
}

// The same request body is used for create (POST) and update (PUT).
// patch_scope must always be on the wire so an update never falls back to
// the backend's "keep current value" behavior for an omitted field.
func TestBuildMaintenanceWindowReqPatchScope(t *testing.T) {
	tests := []struct {
		name  string
		scope string // "" = not set in config
		want  string
	}{
		{"unset defaults to AMI_ONLY", "", "AMI_ONLY"},
		{"AMI_ONLY", "AMI_ONLY", "AMI_ONLY"},
		{"STARROCKS_ONLY", "STARROCKS_ONLY", "STARROCKS_ONLY"},
		{"AMI_AND_STARROCKS", "AMI_AND_STARROCKS", "AMI_AND_STARROCKS"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw := baseMaintenanceWindowRaw()
			if tt.scope != "" {
				raw["patch_scope"] = tt.scope
			}
			d := schema.TestResourceDataRaw(t, resourceClusterMaintenanceWindow().Schema, raw)
			req := buildMaintenanceWindowReq(d)
			if req.PatchScope != tt.want {
				t.Fatalf("PatchScope = %q, want %q", req.PatchScope, tt.want)
			}
			b, err := json.Marshal(req)
			if err != nil {
				t.Fatal(err)
			}
			var body map[string]interface{}
			if err := json.Unmarshal(b, &body); err != nil {
				t.Fatal(err)
			}
			if body["patch_scope"] != tt.want {
				t.Fatalf("request JSON patch_scope = %v, want %q (body %s)", body["patch_scope"], tt.want, b)
			}
		})
	}
}

func TestMaintenanceWindowPatchScopeUpdatePayload(t *testing.T) {
	d := schema.TestResourceDataRaw(t, resourceClusterMaintenanceWindow().Schema, baseMaintenanceWindowRaw())
	d.SetId("c-1:w-1")
	if err := d.Set("patch_scope", "AMI_AND_STARROCKS"); err != nil {
		t.Fatal(err)
	}
	if got := buildMaintenanceWindowReq(d).PatchScope; got != "AMI_AND_STARROCKS" {
		t.Fatalf("update PatchScope = %q, want AMI_AND_STARROCKS", got)
	}
}

func TestMaintenanceWindowPatchScopeFromAPI(t *testing.T) {
	for in, want := range map[string]string{
		"":                  "AMI_ONLY",
		"AMI_ONLY":          "AMI_ONLY",
		"STARROCKS_ONLY":    "STARROCKS_ONLY",
		"AMI_AND_STARROCKS": "AMI_AND_STARROCKS",
	} {
		if got := maintenanceWindowPatchScopeFromAPI(in); got != want {
			t.Errorf("maintenanceWindowPatchScopeFromAPI(%q) = %q, want %q", in, got, want)
		}
	}
}

// The SDK client unmarshals the envelope as JSON and then mapstructure-decodes
// its data field into the response struct; mirror both steps.
func TestMaintenanceWindowPatchScopeDecode(t *testing.T) {
	var data interface{}
	if err := json.Unmarshal([]byte(`{"window":{"window_id":"w-1","patch_scope":"STARROCKS_ONLY"}}`), &data); err != nil {
		t.Fatal(err)
	}
	var resp cluster.GetMaintenanceWindowResp
	if err := mapstructure.Decode(data, &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Window == nil || resp.Window.PatchScope != "STARROCKS_ONLY" {
		t.Fatalf("decoded window = %+v", resp.Window)
	}
}

// Existing configs omit patch_scope. After refresh, state holds AMI_ONLY
// (the backend migrates existing windows to it), so the plan must be empty;
// changing the value must be an in-place update, never a replacement.
func TestMaintenanceWindowPatchScopePlan(t *testing.T) {
	r := resourceClusterMaintenanceWindow()
	r.CustomizeDiff = nil // calls the API; not under test here

	state := &terraform.InstanceState{
		ID: "c-1:w-1",
		Attributes: map[string]string{
			"id":          "c-1:w-1",
			"cluster_id":  "c-1",
			"window_id":   "w-1",
			"window_type": "WEEKLY",
			"day_of_week": "SUNDAY",
			"start_time":  "02:00",
			"end_time":    "05:00",
			"timezone":    "UTC",
			"enabled":     "true",
			"patch_scope": "AMI_ONLY",
		},
	}

	diff, err := r.Diff(context.Background(), state, terraform.NewResourceConfigRaw(baseMaintenanceWindowRaw()), nil)
	if err != nil {
		t.Fatal(err)
	}
	if diff != nil && !diff.Empty() {
		t.Fatalf("config without patch_scope against AMI_ONLY state: want no diff, got %#v", diff.Attributes)
	}

	raw := baseMaintenanceWindowRaw()
	raw["patch_scope"] = "AMI_AND_STARROCKS"
	diff, err = r.Diff(context.Background(), state, terraform.NewResourceConfigRaw(raw), nil)
	if err != nil {
		t.Fatal(err)
	}
	attr := diff.Attributes["patch_scope"]
	if attr == nil || attr.Old != "AMI_ONLY" || attr.New != "AMI_AND_STARROCKS" {
		t.Fatalf("patch_scope diff = %#v", attr)
	}
	if diff.RequiresNew() {
		t.Fatal("changing patch_scope must not force replacement")
	}
}

func TestMaintenanceWindowPatchScopeWarning(t *testing.T) {
	if d := maintenanceWindowPatchScopeWarning("w-1", "AMI_ONLY"); d != nil {
		t.Fatalf("reported scope: want no diagnostics, got %v", d)
	}
	d := maintenanceWindowPatchScopeWarning("w-1", "")
	if len(d) != 1 || d[0].Severity != diag.Warning {
		t.Fatalf("missing scope: want one warning, got %v", d)
	}
	if d.HasError() {
		t.Fatal("missing scope must warn, not fail the refresh")
	}
	if !strings.Contains(d[0].Detail, "w-1") {
		t.Fatalf("warning should name the window: %q", d[0].Detail)
	}
}

// Read against a stub OpenAPI server: the token endpoint plus the window GET.
func TestMaintenanceWindowReadPatchScope(t *testing.T) {
	read := func(t *testing.T, window map[string]interface{}) (*schema.ResourceData, diag.Diagnostics) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if strings.HasSuffix(r.URL.Path, "/token") {
				_, _ = w.Write([]byte(`{"access_token":"t","token_type":"Bearer","expires_in":3600}`))
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"code": 20000, "data": map[string]interface{}{"window": window}})
		}))
		t.Cleanup(srv.Close)
		c, err := client.New(&config.Config{Host: srv.URL, ClientID: "id", ClientSecret: "secret", RetryTimeoutSeconds: 1})
		if err != nil {
			t.Fatal(err)
		}
		d := schema.TestResourceDataRaw(t, resourceClusterMaintenanceWindow().Schema, baseMaintenanceWindowRaw())
		d.SetId(encodeMaintenanceWindowID("c-1", "w-1"))
		return d, resourceClusterMaintenanceWindowRead(context.Background(), d, c)
	}
	base := func(scope string) map[string]interface{} {
		w := map[string]interface{}{
			"window_id": "w-1", "cluster_id": "c-1", "window_type": "WEEKLY", "day_of_week": "SUNDAY",
			"start_time": "02:00", "end_time": "05:00", "timezone": "UTC", "enabled": true,
		}
		if scope != "" {
			w["patch_scope"] = scope
		}
		return w
	}

	t.Run("reported scope is stored without diagnostics", func(t *testing.T) {
		d, diags := read(t, base("AMI_AND_STARROCKS"))
		if len(diags) != 0 {
			t.Fatalf("diags = %v", diags)
		}
		if got := d.Get("patch_scope"); got != "AMI_AND_STARROCKS" {
			t.Fatalf("patch_scope = %v", got)
		}
	})

	t.Run("unreported scope reads AMI_ONLY with a warning", func(t *testing.T) {
		d, diags := read(t, base(""))
		if diags.HasError() || len(diags) != 1 || diags[0].Severity != diag.Warning {
			t.Fatalf("diags = %v", diags)
		}
		if got := d.Get("patch_scope"); got != "AMI_ONLY" {
			t.Fatalf("patch_scope = %v", got)
		}
	})
}
