package celerdatabyoc

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"regexp"
	"strings"
	"testing"

	"github.com/hashicorp/go-cty/cty"
	ctyjson "github.com/hashicorp/go-cty/cty/json"
	"github.com/hashicorp/go-cty/cty/msgpack"
	"github.com/hashicorp/terraform-plugin-go/tfprotov5"
	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/resource"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
)

// These tests drive the resources through the gRPC server, as Terraform does: whether the user
// wrote availability_zone comes from the raw configuration, which only exists on that path.

const (
	azEl2     = "celerdatabyoc_elastic_cluster_v2"
	azClassic = "celerdatabyoc_classic_cluster"
)

var azResources = []string{azEl2, azClassic}

func TestClusterResources_AvailabilityZoneSchema(t *testing.T) {
	for _, name := range azResources {
		res := Provider().ResourcesMap[name]
		if err := res.InternalValidate(nil, true); err != nil {
			t.Fatalf("%s: schema invalid: %v", name, err)
		}
		s := res.Schema[availabilityZoneKey]
		if s == nil || s.Type != schema.TypeString || !s.Optional || !s.Computed || s.ForceNew || s.Default != nil {
			t.Errorf("%s: want an optional+computed string that never replaces the cluster, got %+v", name, s)
		}
	}
	for _, name := range []string{"celerdatabyoc_elastic_cluster", "celerdatabyoc_aws_network", "celerdatabyoc_azure_network", "celerdatabyoc_gcp_network"} {
		if Provider().ResourcesMap[name].Schema[availabilityZoneKey] != nil {
			t.Errorf("%s must not have %s", name, availabilityZoneKey)
		}
	}
}

func TestConfiguredAvailabilityZone(t *testing.T) {
	obj := func(v cty.Value) cty.Value {
		return cty.ObjectVal(map[string]cty.Value{availabilityZoneKey: v})
	}
	tests := []struct {
		name  string
		raw   cty.Value
		az    string
		known bool
	}{
		{"null config", cty.NullVal(obj(cty.StringVal("")).Type()), "", true},
		{"no such attribute", cty.EmptyObjectVal, "", true},
		{"omitted", obj(cty.NullVal(cty.String)), "", true},
		{"empty string is not set", obj(cty.StringVal("")), "", true},
		{"unknown", obj(cty.UnknownVal(cty.String)), "", false},
		{"set", obj(cty.StringVal("1")), "1", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if az, known := configuredAvailabilityZone(tt.raw); az != tt.az || known != tt.known {
				t.Errorf("got (%q, %v), want (%q, %v)", az, known, tt.az, tt.known)
			}
		})
	}
}

// azPlane is a control plane with one cluster (c-1) and two networks: net-1 is single-AZ,
// net-multi is multi-AZ.
type azPlane struct {
	csp string
	// placed is the AZ reported for the cluster when the request picked none.
	placed string
	// old is a backend that ignores availability_zone and does not report it.
	old bool
	// ignoresPick is a backend that reports the AZ but deployed to placed anyway.
	ignoresPick bool

	az, net  string
	released bool
	deploy   map[string]interface{} // the cluster_conf of the deploy request
}

func (p *azPlane) handle(w http.ResponseWriter, r *http.Request) {
	reply := func(data interface{}) {
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"code": 20000, "data": data})
	}
	body := map[string]interface{}{}
	if b, _ := io.ReadAll(r.Body); len(b) > 0 {
		_ = json.Unmarshal(b, &body)
	}
	call := r.Method + " " + strings.TrimPrefix(r.URL.Path, "/api/1.0")
	module := func(size string, num int) map[string]interface{} {
		return map[string]interface{}{"instance_type": size, "num": num, "vm_vol_size_gb": 100, "vm_vol_num": 2}
	}
	switch {
	case call == "POST /clusters":
		p.deploy = body["cluster_conf"].(map[string]interface{})
		p.net, p.az = p.deploy["net_iface_id"].(string), p.placed
		if az, _ := p.deploy["availability_zone"].(string); az != "" && !p.ignoresPick {
			p.az = az
		}
		reply(map[string]interface{}{"cluster_id": "c-1", "action_id": "a-1", "default_warehouse_id": "wh-default"})
	case call == "POST /clusters/c-1/convert-multi-az":
		p.net, p.az = body["network_id"].(string), ""
		reply(map[string]interface{}{"order_id": "a-2"})
	case call == "GET /clusters/c-1":
		c := map[string]interface{}{
			"cluster_state": "Running", "cluster_id": "c-1", "cluster_name": "tf-test", "csp": p.csp, "region": "r-1",
			"net_iface_id": p.net, "deploy_cred_id": "dep-1", "data_cred_id": "dc-1", "query_port": 9030,
			"fe_module": module("fe-size", 3), "be_module": module("be-size", 3),
			"warehouses": []interface{}{map[string]interface{}{
				"id": "wh-default", "name": DEFAULT_WAREHOUSE_NAME, "is_default_warehouse": true, "state": "Running",
				"module": module("be-size", 3),
			}},
		}
		if !p.old {
			c["availability_zone"] = p.az
		}
		reply(map[string]interface{}{"cluster": c})
	case strings.HasPrefix(call, "GET /networks/"):
		id := strings.TrimPrefix(call, "GET /networks/")
		n := map[string]interface{}{"biz_id": id, "subnet_id": "subnet-1", "multi_az": id == "net-multi"}
		if id == "net-multi" {
			var rows []interface{}
			for _, z := range []string{"a", "b", "c"} {
				rows = append(rows, map[string]interface{}{"az": "us-central1-" + z, "subnet_id": "subnet-1"})
			}
			n["az_netWork_interfaces"] = rows
		}
		reply(map[string]interface{}{"network": n})
	case call == "DELETE /clusters/c-1":
		p.released = true
		reply(map[string]interface{}{"action_id": "a-3"})
	case strings.HasSuffix(call, "/infra-action/state"):
		reply(map[string]interface{}{"infra_action_state": "Succeeded"})
	case strings.HasPrefix(call, "GET ") && strings.HasSuffix(call, "/state"):
		state := "Running"
		if p.released {
			state = "Released"
		}
		reply(map[string]interface{}{"cluster_state": state})
	case call == "GET /vm-instance/info":
		reply(map[string]interface{}{"vm_info": map[string]interface{}{
			"arch": "x86_64", "max_data_disk_count": 16,
			"vm_volume_infos": []interface{}{map[string]interface{}{"volume_cate": "pd"}},
		}})
	case strings.HasSuffix(call, "/scheduling-policies"):
		reply([]interface{}{})
	default:
		reply(map[string]interface{}{})
	}
}

// azRunner plays the part of Terraform core for one resource.
type azRunner struct {
	t        *testing.T
	typeName string
	res      *schema.Resource
	server   *schema.GRPCProviderServer
	ty       cty.Type
	calls    func() []string
}

func newAZRunner(t *testing.T, typeName string, plane *azPlane) *azRunner {
	t.Helper()
	noSettleDelay(t)
	c, calls := stubOpenAPI(t, plane.handle)
	p := Provider()
	p.SetMeta(c)
	res := p.ResourcesMap[typeName]
	return &azRunner{t, typeName, res, schema.NewGRPCProviderServer(p), res.CoreConfigSchema().ImpliedType(), calls}
}

// config is a full configuration of the resource; set overrides or adds top-level arguments.
func (r *azRunner) config(csp string, set map[string]cty.Value) cty.Value {
	r.t.Helper()
	args := map[string]interface{}{
		"csp": csp, "region": "r-1", "cluster_name": "tf-test", "network_id": "net-1",
		"data_credential_id": "dc-1", "deployment_credential_id": "dep-1", "default_admin_password": "Passw0rd!",
	}
	if r.typeName == azEl2 {
		args["coordinator_node_size"], args["coordinator_node_count"] = "fe-size", 3
		args["default_warehouse"] = []interface{}{map[string]interface{}{"compute_node_size": "be-size", "compute_node_count": 3}}
	} else {
		args["fe_instance_type"], args["fe_node_count"] = "fe-size", 3
		args["be_instance_type"], args["be_node_count"] = "be-size", 3
	}
	b, err := json.Marshal(args)
	if err != nil {
		r.t.Fatal(err)
	}
	ty, err := ctyjson.ImpliedType(b)
	if err != nil {
		r.t.Fatal(err)
	}
	v, err := ctyjson.Unmarshal(b, ty)
	if err != nil {
		r.t.Fatal(err)
	}
	attrs := v.AsValueMap()
	for name, sch := range r.res.Schema {
		// Terraform sends an absent block as an empty collection.
		if _, isBlock := sch.Elem.(*schema.Resource); isBlock && args[name] == nil {
			attrs[name] = cty.EmptyTupleVal
		}
	}
	for k, val := range set {
		attrs[k] = val
	}
	full, err := r.res.CoreConfigSchema().CoerceValue(cty.ObjectVal(attrs))
	if err != nil {
		r.t.Fatal(err)
	}
	return full
}

// proposeNew is Terraform's proposed new state: the configuration, with the prior value of every
// computed argument the configuration leaves out.
func proposeNew(s map[string]*schema.Schema, prior, config cty.Value) cty.Value {
	if prior.IsNull() {
		return config
	}
	out := config.AsValueMap()
	for name, v := range out {
		sch := s[name]
		if sch == nil {
			continue
		}
		old := prior.GetAttr(name)
		if v.IsNull() {
			if sch.Computed {
				out[name] = old
			}
			continue
		}
		nested, isBlock := sch.Elem.(*schema.Resource)
		if !isBlock || !v.Type().IsListType() || !v.IsKnown() || v.LengthInt() == 0 || old.IsNull() {
			continue
		}
		items := v.AsValueSlice()
		for i, before := range old.AsValueSlice() {
			if i < len(items) {
				items[i] = proposeNew(nested.Schema, before, items[i])
			}
		}
		out[name] = cty.ListVal(items)
	}
	return cty.ObjectVal(out)
}

func (r *azRunner) encode(v cty.Value) *tfprotov5.DynamicValue {
	r.t.Helper()
	b, err := msgpack.Marshal(v, r.ty)
	if err != nil {
		r.t.Fatal(err)
	}
	return &tfprotov5.DynamicValue{MsgPack: b}
}

func (r *azRunner) decode(v *tfprotov5.DynamicValue) cty.Value {
	r.t.Helper()
	if v == nil {
		return cty.NullVal(r.ty)
	}
	out, err := msgpack.Unmarshal(v.MsgPack, r.ty)
	if err != nil {
		r.t.Fatal(err)
	}
	return out
}

// diagText joins the diagnostics of one severity.
func diagText(diags []*tfprotov5.Diagnostic, severity tfprotov5.DiagnosticSeverity) string {
	var out []string
	for _, d := range diags {
		if d.Severity == severity {
			out = append(out, d.Summary+": "+d.Detail)
		}
	}
	return strings.Join(out, "\n")
}

func (r *azRunner) plan(prior, config cty.Value) (*tfprotov5.PlanResourceChangeResponse, string) {
	r.t.Helper()
	resp, err := r.server.PlanResourceChange(context.Background(), &tfprotov5.PlanResourceChangeRequest{
		TypeName: r.typeName, PriorState: r.encode(prior), Config: r.encode(config),
		ProposedNewState: r.encode(proposeNew(r.res.Schema, prior, config)),
	})
	if err != nil {
		r.t.Fatal(err)
	}
	if len(resp.RequiresReplace) > 0 {
		for _, p := range resp.RequiresReplace {
			if strings.Contains(p.String(), availabilityZoneKey) {
				r.t.Fatalf("the plan replaces the cluster: %v", resp.RequiresReplace)
			}
		}
	}
	return resp, diagText(resp.Diagnostics, tfprotov5.DiagnosticSeverityError)
}

// mustPlan is plan for a configuration that has to be accepted.
func (r *azRunner) mustPlan(prior, config cty.Value) *tfprotov5.PlanResourceChangeResponse {
	r.t.Helper()
	resp, errs := r.plan(prior, config)
	if errs != "" {
		r.t.Fatalf("plan: %s", errs)
	}
	return resp
}

// apply plans config, with everything in it known by now, and applies that plan. Terraform does the
// same: an apply plans again before it calls the provider.
func (r *azRunner) apply(prior, config cty.Value) (state cty.Value, errs, warnings string) {
	r.t.Helper()
	plan, errs := r.plan(prior, config)
	if errs != "" {
		return prior, errs, ""
	}
	return r.applyPlan(prior, plan, config)
}

// applyPlan calls the resource's own Create or Update with a plan that did not see config.
func (r *azRunner) applyPlan(prior cty.Value, plan *tfprotov5.PlanResourceChangeResponse, config cty.Value) (state cty.Value, errs, warnings string) {
	r.t.Helper()
	resp, err := r.server.ApplyResourceChange(context.Background(), &tfprotov5.ApplyResourceChangeRequest{
		TypeName: r.typeName, PriorState: r.encode(prior), Config: r.encode(config),
		PlannedState: plan.PlannedState, PlannedPrivate: plan.PlannedPrivate,
	})
	if err != nil {
		r.t.Fatal(err)
	}
	return r.decode(resp.NewState), diagText(resp.Diagnostics, tfprotov5.DiagnosticSeverityError),
		diagText(resp.Diagnostics, tfprotov5.DiagnosticSeverityWarning)
}

// refresh loads a stored state and reads the cluster, as every plan does first. missing are attributes
// the provider that stored the state did not have.
func (r *azRunner) refresh(state cty.Value, missing ...string) cty.Value {
	r.t.Helper()
	stored, err := ctyjson.Marshal(state, r.ty)
	if err != nil {
		r.t.Fatal(err)
	}
	attrs := map[string]json.RawMessage{}
	if err := json.Unmarshal(stored, &attrs); err != nil {
		r.t.Fatal(err)
	}
	for _, name := range missing {
		delete(attrs, name)
	}
	if stored, err = json.Marshal(attrs); err != nil {
		r.t.Fatal(err)
	}
	loaded, err := r.server.UpgradeResourceState(context.Background(), &tfprotov5.UpgradeResourceStateRequest{
		TypeName: r.typeName, Version: int64(r.res.SchemaVersion), RawState: &tfprotov5.RawState{JSON: stored},
	})
	if err != nil {
		r.t.Fatal(err)
	}
	if errs := diagText(loaded.Diagnostics, tfprotov5.DiagnosticSeverityError); errs != "" {
		r.t.Fatalf("load state: %s", errs)
	}
	resp, err := r.server.ReadResource(context.Background(), &tfprotov5.ReadResourceRequest{TypeName: r.typeName, CurrentState: loaded.UpgradedState})
	if err != nil {
		r.t.Fatal(err)
	}
	if errs := diagText(resp.Diagnostics, tfprotov5.DiagnosticSeverityError); errs != "" {
		r.t.Fatalf("read: %s", errs)
	}
	return r.decode(resp.NewState)
}

// create deploys config and refreshes, as the next plan would.
func (r *azRunner) create(config cty.Value) cty.Value {
	r.t.Helper()
	none := cty.NullVal(r.ty)
	state, errs, _ := r.apply(none, config)
	if errs != "" {
		r.t.Fatalf("create: %s", errs)
	}
	return r.refresh(state)
}

func (r *azRunner) requireNoChanges(prior cty.Value, plan *tfprotov5.PlanResourceChangeResponse) {
	r.t.Helper()
	planned := r.decode(plan.PlannedState)
	if planned.RawEquals(prior) {
		return
	}
	for name, v := range planned.AsValueMap() {
		if old := prior.GetAttr(name); !v.RawEquals(old) {
			r.t.Errorf("plan changes %s: %#v -> %#v", name, old, v)
		}
	}
}

func withAZ(state, az cty.Value) cty.Value {
	attrs := state.AsValueMap()
	attrs[availabilityZoneKey] = az
	return cty.ObjectVal(attrs)
}

func azIn(state cty.Value) string {
	v := state.GetAttr(availabilityZoneKey)
	switch {
	case !v.IsKnown():
		return "(unknown)"
	case v.IsNull():
		return ""
	}
	return v.AsString()
}

func requireError(t *testing.T, got string, want ...string) {
	t.Helper()
	for _, w := range want {
		if got == "" || !strings.Contains(got, w) {
			t.Fatalf("error = %q, want it to contain %q", got, w)
		}
	}
}

func setAZ(az string) map[string]cty.Value {
	return map[string]cty.Value{availabilityZoneKey: cty.StringVal(az)}
}

func TestAvailabilityZone_Create(t *testing.T) {
	unknown := cty.UnknownVal(cty.String)
	tests := []struct {
		name  string
		plane azPlane
		// plan is the configuration at plan time, apply what it resolves to (nil: the same).
		plan, apply map[string]cty.Value
		sent        interface{} // availability_zone in the deploy request; nil when omitted
		state       string
		warning     []string
	}{
		{name: "picked on GCP", plane: azPlane{csp: "gcp", placed: "us-central1-c"},
			plan: setAZ("us-central1-a"), sent: "us-central1-a", state: "us-central1-a"},
		{name: "picked on Azure", plane: azPlane{csp: "azure", placed: "3"}, plan: setAZ("1"), sent: "1", state: "1"},
		{name: "not set: the backend's AZ is recorded", plane: azPlane{csp: "gcp", placed: "us-central1-c"}, state: "us-central1-c"},
		{name: "empty string is not set", plane: azPlane{csp: "gcp", placed: "us-central1-c"}, plan: setAZ(""), state: "us-central1-c"},
		{name: "not set on AWS", plane: azPlane{csp: "aws"}},
		{name: "not set on an old backend", plane: azPlane{csp: "gcp", old: true}},
		{name: "network and AZ unknown at plan", plane: azPlane{csp: "gcp", placed: "us-central1-c"},
			plan:  map[string]cty.Value{"network_id": unknown, availabilityZoneKey: unknown},
			apply: setAZ("us-central1-a"), sent: "us-central1-a", state: "us-central1-a"},
		{name: "old backend drops the picked AZ", plane: azPlane{csp: "gcp", old: true}, plan: setAZ("us-central1-a"),
			sent: "us-central1-a", warning: []string{"c-1", `"us-central1-a"`, "does not report"}},
		{name: "deployed to another AZ", plane: azPlane{csp: "gcp", placed: "us-central1-c", ignoresPick: true}, plan: setAZ("us-central1-a"),
			sent: "us-central1-a", state: "us-central1-c", warning: []string{"c-1", `"us-central1-a"`, `"us-central1-c"`}},
	}
	for _, typeName := range azResources {
		for _, tt := range tests {
			t.Run(typeName+"/"+tt.name, func(t *testing.T) {
				plane := tt.plane
				r := newAZRunner(t, typeName, &plane)
				none := cty.NullVal(r.ty)
				planCfg := r.config(plane.csp, tt.plan)
				applyCfg := planCfg
				if tt.apply != nil {
					applyCfg = r.config(plane.csp, tt.apply)
				}

				r.mustPlan(none, planCfg)
				state, errs, warnings := r.apply(none, applyCfg)

				if errs != "" {
					t.Fatalf("an error would taint the cluster and replace it on the next apply: %s", errs)
				}
				if got := state.GetAttr("id"); got.IsNull() || got.AsString() != "c-1" {
					t.Errorf("the cluster must be in state, id = %#v", got)
				}
				if got := plane.deploy[availabilityZoneKey]; got != tt.sent {
					t.Errorf("deploy request has availability_zone %v, want %v", got, tt.sent)
				}
				if got := azIn(state); got != tt.state {
					t.Errorf("state has %q, want %q", got, tt.state)
				}
				if tt.warning == nil {
					if strings.Contains(warnings, availabilityZoneKey) {
						t.Errorf("unexpected warning: %s", warnings)
					}
					return
				}
				requireError(t, warnings, tt.warning...)
				// The mismatch does not disappear: the next plan with the same configuration fails.
				_, errs = r.plan(r.refresh(state), applyCfg)
				requireError(t, errs, "`availability_zone`", "Remove `availability_zone`")
			})
		}
	}
}

func TestAvailabilityZone_CreateRejected(t *testing.T) {
	withNet := func(az, net string) map[string]cty.Value {
		return map[string]cty.Value{availabilityZoneKey: cty.StringVal(az), "network_id": cty.StringVal(net)}
	}
	tests := []struct {
		name, csp string
		only      string // resource, "" for both
		set       map[string]cty.Value
		want      []string
	}{
		{"AWS", "aws", "", withNet("us-west-2a", "net-1"), []string{"not supported on AWS", "`subnet_id`"}},
		{"multi-AZ network", "gcp", azEl2, withNet("us-central1-a", "net-multi"), []string{"multi-AZ network", "`distribution_policy`"}},
		// This resource never accepts such a network, with or without an AZ.
		{"multi-AZ network", "gcp", azClassic, withNet("us-central1-a", "net-multi"), []string{"does not support multi-az"}},
	}
	for _, typeName := range azResources {
		for _, tt := range tests {
			if tt.only != "" && tt.only != typeName {
				continue
			}
			t.Run(typeName+"/"+tt.name, func(t *testing.T) {
				r := newAZRunner(t, typeName, &azPlane{csp: tt.csp})
				none, cfg := cty.NullVal(r.ty), r.config(tt.csp, tt.set)

				_, errs := r.plan(none, cfg)
				requireError(t, errs, tt.want...)

				// Nothing to say while the AZ is unknown.
				unknownAZ := map[string]cty.Value{"network_id": cty.UnknownVal(cty.String), availabilityZoneKey: cty.UnknownVal(cty.String)}
				r.mustPlan(none, r.config(tt.csp, unknownAZ))
				if tt.csp != "aws" {
					// Nor about the network while that is unknown.
					r.mustPlan(none, r.config(tt.csp, map[string]cty.Value{"network_id": cty.UnknownVal(cty.String), availabilityZoneKey: tt.set[availabilityZoneKey]}))
				}

				// Create checks by itself, before it deploys anything.
				plan := r.mustPlan(none, r.config("gcp", setAZ("us-central1-a")))
				planned := r.decode(plan.PlannedState).AsValueMap()
				planned["csp"], planned["network_id"] = cfg.GetAttr("csp"), cfg.GetAttr("network_id")
				plan.PlannedState = r.encode(cty.ObjectVal(planned))
				state, errs, _ := r.applyPlan(none, plan, cfg)
				requireError(t, errs, tt.want...)
				if !state.IsNull() {
					t.Errorf("nothing was created, state = %#v", state)
				}
				if countCalls(r.calls(), "POST /api/1.0/clusters") != 0 {
					t.Error("the cluster was deployed")
				}
			})
		}
	}
}

func TestAvailabilityZone_ExistingCluster(t *testing.T) {
	const current = "us-central1-c"
	null := cty.NullVal(cty.String)
	tests := []struct {
		name    string
		created map[string]cty.Value // configuration the cluster was created with
		// prior changes the stored state; nil keeps what the last refresh wrote.
		prior  *cty.Value
		config map[string]cty.Value
		want   []string // plan error; nil means the plan has no changes
	}{
		{name: "never set"},
		{name: "state of an older provider, not refreshed", prior: &null},
		{name: "line removed", created: setAZ("us-central1-a")},
		{name: "line kept", created: setAZ("us-central1-a"), config: setAZ("us-central1-a")},
		{name: "current value filled in", config: setAZ(current)},
		{name: "empty string is not set", config: setAZ("")},
		{name: "picked, then replaced by an empty string", created: setAZ("us-central1-a"), config: setAZ("")},
		{name: "changed", created: setAZ("us-central1-a"), config: setAZ("us-central1-b"),
			want: []string{`"us-central1-a"`, `"us-central1-b"`, "cannot be changed", "Remove `availability_zone`"}},
		{name: "another value filled in", config: setAZ("us-central1-a"), want: []string{`"` + current + `"`, "cannot be changed"}},
		{name: "filled in while the state has none", prior: &null, config: setAZ(current), want: []string{"no `availability_zone` recorded"}},
	}
	for _, typeName := range azResources {
		for _, tt := range tests {
			t.Run(typeName+"/"+tt.name, func(t *testing.T) {
				r := newAZRunner(t, typeName, &azPlane{csp: "gcp", placed: current})
				state := r.create(r.config("gcp", tt.created))
				if tt.prior != nil {
					state = withAZ(state, *tt.prior)
				}
				plan, errs := r.plan(state, r.config("gcp", tt.config))
				if tt.want != nil {
					requireError(t, errs, tt.want...)
					return
				}
				if errs != "" {
					t.Fatalf("plan: %s", errs)
				}
				r.requireNoChanges(state, plan)
			})
		}
	}
}

// A state written before the attribute existed gets the current AZ from the refresh, silently.
func TestAvailabilityZone_ProviderUpgrade(t *testing.T) {
	for _, typeName := range azResources {
		for csp, placed := range map[string]string{"gcp": "us-central1-c", "azure": "2", "aws": ""} {
			t.Run(typeName+"/"+csp, func(t *testing.T) {
				r := newAZRunner(t, typeName, &azPlane{csp: csp, placed: placed})
				cfg := r.config(csp, nil)
				state := r.refresh(r.create(cfg), availabilityZoneKey)
				if got := azIn(state); got != placed {
					t.Fatalf("refresh stored %q, want %q", got, placed)
				}
				r.requireNoChanges(state, r.mustPlan(state, cfg))
			})
		}
	}
}

// The reported AZ of a cluster that never picked one follows its nodes.
func TestAvailabilityZone_ReportedAZMoves(t *testing.T) {
	for _, typeName := range azResources {
		t.Run(typeName, func(t *testing.T) {
			plane := &azPlane{csp: "gcp", placed: "us-central1-c"}
			r := newAZRunner(t, typeName, plane)
			cfg := r.config("gcp", nil)
			state := r.create(cfg)
			plane.az = "us-central1-f"
			state = r.refresh(state)
			if got := azIn(state); got != "us-central1-f" {
				t.Fatalf("state has %q", got)
			}
			r.requireNoChanges(state, r.mustPlan(state, cfg))

			// The API cannot tell a filled-in AZ from a picked one, so the message names this cause too.
			_, errs := r.plan(state, r.config("gcp", setAZ("us-central1-c")))
			requireError(t, errs, "was not chosen when the cluster was created", "Remove `availability_zone`")
		})
	}
}

// An AZ that is unknown at plan time is checked in Update, and a refused one leaves the state alone.
func TestAvailabilityZone_UnknownOnExistingCluster(t *testing.T) {
	for _, typeName := range azResources {
		for _, tt := range []struct{ name, resolved, want string }{
			{"resolves to the current AZ", "us-central1-c", ""},
			{"resolves to another AZ", "us-central1-a", "cannot be changed"},
		} {
			t.Run(typeName+"/"+tt.name, func(t *testing.T) {
				r := newAZRunner(t, typeName, &azPlane{csp: "gcp", placed: "us-central1-c"})
				state := r.create(r.config("gcp", nil))
				plan := r.mustPlan(state, r.config("gcp", map[string]cty.Value{availabilityZoneKey: cty.UnknownVal(cty.String)}))

				after, errs, _ := r.applyPlan(state, plan, r.config("gcp", setAZ(tt.resolved)))

				if tt.want == "" && errs != "" {
					t.Fatalf("apply: %s", errs)
				}
				if tt.want != "" {
					requireError(t, errs, tt.want)
				}
				if got := azIn(after); got != "us-central1-c" {
					t.Errorf("state has %q", got)
				}
			})
		}
	}
}

func TestAvailabilityZone_ConvertToMultiAZ(t *testing.T) {
	multi, unknown := cty.StringVal("net-multi"), cty.UnknownVal(cty.String)
	tests := []struct {
		name    string
		created map[string]cty.Value
		network cty.Value // network_id at plan time
		az      cty.Value
		planned string
		want    []string // plan error
	}{
		{name: "line removed", created: setAZ("us-central1-a"), network: multi, az: cty.NullVal(cty.String), planned: "(unknown)"},
		{name: "empty string", created: setAZ("us-central1-a"), network: multi, az: cty.StringVal(""), planned: "(unknown)"},
		{name: "never set", network: multi, az: cty.NullVal(cty.String), planned: "(unknown)"},
		{name: "line removed, network unknown", created: setAZ("us-central1-a"), network: unknown, az: cty.NullVal(cty.String), planned: "(unknown)"},
		{name: "still set", created: setAZ("us-central1-a"), network: multi, az: cty.StringVal("us-central1-a"),
			want: []string{"Remove `availability_zone`", "multi-AZ"}},
		{name: "still set, network unknown", created: setAZ("us-central1-a"), network: unknown, az: cty.StringVal("us-central1-a"),
			want: []string{"Remove `availability_zone`", "multi-AZ"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			plane := &azPlane{csp: "gcp", placed: "us-central1-c"}
			r := newAZRunner(t, azEl2, plane)
			state := r.create(r.config("gcp", tt.created))
			plan, errs := r.plan(state, r.config("gcp", map[string]cty.Value{"network_id": tt.network, availabilityZoneKey: tt.az}))
			if tt.want != nil {
				requireError(t, errs, tt.want...)
				return
			}
			if errs != "" {
				t.Fatalf("plan: %s", errs)
			}
			if got := azIn(r.decode(plan.PlannedState)); got != tt.planned {
				t.Errorf("planned %q, want %q", got, tt.planned)
			}

			cfg := r.config("gcp", map[string]cty.Value{"network_id": multi})
			after, errs, _ := r.apply(state, cfg)

			if errs != "" {
				t.Fatalf("apply: %s", errs)
			}
			if plane.net != "net-multi" || azIn(after) != "" {
				t.Errorf("network %s, availability_zone %q after the conversion", plane.net, azIn(after))
			}
			after = r.refresh(after)
			r.requireNoChanges(after, r.mustPlan(after, cfg))
			_, errs = r.plan(after, r.config("gcp", map[string]cty.Value{"network_id": multi, availabilityZoneKey: cty.StringVal("us-central1-a")}))
			requireError(t, errs, "`distribution_policy`")
		})
	}

	t.Run("AZ unknown at plan and still set at apply", func(t *testing.T) {
		plane := &azPlane{csp: "gcp", placed: "us-central1-c"}
		r := newAZRunner(t, azEl2, plane)
		state := r.create(r.config("gcp", nil))
		plan := r.mustPlan(state, r.config("gcp", map[string]cty.Value{"network_id": multi, availabilityZoneKey: unknown}))

		after, errs, _ := r.applyPlan(state, plan, r.config("gcp", map[string]cty.Value{"network_id": multi, availabilityZoneKey: cty.StringVal("us-central1-c")}))

		requireError(t, errs, "Remove `availability_zone`")
		if plane.net != "net-1" || !after.RawEquals(state) {
			t.Errorf("a refused conversion must change nothing, network = %s, state = %s", plane.net, fmt.Sprintf("%#v", after))
		}
	})
}

// TestAvailabilityZoneE2E runs the life of a cluster with real Terraform: network and cluster in one
// apply, line removed, zone changed, conversion to a multi-AZ network created in the same apply.
// Every step also checks that a second plan is empty.
func TestAvailabilityZoneE2E(t *testing.T) {
	if _, err := exec.LookPath("terraform"); err != nil {
		t.Skip("terraform binary not found")
	}
	t.Setenv("CELERDATA_CLIENT_ID", "test")
	t.Setenv("CELERDATA_CLIENT_SECRET", "test")
	noSettleDelay(t)
	plane := &azPlane{csp: "gcp", placed: "us-central1-c"}
	c, _ := stubOpenAPI(t, plane.handle)

	const name = azEl2 + ".c"
	// terraform_data stands for the network resource: its output is unknown until it is applied.
	config := func(network, az string) string {
		return fmt.Sprintf(`
resource "terraform_data" "network" {
  input            = %q
  triggers_replace = %q
}

resource "celerdatabyoc_elastic_cluster_v2" "c" {
  csp                      = "gcp"
  region                   = "r-1"
  cluster_name             = "tf-test"
  network_id               = terraform_data.network.output
  data_credential_id       = "dc-1"
  deployment_credential_id = "dep-1"
  default_admin_password   = "Passw0rd!"
  coordinator_node_size    = "fe-size"
  coordinator_node_count   = 3
  %s
  default_warehouse {
    compute_node_size  = "be-size"
    compute_node_count = 3
  }
}
`, network, network, az)
	}
	const picked = `availability_zone = "us-central1-a"`
	resource.UnitTest(t, resource.TestCase{
		ProviderFactories: map[string]func() (*schema.Provider, error){
			"celerdatabyoc": func() (*schema.Provider, error) {
				p := Provider()
				p.ConfigureContextFunc = func(context.Context, *schema.ResourceData) (interface{}, diag.Diagnostics) {
					return c, nil
				}
				return p, nil
			},
		},
		Steps: []resource.TestStep{
			{Config: config("net-1", picked), Check: resource.TestCheckResourceAttr(name, availabilityZoneKey, "us-central1-a")},
			{Config: config("net-1", ""), PlanOnly: true},
			{Config: config("net-1", `availability_zone = ""`), PlanOnly: true},
			{Config: config("net-1", `availability_zone = "us-central1-b"`), ExpectError: regexp.MustCompile("cannot be changed")},
			{Config: config("net-multi", picked), ExpectError: regexp.MustCompile("Remove\\s+`availability_zone`")},
			{Config: config("net-multi", ""), Check: resource.ComposeTestCheckFunc(
				resource.TestCheckResourceAttr(name, "network_id", "net-multi"),
				resource.TestCheckResourceAttr(name, availabilityZoneKey, ""),
			)},
		},
	})
}
