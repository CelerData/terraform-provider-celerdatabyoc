package celerdatabyoc

import (
	"reflect"
	"strings"
	"testing"

	"terraform-provider-celerdatabyoc/celerdata-sdk/service/cluster"
)

func whBlock(mode, policy, specifyAZ string, azs ...string) map[string]interface{} {
	list := make([]interface{}, 0, len(azs))
	for _, az := range azs {
		list = append(list, az)
	}
	return map[string]interface{}{
		"deployment_mode":     mode,
		"distribution_policy": policy,
		"specify_az":          specifyAZ,
		"specified_azs":       list,
	}
}

func TestPlacementOfBothForms(t *testing.T) {
	tests := []struct {
		name          string
		before, after map[string]interface{}
		want          warehousePlacement
	}{
		{"specify_az is Group with 1 AZ", whBlock("", SPECIFY_AZ, "a"), whBlock("Group", "", "", "a"),
			warehousePlacement{policy: SPECIFY_AZ, specifyAZ: "a"}},
		{"multi_az is Group with 2 AZs", whBlock("", MULTI_AZ, "", "a", "b"), whBlock("Group", "", "", "b", "a"),
			warehousePlacement{policy: MULTI_AZ, specifiedAZs: []string{"a", "b"}}},
		{"multi_az is Group with 3 AZs", whBlock("", MULTI_AZ, "", "a", "b", "c"), whBlock("Group", "", "", "a", "b", "c"),
			warehousePlacement{policy: MULTI_AZ, specifiedAZs: []string{"a", "b", "c"}}},
		{"crossing_az is Node", whBlock("", CROSSING_AZ, ""), whBlock("Node", "", ""),
			warehousePlacement{policy: CROSSING_AZ}},
		{"all 3 AZs named is Node over all AZs", whBlock("", CROSSING_AZ, ""), whBlock("Node", "", "", "a", "b", "c"),
			warehousePlacement{policy: CROSSING_AZ}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before, after := placementOf(tt.before), placementOf(tt.after)
			if !before.equal(tt.want) || !after.equal(tt.want) || !before.equal(after) {
				t.Fatalf("before %+v, after %+v, want %+v", before, after, tt.want)
			}
			if before.changeSetsNodeCount(after) {
				t.Fatal("rewriting the block must not skip scaling")
			}
			if tt.want.policy == SPECIFY_AZ && (after.specifyAZ != "a" || len(after.specifiedAZs) > 0) {
				t.Fatalf("Group with 1 AZ must be sent as specify_az only, got %+v", after)
			}
		})
	}
}

func TestPlacementChanges(t *testing.T) {
	tests := []struct {
		name             string
		from, to         map[string]interface{}
		equal, setsCount bool
	}{
		{"group AZ moved", whBlock("Group", "", "", "a"), whBlock("Group", "", "", "b"), false, false},
		{"group 1 to 2", whBlock("Group", "", "", "a"), whBlock("Group", "", "", "a", "b"), false, true},
		{"group 2 to 3", whBlock("Group", "", "", "a", "b"), whBlock("Group", "", "", "a", "b", "c"), false, true},
		{"group AZ swapped", whBlock("Group", "", "", "a", "b"), whBlock("Group", "", "", "a", "c"), false, false},
		{"group to node", whBlock("Group", "", "", "a", "b"), whBlock("Node", "", ""), false, true},
		{"node to 2 AZs", whBlock("Node", "", ""), whBlock("Node", "", "", "a", "b"), false, false},
		{"node 2 AZs to all", whBlock("Node", "", "", "a", "b"), whBlock("Node", "", "", "a", "b", "c"), false, false},
		{"node AZ swapped", whBlock("Node", "", "", "a", "b"), whBlock("Node", "", "", "a", "c"), false, false},
		{"node AZs reordered", whBlock("Node", "", "", "a", "b"), whBlock("Node", "", "", "b", "a"), true, false},
		{"group to node on the same AZs", whBlock("Group", "", "", "a", "b"), whBlock("Node", "", "", "a", "b"), false, true},
		{"legacy to other mode", whBlock("", SPECIFY_AZ, "a"), whBlock("Node", "", ""), false, true},
		{"undeclared leaves the count to scaling", whBlock("Node", "", ""), whBlock("", "", ""), false, false},
		{"single-AZ network", whBlock("", "", ""), whBlock("", "", ""), true, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			from, to := placementOf(tt.from), placementOf(tt.to)
			if got := from.equal(to); got != tt.equal {
				t.Errorf("equal = %v, want %v", got, tt.equal)
			}
			if got := from.changeSetsNodeCount(to); got != tt.setsCount {
				t.Errorf("changeSetsNodeCount = %v, want %v", got, tt.setsCount)
			}
		})
	}
}

func TestValidateDeploymentMode(t *testing.T) {
	tests := []struct {
		name    string
		wh      map[string]interface{}
		wantErr string
	}{
		{"group 1", whBlock("Group", "", "", "a"), ""},
		{"group 3", whBlock("Group", "", "", "a", "b", "c"), ""},
		{"node", whBlock("Node", "", ""), ""},
		{"group without AZs", whBlock("Group", "", ""), "must contain 1 to 3 AZs"},
		{"group 4", whBlock("Group", "", "", "a", "b", "c", "d"), "must contain 1 to 3 AZs"},
		{"group repeated AZ", whBlock("Group", "", "", "a", "a"), "must be distinct"},
		{"group empty AZ", whBlock("Group", "", "", ""), "must not contain an empty AZ"},
		{"node 2", whBlock("Node", "", "", "a", "b"), ""},
		{"node 3", whBlock("Node", "", "", "a", "b", "c"), ""},
		{"node 1", whBlock("Node", "", "", "a"), "must contain 2 or 3 AZs"},
		{"node repeated AZ", whBlock("Node", "", "", "a", "a"), "must be distinct"},
		{"mixed with distribution_policy", whBlock("Group", MULTI_AZ, "", "a", "b"), "deprecated distribution_policy"},
		{"mixed with specify_az", whBlock("Group", "", "a", "a"), "deprecated specify_az"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateDeploymentMode("default_warehouse", tt.wh)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("got %v, want %q", err, tt.wantErr)
			}
		})
	}
}

func TestSetPlacementAttrs(t *testing.T) {
	single := &cluster.Warehouse{DistributionPolicyStr: SPECIFY_AZ, SpecifyAZ: "a"}
	multi := &cluster.Warehouse{DistributionPolicyStr: MULTI_AZ, SpecifyAZ: "a", SpecifiedAZs: []string{"a", "b"}}
	crossing := &cluster.Warehouse{DistributionPolicyStr: CROSSING_AZ}
	subset := &cluster.Warehouse{DistributionPolicyStr: CROSSING_AZ, SpecifiedAZs: []string{"a", "b"}}
	named := &cluster.Warehouse{DistributionPolicyStr: CROSSING_AZ, SpecifiedAZs: []string{"a", "b", "c"}}
	legacy, mode := whBlock("", SPECIFY_AZ, "a"), whBlock("Group", "", "", "a")
	nodeAll, nodeNamed := whBlock("Node", "", ""), whBlock("Node", "", "", "c", "b", "a")

	tests := []struct {
		name    string
		prior   map[string]interface{}
		wh      *cluster.Warehouse
		multiAz bool
		// deployment_mode, distribution_policy, specify_az
		want    [3]string
		wantAZs []string
	}{
		{"mode, 1 AZ", mode, single, true, [3]string{"Group", "", ""}, []string{"a"}},
		{"mode, 2 AZs", mode, multi, true, [3]string{"Group", "", ""}, []string{"a", "b"}},
		{"mode, crossing", mode, crossing, true, [3]string{"Node", "", ""}, []string{}},
		{"mode, crossing on a subset", mode, subset, true, [3]string{"Node", "", ""}, []string{"a", "b"}},
		{"all AZs left out, moved to a subset", nodeAll, subset, true, [3]string{"Node", "", ""}, []string{"a", "b"}},
		{"all AZs left out, reported by name", nodeAll, named, true, [3]string{"Node", "", ""}, []string{}},
		{"all AZs named, reported as none", nodeNamed, crossing, true, [3]string{"Node", "", ""}, []string{"c", "b", "a"}},
		{"import a subset", nil, subset, true, [3]string{"Node", "", ""}, []string{"a", "b"}},
		{"legacy, 1 AZ", legacy, single, true, [3]string{"", SPECIFY_AZ, "a"}, []string{}},
		{"legacy, 2 AZs", legacy, multi, true, [3]string{"", MULTI_AZ, ""}, []string{"a", "b"}},
		{"legacy, crossing", legacy, crossing, true, [3]string{"", CROSSING_AZ, ""}, []string{}},
		{"undeclared", whBlock("", "", ""), crossing, true, [3]string{"", CROSSING_AZ, ""}, []string{}},
		{"import", nil, multi, true, [3]string{"Group", "", ""}, []string{"a", "b"}},
		{"single-AZ network", nil, &cluster.Warehouse{DistributionPolicyStr: CROSSING_AZ}, false, [3]string{"", "", ""}, []string{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := map[string]interface{}{}
			setPlacementAttrs(got, tt.prior, tt.wh, tt.multiAz)
			attrs := [3]string{got["deployment_mode"].(string), got["distribution_policy"].(string), got["specify_az"].(string)}
			if attrs != tt.want || !reflect.DeepEqual(got["specified_azs"], tt.wantAZs) {
				t.Fatalf("got %v", got)
			}
		})
	}
}

func TestPlacementNeedsChangeTo(t *testing.T) {
	undeclared := whBlock("", "", "")
	tests := []struct {
		name     string
		from, to map[string]interface{}
		want     bool
	}{
		{"moved", whBlock("Node", "", ""), whBlock("Node", "", "", "a", "b"), true},
		{"same", whBlock("", CROSSING_AZ, ""), whBlock("Node", "", ""), false},
		{"no longer declared", whBlock("Node", "", "", "a", "b"), undeclared, false},
		{"multi_az no longer declared", whBlock("", MULTI_AZ, "", "a", "b"), undeclared, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := placementOf(tt.from).needsChangeTo(placementOf(tt.to)); got != tt.want {
				t.Errorf("got %v, want %v", got, tt.want)
			}
		})
	}
}

func TestEqualAsSetRepeatedElement(t *testing.T) {
	if equalAsSet([]string{"a", "b"}, []string{"a", "a"}) || equalAsSet([]string{"a", "a"}, []string{"a", "b"}) {
		t.Fatal("a repeated AZ must not equal two distinct AZs")
	}
}
