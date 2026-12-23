package celerdatabyoc

import (
	"fmt"
	"strings"
	"terraform-provider-celerdatabyoc/celerdata-sdk/service/cluster"

	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
)

const (
	DEPLOYMENT_MODE_GROUP = "Group"
	DEPLOYMENT_MODE_NODE  = "Node"

	maxWarehouseAZs = 3
)

// warehousePlacement is where a warehouse's nodes run, in the terms the API
// speaks. A warehouse block can say it in two ways, deployment_mode +
// specified_azs or the deprecated distribution_policy + specify_az /
// specified_azs. Everything that compares or sends a placement goes through
// this type, so rewriting a block from one form to the other changes nothing.
//
//	Group, 1 AZ    -> specify_az
//	Group, 2-3 AZs -> multi_az
//	Node           -> crossing_az over 2-3 AZs, or every AZ of the network when
//	                  specified_azs is left out
type warehousePlacement struct {
	policy       string
	specifyAZ    string
	specifiedAZs []string
}

func usesDeploymentMode(whMap map[string]interface{}) bool {
	mode, _ := whMap["deployment_mode"].(string)
	return len(mode) > 0
}

// declaresDeploymentMode is usesDeploymentMode for a DiffSuppressFunc, where
// prefix is the flattened key of the warehouse block, with its trailing dot.
func declaresDeploymentMode(prefix string, d *schema.ResourceData) bool {
	if d == nil {
		return false
	}
	mode, _ := d.Get(prefix + "deployment_mode").(string)
	return len(mode) > 0
}

func placementOf(whMap map[string]interface{}) warehousePlacement {
	mode, _ := whMap["deployment_mode"].(string)
	azs := toStringSlice(whMap["specified_azs"])
	switch mode {
	case DEPLOYMENT_MODE_NODE:
		return warehousePlacement{policy: CROSSING_AZ, specifiedAZs: azs}
	case DEPLOYMENT_MODE_GROUP:
		if len(azs) == 1 {
			return warehousePlacement{policy: SPECIFY_AZ, specifyAZ: azs[0]}
		}
		return warehousePlacement{policy: MULTI_AZ, specifiedAZs: azs}
	}

	policy, _ := whMap["distribution_policy"].(string)
	specifyAZ, _ := whMap["specify_az"].(string)
	return warehousePlacement{policy: policy, specifyAZ: specifyAZ, specifiedAZs: azs}
}

func (p warehousePlacement) equal(other warehousePlacement) bool {
	if p.policy != other.policy {
		return false
	}
	switch p.policy {
	case SPECIFY_AZ:
		return p.specifyAZ == other.specifyAZ
	case MULTI_AZ:
		return equalAsSet(p.specifiedAZs, other.specifiedAZs)
	case CROSSING_AZ:
		return p.allAZs() && other.allAZs() || equalAsSet(p.specifiedAZs, other.specifiedAZs)
	}
	return true
}

// allAZs reports whether a Node warehouse runs in every AZ of its network. A
// network has at most 3 AZs, so naming 3 says the same as naming none, and the
// API refuses a change from one to the other as no change.
func (p warehousePlacement) allAZs() bool {
	return p.policy == CROSSING_AZ && (len(p.specifiedAZs) == 0 || len(p.specifiedAZs) == maxWarehouseAZs)
}

// needsChangeTo reports whether the backend has to move the warehouse from p to
// other. A block that declares no placement leaves the warehouse where it is,
// see suppressPinnedPolicyDiff; dropping a multi_az placement is the exception
// and still reaches the backend, which refuses it.
func (p warehousePlacement) needsChangeTo(other warehousePlacement) bool {
	if len(other.policy) == 0 && p.policy != MULTI_AZ {
		return false
	}
	return !p.equal(other)
}

// isNoDistributionChange recognizes the API's answer to a change that would
// leave the warehouse as it is.
func isNoDistributionChange(err error) bool {
	return err != nil && strings.Contains(err.Error(), "no change in distribution policy")
}

// changeSetsNodeCount reports whether changing the distribution from p to
// other already brings the warehouse to its new node count, leaving nothing to
// scale: a policy change honors the requested count, and multi_az recomputes
// the total when its AZ count changes. Swapping AZs one for one does not.
func (p warehousePlacement) changeSetsNodeCount(other warehousePlacement) bool {
	if len(other.policy) == 0 {
		return false
	}
	if p.policy != other.policy {
		return true
	}
	return p.policy == MULTI_AZ && len(p.specifiedAZs) != len(other.specifiedAZs)
}

// describe names the placement in the words the block was written in.
func (p warehousePlacement) describe(deploymentMode bool) string {
	if !deploymentMode {
		return p.policy
	}
	switch p.policy {
	case SPECIFY_AZ:
		return "Group with 1 AZ"
	case MULTI_AZ:
		return fmt.Sprintf("Group with %d AZs", len(p.specifiedAZs))
	case CROSSING_AZ:
		if p.allAZs() {
			return "Node over all AZs"
		}
		return fmt.Sprintf("Node with %d AZs", len(p.specifiedAZs))
	}
	return p.policy
}

// validateDeploymentMode checks the arguments that go with deployment_mode.
func validateDeploymentMode(whLabel string, whMap map[string]interface{}) error {
	for _, legacy := range []string{"distribution_policy", "specify_az"} {
		if v, _ := whMap[legacy].(string); len(v) > 0 {
			return fmt.Errorf("%s: deployment_mode cannot be used together with the deprecated %s", whLabel, legacy)
		}
	}

	azs := toStringSlice(whMap["specified_azs"])
	if whMap["deployment_mode"] == DEPLOYMENT_MODE_NODE {
		if len(azs) == 1 || len(azs) > maxWarehouseAZs {
			return fmt.Errorf("%s: specified_azs must contain 2 or 3 AZs, or be left out for all AZs of the cluster, when deployment_mode is %q", whLabel, DEPLOYMENT_MODE_NODE)
		}
	} else if len(azs) < 1 || len(azs) > maxWarehouseAZs {
		return fmt.Errorf("%s: specified_azs must contain 1 to 3 AZs when deployment_mode is %q", whLabel, DEPLOYMENT_MODE_GROUP)
	}
	seen := make(map[string]struct{}, len(azs))
	for _, az := range azs {
		if len(strings.TrimSpace(az)) == 0 {
			return fmt.Errorf("%s: specified_azs must not contain an empty AZ", whLabel)
		}
		if _, ok := seen[az]; ok {
			return fmt.Errorf("%s: specified_azs must be distinct, %q is repeated", whLabel, az)
		}
		seen[az] = struct{}{}
	}
	return nil
}

// setPlacementAttrs writes the placement the backend reports into whMap, in
// the form the block already uses (known from prior), so that neither form
// shows a diff after a refresh. A block that declares no placement reads back in
// the deprecated form, whose diffs suppressPinnedPolicyDiff absorbs. With no
// prior block, as on import, it uses deployment_mode.
func setPlacementAttrs(whMap, prior map[string]interface{}, wh *cluster.Warehouse, multiAz bool) {
	setWarehouseAZPlacement(whMap, multiAz, wh)
	whMap["deployment_mode"] = ""
	if !multiAz || (prior != nil && !usesDeploymentMode(prior)) {
		return
	}

	whMap["distribution_policy"] = ""
	whMap["specify_az"] = ""
	whMap["specified_azs"] = []string{}
	switch wh.DistributionPolicyStr {
	case SPECIFY_AZ:
		whMap["deployment_mode"] = DEPLOYMENT_MODE_GROUP
		whMap["specified_azs"] = []string{wh.SpecifyAZ}
	case MULTI_AZ:
		whMap["deployment_mode"] = DEPLOYMENT_MODE_GROUP
		whMap["specified_azs"] = wh.SpecifiedAZs
	case CROSSING_AZ:
		whMap["deployment_mode"] = DEPLOYMENT_MODE_NODE
		// All AZs can be said by naming them or by leaving them out: keep the
		// way the block says it.
		live := warehousePlacement{policy: CROSSING_AZ, specifiedAZs: wh.SpecifiedAZs}
		if priorPlacement := placementOf(prior); usesDeploymentMode(prior) && priorPlacement.allAZs() && live.allAZs() {
			live = priorPlacement
		}
		if len(live.specifiedAZs) > 0 {
			whMap["specified_azs"] = live.specifiedAZs
		}
	}
}

// warehouseByName finds a warehouse block of a "warehouse" list by its name.
func warehouseByName(warehouses interface{}, name string) map[string]interface{} {
	list, _ := warehouses.([]interface{})
	for _, v := range list {
		if whMap, ok := v.(map[string]interface{}); ok && strings.TrimSpace(whMap["name"].(string)) == name {
			return whMap
		}
	}
	return nil
}
