package celerdatabyoc

import (
	"fmt"

	"terraform-provider-celerdatabyoc/common"
)

// The schema validators of the disk size arguments accept everything up to the AWS gp3 limit
// (65,536 GB) because schema validation does not see `csp`. The checks in this file apply the
// limit of the cluster's own cloud. They read only the configuration, so each CustomizeDiff runs
// them before it asks the control plane anything.

// attrGetter is the read access the volume limit checks need. Both *schema.ResourceDiff (at plan
// time) and *schema.ResourceData satisfy it.
type attrGetter interface {
	Get(key string) interface{}
}

// checkBlockSizeLimit checks the size arguments keys of one block against the limit of csp. path
// is how the error names the block.
func checkBlockSizeLimit(csp, path string, block map[string]interface{}, keys ...string) error {
	for _, key := range keys {
		size, _ := block[key].(int)
		if err := common.CheckVolumeSizeForCsp(csp, path+"."+key, size); err != nil {
			return err
		}
	}
	return nil
}

// checkVolumeConfigSizeLimits checks `vol_size` of the named top-level volume config blocks
// against the limit of the cluster's cloud.
func checkVolumeConfigSizeLimits(d attrGetter, blocks ...string) error {
	csp, _ := d.Get("csp").(string)
	for _, name := range blocks {
		if err := checkBlockSizeLimit(csp, name, firstBlock(d.Get(name)), "vol_size"); err != nil {
			return err
		}
	}
	return nil
}

// checkEl2VolumeSizeLimits checks every disk size argument of celerdatabyoc_elastic_cluster_v2:
// the coordinator volume, its autoscaling ceiling and step, and each warehouse's volumes.
func checkEl2VolumeSizeLimits(d attrGetter) error {
	if err := checkVolumeConfigSizeLimits(d, "coordinator_node_volume_config"); err != nil {
		return err
	}

	csp, _ := d.Get("csp").(string)
	autoscaling := firstBlock(d.Get("coordinator_node_volume_autoscaling"))
	if err := checkBlockSizeLimit(csp, "coordinator_node_volume_autoscaling", autoscaling,
		"max_size_per_node", "expansion_step_per_node"); err != nil {
		return err
	}

	defaultWh := firstBlock(d.Get("default_warehouse"))
	if err := checkBlockSizeLimit(csp, "default_warehouse.compute_node_volume_config",
		firstBlock(defaultWh["compute_node_volume_config"]), "vol_size"); err != nil {
		return err
	}

	warehouses, _ := d.Get("warehouse").([]interface{})
	for _, item := range warehouses {
		wh, _ := item.(map[string]interface{})
		if err := checkBlockSizeLimit(csp, "compute_node_volume_config",
			firstBlock(wh["compute_node_volume_config"]), "vol_size"); err != nil {
			name, _ := wh["name"].(string)
			return fmt.Errorf("warehouse %q: %w", name, err)
		}
	}
	return nil
}
