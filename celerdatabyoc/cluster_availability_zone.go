package celerdatabyoc

import (
	"errors"
	"fmt"
	"strings"

	"github.com/hashicorp/go-cty/cty"
	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"

	"terraform-provider-celerdatabyoc/celerdata-sdk/service/cluster"
	"terraform-provider-celerdatabyoc/celerdata-sdk/service/network"
)

const availabilityZoneKey = "availability_zone"

const availabilityZoneDescription = "The availability zone in which a single-AZ cluster is deployed on GCP (for example, `us-central1-a`) or Azure (`1`, `2` or `3`). " +
	"All nodes of the cluster are created in it, including those of warehouses added later. If omitted, CelerData chooses the zone, and this attribute reports the zone the cluster runs in. " +
	"It can only be chosen when the cluster is created: changing it to another zone is an error and never replaces the cluster. " +
	"Filling in the current zone of an existing cluster is accepted but does not pin the cluster to it. " +
	"It cannot be set on AWS, where the zone is decided by the subnet of the network configuration, or with a multi-AZ network. " +
	"Requires a CelerData Cloud BYOC backend that supports choosing the availability zone."

// availabilityZoneSchema is Optional+Computed so that omitting the argument never plans a change,
// whatever zone the backend reports, and not ForceNew so that no edit of it replaces a cluster.
func availabilityZoneSchema() *schema.Schema {
	return &schema.Schema{
		Type:        schema.TypeString,
		Optional:    true,
		Computed:    true,
		Description: availabilityZoneDescription,
	}
}

// configuredAvailabilityZone returns the zone written in the configuration, "" when there is none.
// known is false while the value depends on something not created yet. The raw config is used
// because the merged value also holds the zone the backend chose.
func configuredAvailabilityZone(rawConfig cty.Value) (az string, known bool) {
	if !rawConfig.IsKnown() {
		return "", false
	}
	if rawConfig.IsNull() || !rawConfig.Type().IsObjectType() || !rawConfig.Type().HasAttribute(availabilityZoneKey) {
		return "", true
	}
	v := rawConfig.GetAttr(availabilityZoneKey)
	if !v.IsKnown() {
		return "", false
	}
	if v.IsNull() {
		return "", true
	}
	return v.AsString(), true
}

// availabilityZoneUse is a configured zone and the cluster it is configured for.
type availabilityZoneUse struct {
	az, csp    string
	multiAZ    bool // the network is known to be multi-AZ
	newCluster bool
	// The rest applies to existing clusters only.
	converting bool   // network_id changes, which only a conversion to multi-AZ may do
	current    string // the zone in state
}

// check returns why the zone cannot be used. AWS and multi-AZ clusters have no zone in state, so
// they are told apart before the zone is compared.
func (u availabilityZoneUse) check() error {
	switch {
	case u.az == "":
		return nil
	case strings.EqualFold(u.csp, cluster.CSP_AWS):
		return errors.New("`availability_zone` is not supported on AWS: the availability zone is decided by the network's subnet. Remove `availability_zone` and choose the zone with the `subnet_id` of the `celerdatabyoc_aws_network`")
	case u.converting:
		return errors.New("`availability_zone` cannot be set when `network_id` changes to convert the cluster to multi-AZ. Remove `availability_zone` in the same change")
	case u.multiAZ:
		return errors.New("`availability_zone` cannot be set with a multi-AZ network. Remove `availability_zone` and set the warehouse's `distribution_policy` and `specify_az` or `specified_azs` instead")
	case u.newCluster || u.az == u.current:
		return nil
	case u.current == "":
		return fmt.Errorf("`availability_zone` is set to %q, but the cluster has no `availability_zone` recorded in the state. Run the plan with refresh enabled; if this error remains, the CelerData backend does not report the availability zone of this cluster. Remove `availability_zone` from the configuration", u.az)
	default:
		return fmt.Errorf("`availability_zone` cannot be changed after the cluster is created: the cluster is in %q and the configuration has %q. "+
			"If you did not edit it, the zone was not chosen when the cluster was created and its nodes have moved since. "+
			"Remove `availability_zone` from the configuration, or set it to %q", u.current, u.az, u.current)
	}
}

// customizeAvailabilityZoneDiff checks the configured zone at plan time. net is the network of the
// plan, nil while it is unknown; Create and Update check again.
func customizeAvailabilityZoneDiff(d *schema.ResourceDiff, net *network.Network) error {
	az, known := configuredAvailabilityZone(d.GetRawConfig())
	if !known {
		return nil
	}
	old, _ := d.GetChange(availabilityZoneKey)
	use := availabilityZoneUse{
		az:         az,
		csp:        d.Get("csp").(string),
		multiAZ:    net != nil && net.MultiAz,
		newCluster: d.Id() == "",
		current:    old.(string),
	}
	use.converting = !use.newCluster && d.HasChange("network_id") && (net == nil || net.MultiAz)
	if az == "" && use.converting && use.current != "" {
		// A multi-AZ cluster has no zone of its own; it reads back empty.
		return d.SetNewComputed(availabilityZoneKey)
	}
	return use.check()
}

// checkAvailabilityZoneUpdate repeats the check at apply time, for a zone that was unknown in the
// plan. It must not rely on HasChange: a zone planned as unknown always looks changed.
func checkAvailabilityZoneUpdate(d *schema.ResourceData) diag.Diagnostics {
	az, _ := configuredAvailabilityZone(d.GetRawConfig())
	old, _ := d.GetChange(availabilityZoneKey)
	err := availabilityZoneUse{az: az, csp: d.Get("csp").(string), converting: d.HasChange("network_id"), current: old.(string)}.check()
	if err != nil {
		d.Partial(true) // nothing was changed: keep the old state
		return diag.FromErr(err)
	}
	return nil
}

// availabilityZoneMismatch reports a new cluster that is not in the zone it was requested in. Call
// it after the cluster was read back. It is a warning because an error would taint the cluster, and
// the next apply would destroy it and deploy another one, to the same effect. It is not forgotten:
// while the zone stays in the configuration, every later plan fails.
func availabilityZoneMismatch(d *schema.ResourceData, requested string) diag.Diagnostics {
	actual := d.Get(availabilityZoneKey).(string)
	if d.Id() == "" || requested == "" || actual == requested {
		return nil
	}
	reason := fmt.Sprintf("The cluster was deployed in %q.", actual)
	if actual == "" {
		reason = "The CelerData backend does not report the cluster's availability zone. It probably does not support `availability_zone` yet and has chosen the zone itself."
	}
	return diag.Diagnostics{{
		Severity: diag.Warning,
		Summary:  fmt.Sprintf("Cluster %s may not be in the requested availability_zone %q", d.Id(), requested),
		Detail: reason + " The cluster is running and is kept in the state. The next plan will fail until you either remove `availability_zone` to keep the cluster where it is, " +
			"or destroy the cluster and create it again once the backend supports the argument.",
	}}
}
