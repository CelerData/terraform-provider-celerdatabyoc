package celerdatabyoc

import (
	"fmt"
	"strings"

	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
)

// storageWarnings turns the `warnings` of a successful storage response into a Terraform warning.
//
// The control plane returns them from the deploy, create-warehouse, modify-volume and
// scale-size endpoints when the configured disk IOPS or throughput exceed the baseline EBS
// limits of the instance type. They never block the request, so the result holds no error.
//
// All strings of one response go into one diagnostic, and its summary names the cluster and
// the target (for example `warehouse "wh1"`). Terraform groups warnings by summary and prints
// only the first detail of a group ("and one more similar warning elsewhere"), so a diagnostic
// per string would hide the IOPS warning behind the throughput warning, and a summary without
// the target would hide every warehouse but one.
func storageWarnings(clusterID, target string, warnings []string) diag.Diagnostics {
	details := make([]string, 0, len(warnings))
	for _, w := range warnings {
		if w = strings.TrimSpace(w); w != "" {
			details = append(details, w)
		}
	}
	if len(details) == 0 {
		return nil
	}
	return diag.Diagnostics{{
		Severity: diag.Warning,
		Summary:  fmt.Sprintf("Storage settings exceed the instance type's EBS limits (cluster %s, %s)", clusterID, target),
		Detail:   strings.Join(details, "\n"),
	}}
}

// warehouseTarget names a warehouse in a storage warning.
func warehouseTarget(warehouseName string) string {
	return fmt.Sprintf("warehouse %q", warehouseName)
}
