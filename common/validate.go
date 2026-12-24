package common

import (
	"fmt"
	"strings"
	"time"

	"terraform-provider-celerdatabyoc/celerdata-sdk/service/cluster"

	"github.com/dlclark/regexp2"
	"github.com/hashicorp/go-cty/cty"
	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
)

// Per-disk size limits of a data volume. "GB" in this product is what EBS calls GiB.
const (
	// MaxAwsVolumeSizeGB is the AWS gp3 limit (64 TiB).
	MaxAwsVolumeSizeGB = 65536
	// MaxVolumeSizeGB is the limit on every other cloud.
	MaxVolumeSizeGB = 16000
)

// volumeSizeRange words the allowed range of a per-disk size argument whose minimum is min.
func volumeSizeRange(min int) string {
	return fmt.Sprintf("The range of values is: [%d,%d] on AWS and [%d,%d] on other clouds",
		min, MaxAwsVolumeSizeGB, min, MaxVolumeSizeGB)
}

func ValidatePassword() schema.SchemaValidateDiagFunc {
	return func(v interface{}, p cty.Path) diag.Diagnostics {
		value := v.(string)
		var diags diag.Diagnostics
		if len(value) == 0 {
			diag := diag.Diagnostic{
				Severity: diag.Error,
				Summary:  "Invalid value",
				Detail:   "Password is required",
			}
			diags = append(diags, diag)
			return diags
		}

		passwordRegex := "^(?=.*[a-zA-Z])(?=.*\\d)(?=.*[!@#$%^&*_]).{8,16}$"
		re := regexp2.MustCompile(passwordRegex, 0)
		if isMatch, _ := re.MatchString(value); !isMatch {
			diag := diag.Diagnostic{
				Severity: diag.Error,
				Summary:  "Invalid value",
				Detail: "The password is required and should be between 8 and 16 characters in length." +
					"It is a mix of letters, numbers and symbols. The symbols we now support are !@#$%^&*_",
			}
			diags = append(diags, diag)
		}
		return diags
	}
}

func ValidateVolumeAutoscalingPercentage() schema.SchemaValidateDiagFunc {
	return func(v interface{}, p cty.Path) diag.Diagnostics {
		value := v.(int)
		var diags diag.Diagnostics

		if value < 80 || value > 90 {
			diag := diag.Diagnostic{
				Severity: diag.Error,
				Summary:  "Invalid value",
				Detail:   "Param `trigger_expansion_percentage` is invalid. The range of values is: [80,90]",
			}
			diags = append(diags, diag)
		}
		return diags
	}
}

func ValidateVolumeAutoscalingStepBySize() schema.SchemaValidateDiagFunc {
	return func(v interface{}, p cty.Path) diag.Diagnostics {
		value := v.(int)
		var diags diag.Diagnostics

		if value < 5 || value > MaxAwsVolumeSizeGB {
			diag := diag.Diagnostic{
				Severity: diag.Error,
				Summary:  "Invalid value",
				Detail:   "Param `expansion_step_per_node` is invalid. " + volumeSizeRange(5),
			}
			diags = append(diags, diag)
		}
		return diags
	}
}

func ValidateVolumeAutoscalingStepByPercentage() schema.SchemaValidateDiagFunc {
	return func(v interface{}, p cty.Path) diag.Diagnostics {
		value := v.(int)
		var diags diag.Diagnostics

		if value < 10 || value > 100 {
			diag := diag.Diagnostic{
				Severity: diag.Error,
				Summary:  "Invalid value",
				Detail:   "Param `expansion_percentage_per_node` is invalid. The range of values is: [10,100]",
			}
			diags = append(diags, diag)
		}
		return diags
	}
}

func ValidateVolumeAutoscalingMax() schema.SchemaValidateDiagFunc {
	return func(v interface{}, p cty.Path) diag.Diagnostics {
		value := v.(int)
		var diags diag.Diagnostics

		if value < 50 || value > MaxAwsVolumeSizeGB {
			diag := diag.Diagnostic{
				Severity: diag.Error,
				Summary:  "Invalid value",
				Detail:   "Param `max_size_per_node` is invalid. " + volumeSizeRange(50),
			}
			diags = append(diags, diag)
		}
		return diags
	}
}

// ValidateVolumeSize checks a per-disk size against the widest range any cloud allows. The
// schema does not see `csp`; the resources' CustomizeDiff applies the bound of the cluster's
// cloud with CheckVolumeSizeForCsp.
func ValidateVolumeSize() schema.SchemaValidateDiagFunc {
	return func(v interface{}, p cty.Path) diag.Diagnostics {
		value := v.(int)
		var diags diag.Diagnostics

		if value <= 0 || value > MaxAwsVolumeSizeGB {
			diag := diag.Diagnostic{
				Severity: diag.Error,
				Summary:  "Invalid value",
				Detail:   "Param `vol_size` is invalid. " + volumeSizeRange(1),
			}
			diags = append(diags, diag)
		}
		return diags
	}
}

// MaxVolumeSizeGBForCsp returns the largest size, in GB, of one data disk of a cluster on csp.
func MaxVolumeSizeGBForCsp(csp string) int {
	if csp == cluster.CSP_AWS {
		return MaxAwsVolumeSizeGB
	}
	return MaxVolumeSizeGB
}

// CheckVolumeSizeForCsp enforces the per-cloud upper bound on a disk size, which schema
// validation cannot: ValidateVolumeSize, ValidateVolumeAutoscalingMax and
// ValidateVolumeAutoscalingStepBySize do not see `csp`, so they accept everything up to the AWS
// limit. param names the argument in the error. An empty csp (not known yet while planning) is
// accepted; the check runs again once the value is known.
func CheckVolumeSizeForCsp(csp, param string, size int) error {
	if csp == "" {
		return nil
	}
	limit := MaxVolumeSizeGBForCsp(csp)
	if size <= limit {
		return nil
	}
	if csp == cluster.CSP_AWS {
		return fmt.Errorf("`%s` (%d) exceeds the maximum of %d GB per disk", param, size, limit)
	}
	return fmt.Errorf("`%s` (%d) exceeds the maximum of %d GB per disk for clusters on %s; larger disks (up to %d GB) are supported only on AWS",
		param, size, limit, csp, MaxAwsVolumeSizeGB)
}

func ValidateSchedulingPolicyTimeZone(i interface{}, k string) ([]string, []error) {
	v, ok := i.(string)
	if !ok {
		return nil, []error{fmt.Errorf("expected type of %s to be string", k)}
	}
	if !cluster.IsValidTimeZoneName(v) {
		return nil, []error{fmt.Errorf("for param `%s`, value:%s is not a valid IANA Time-Zone", k, v)}
	}
	return nil, nil
}

// NormalizeReleaseVersion canonicalises a release channel name ("GA" -> "ga"). The
// backend matches the channel case-insensitively; normalising in the provider keeps the
// value stored in state independent of how the operator spelled it.
func NormalizeReleaseVersion(v string) string {
	return strings.ToLower(strings.TrimSpace(v))
}

func ValidateReleaseVersion(i interface{}, k string) ([]string, []error) {
	v, ok := i.(string)
	if !ok {
		return nil, []error{fmt.Errorf("expected type of %s to be string", k)}
	}
	switch NormalizeReleaseVersion(v) {
	case "stable", "preview", "ga":
		return nil, nil
	default:
		return nil, []error{fmt.Errorf("%s must be one of \"stable\", \"preview\" or \"ga\" (case-insensitive), got: %s", k, v)}
	}
}

func ValidateSchedulingPolicyDateTime(i interface{}, k string) ([]string, []error) {
	v, ok := i.(string)
	if !ok {
		return nil, []error{fmt.Errorf("expected type of %q to be string", k)}
	}

	if strings.TrimSpace(v) == "" {
		return nil, []error{fmt.Errorf("expected %q to not be an empty string or whitespace", k)}
	}
	_, err := time.Parse("2006-01-02 15:04:05", fmt.Sprintf("2025-08-12 10:%s", v))
	if err != nil {
		return nil, []error{fmt.Errorf("invalid time format `%s`. Please enter time in \"HH:mm\" format", v)}
	}
	return nil, nil
}
