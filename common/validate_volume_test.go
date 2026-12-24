package common

import (
	"strings"
	"testing"

	"github.com/hashicorp/go-cty/cty"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
)

// runIntValidator returns the error detail a schema validator reports for v, or "" when it accepts v.
func runIntValidator(f schema.SchemaValidateDiagFunc, v int) string {
	diags := f(v, cty.Path{})
	if !diags.HasError() {
		return ""
	}
	return diags[0].Detail
}

// Schema validation does not see `csp`, so the schema-level range is the widest one (AWS gp3,
// 65,536 GB). The per-cloud bound is CheckVolumeSizeForCsp.
func TestValidateVolumeSize(t *testing.T) {
	tests := []struct {
		size    int
		wantErr bool
	}{
		{-1, true},
		{0, true},
		{1, false},
		{16000, false},
		{16001, false}, // rejected before CLD-38423
		{65536, false},
		{65537, true},
	}
	for _, tt := range tests {
		detail := runIntValidator(ValidateVolumeSize(), tt.size)
		if (detail != "") != tt.wantErr {
			t.Errorf("vol_size %d: error = %q, wantErr %v", tt.size, detail, tt.wantErr)
		}
	}

	detail := runIntValidator(ValidateVolumeSize(), 65537)
	for _, want := range []string{"`vol_size`", "[1,65536]", "AWS", "[1,16000]"} {
		if !strings.Contains(detail, want) {
			t.Errorf("range message %q does not mention %q", detail, want)
		}
	}
}

func TestValidateVolumeAutoscalingMax(t *testing.T) {
	tests := []struct {
		size    int
		wantErr bool
	}{
		{49, true},
		{50, false},
		{16000, false},
		{16001, false}, // rejected before CLD-38423
		{65536, false},
		{65537, true},
	}
	for _, tt := range tests {
		detail := runIntValidator(ValidateVolumeAutoscalingMax(), tt.size)
		if (detail != "") != tt.wantErr {
			t.Errorf("max_size_per_node %d: error = %q, wantErr %v", tt.size, detail, tt.wantErr)
		}
	}

	detail := runIntValidator(ValidateVolumeAutoscalingMax(), 65537)
	for _, want := range []string{"`max_size_per_node`", "[50,65536]", "AWS", "[50,16000]"} {
		if !strings.Contains(detail, want) {
			t.Errorf("range message %q does not mention %q", detail, want)
		}
	}
}

func TestValidateVolumeAutoscalingStepBySize(t *testing.T) {
	tests := []struct {
		size    int
		wantErr bool
	}{
		{4, true},
		{5, false},
		{16000, false},
		{16001, false}, // rejected before CLD-38423
		{65536, false},
		{65537, true},
	}
	for _, tt := range tests {
		detail := runIntValidator(ValidateVolumeAutoscalingStepBySize(), tt.size)
		if (detail != "") != tt.wantErr {
			t.Errorf("expansion_step_per_node %d: error = %q, wantErr %v", tt.size, detail, tt.wantErr)
		}
	}

	detail := runIntValidator(ValidateVolumeAutoscalingStepBySize(), 65537)
	for _, want := range []string{"`expansion_step_per_node`", "[5,65536]", "AWS", "[5,16000]"} {
		if !strings.Contains(detail, want) {
			t.Errorf("range message %q does not mention %q", detail, want)
		}
	}
}

func TestMaxVolumeSizeGBForCsp(t *testing.T) {
	for csp, want := range map[string]int{
		"aws":   65536,
		"azure": 16000,
		"gcp":   16000,
	} {
		if got := MaxVolumeSizeGBForCsp(csp); got != want {
			t.Errorf("MaxVolumeSizeGBForCsp(%q) = %d, want %d", csp, got, want)
		}
	}
}

func TestCheckVolumeSizeForCsp(t *testing.T) {
	tests := []struct {
		name    string
		csp     string
		size    int
		wantErr bool
	}{
		{"aws at the old cap", "aws", 16000, false},
		{"aws above the old cap", "aws", 16001, false},
		{"aws at the gp3 limit", "aws", 65536, false},
		{"aws above the gp3 limit", "aws", 65537, true},
		{"azure at its limit", "azure", 16000, false},
		{"azure above its limit", "azure", 16001, true},
		{"gcp at its limit", "gcp", 16000, false},
		{"gcp above its limit", "gcp", 16001, true},
		{"unset size", "azure", 0, false},
		// `csp` can be unknown while planning; the check runs again once it is known.
		{"cloud not known yet", "", 65536, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := CheckVolumeSizeForCsp(tt.csp, "be_volume_config.vol_size", tt.size)
			if (err != nil) != tt.wantErr {
				t.Fatalf("CheckVolumeSizeForCsp(%q, %d) = %v, wantErr %v", tt.csp, tt.size, err, tt.wantErr)
			}
		})
	}

	err := CheckVolumeSizeForCsp("azure", "be_volume_config.vol_size", 20000)
	if err == nil {
		t.Fatal("expected an error for a 20000 GB disk on azure")
	}
	for _, want := range []string{"`be_volume_config.vol_size`", "20000", "16000", "azure", "65536", "AWS"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %q", err.Error(), want)
		}
	}
}
