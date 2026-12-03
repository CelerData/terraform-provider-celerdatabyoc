package celerdatabyoc

import (
	"strings"
	"testing"

	"terraform-provider-celerdatabyoc/celerdata-sdk/service/cluster"
)

func singleConditionPolicy(scaleType cluster.WhScalingType, metric cluster.MetricType, durationSeconds int64, value string) *cluster.WarehouseAutoScalingConfig {
	return &cluster.WarehouseAutoScalingConfig{
		MinSize: 1,
		MaxSize: 2,
		PolicyItem: []*cluster.WearhouseScalingPolicyItem{{
			Type:     int32(scaleType),
			StepSize: 1,
			Conditions: []*cluster.WearhouseScalingCondition{{
				Type:            int32(metric),
				DurationSeconds: durationSeconds,
				Value:           value,
			}},
		}},
	}
}

func TestValidateAutoScalingPolicyConditionDuration(t *testing.T) {
	cases := []struct {
		name      string
		scaleType cluster.WhScalingType
		metric    cluster.MetricType
		duration  int64
		value     string
		wantErr   string
	}{
		{"cpu below minimum", cluster.WhScalingType_SCALE_OUT, cluster.MetricType_AVERAGE_CPU_UTILIZATION, 119, "80", "at least (120), got 119"},
		{"cpu zero", cluster.WhScalingType_SCALE_OUT, cluster.MetricType_AVERAGE_CPU_UTILIZATION, 0, "80", "at least (120), got 0"},
		{"cpu at minimum", cluster.WhScalingType_SCALE_OUT, cluster.MetricType_AVERAGE_CPU_UTILIZATION, 120, "80", ""},
		{"cpu above minimum", cluster.WhScalingType_SCALE_IN, cluster.MetricType_AVERAGE_CPU_UTILIZATION, 300, "20", ""},
		{"slots utilization below minimum", cluster.WhScalingType_SCALE_IN, cluster.MetricType_WAREHOUSE_RESOURCE_UTILIZATION, 60, "5", "at least (120), got 60"},
		{"slots utilization at minimum", cluster.WhScalingType_SCALE_IN, cluster.MetricType_WAREHOUSE_RESOURCE_UTILIZATION, 120, "5", ""},
		{"queue length has no window", cluster.WhScalingType_SCALE_OUT, cluster.MetricType_QUERY_QUEUE_LENGTH, 0, "5", ""},
		{"queue length rejects a window", cluster.WhScalingType_SCALE_OUT, cluster.MetricType_QUERY_QUEUE_LENGTH, 120, "5", "value should be 0"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateAutoScalingPolicy(singleConditionPolicy(tc.scaleType, tc.metric, tc.duration, tc.value))
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %v, want it to contain %q", err, tc.wantErr)
			}
		})
	}
}
