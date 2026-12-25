package celerdatabyoc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"regexp"
	"strings"
	"time"

	"terraform-provider-celerdatabyoc/celerdata-sdk/client"
	"terraform-provider-celerdatabyoc/celerdata-sdk/service/cluster"
	"terraform-provider-celerdatabyoc/celerdata-sdk/service/network"
	"terraform-provider-celerdatabyoc/common"

	"github.com/google/uuid"
	"github.com/hashicorp/go-cty/cty"
	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/validation"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	DEFAULT_WAREHOUSE_NAME = "default_warehouse"
	CROSSING_AZ            = "crossing_az"
	SPECIFY_AZ             = "specify_az"
	MULTI_AZ               = "multi_az"
)

// V2 support multi-warehouse
func resourceElasticClusterV2() *schema.Resource {
	return &schema.Resource{
		ReadContext:   resourceElasticClusterV2Read,
		CreateContext: resourceElasticClusterV2Create,
		UpdateContext: resourceElasticClusterV2Update,
		DeleteContext: resourceElasticClusterV2Delete,
		Schema: map[string]*schema.Schema{
			"id": {
				Type:     schema.TypeString,
				Computed: true,
			},
			"csp": {
				Type:     schema.TypeString,
				Required: true,
			},
			"region": {
				Type:     schema.TypeString,
				Required: true,
			},
			"cluster_state": {
				Type:     schema.TypeString,
				Computed: true,
			},
			"cluster_name": {
				Type:         schema.TypeString,
				Required:     true,
				ValidateFunc: validation.StringMatch(regexp.MustCompile(`^[0-9a-zA-Z_-]{1,32}$`), "The cluster name is restricted to a maximum length of 32 characters and can only consist of alphanumeric characters (a-z, A-Z, 0-9), hyphens (-), and underscores (_)."),
			},
			"coordinator_node_size": {
				Type:         schema.TypeString,
				Required:     true,
				ValidateFunc: validation.StringIsNotEmpty,
			},
			"coordinator_node_count": {
				Type:         schema.TypeInt,
				Optional:     true,
				Default:      1,
				ValidateFunc: validation.IntInSlice([]int{1, 3, 5, 6, 7, 8, 9, 10, 11}),
			},
			"coordinator_node_volume_config": {
				Type:     schema.TypeList,
				Optional: true,
				MaxItems: 1,
				Elem: &schema.Resource{
					Schema: map[string]*schema.Schema{
						"vol_size": {
							Type:             schema.TypeInt,
							Optional:         true,
							Default:          150,
							ValidateDiagFunc: common.ValidateVolumeSize(),
						},
						"iops": {
							Type:         schema.TypeInt,
							Optional:     true,
							ValidateFunc: validation.IntAtLeast(0),
							Computed:     true,
						},
						"throughput": {
							Type:         schema.TypeInt,
							Optional:     true,
							ValidateFunc: validation.IntAtLeast(0),
							Computed:     true,
						},
					},
				},
			},
			"coordinator_node_volume_autoscaling": {
				Type:     schema.TypeList,
				Optional: true,
				MaxItems: 1,
				Elem: &schema.Resource{
					Schema: map[string]*schema.Schema{
						"enable": {
							Type:     schema.TypeBool,
							Optional: true,
							Default:  true,
						},
						"trigger_expansion_percentage": {
							Type:             schema.TypeInt,
							Optional:         true,
							Default:          85,
							ValidateDiagFunc: common.ValidateVolumeAutoscalingPercentage(),
						},
						"expansion_step_per_node": {
							Type:     schema.TypeInt,
							Optional: true,
							// no default value, but the user should set one of expansion_step_per_node and expansion_percentage_per_node
							ValidateDiagFunc: common.ValidateVolumeAutoscalingStepBySize(),
						},
						"expansion_percentage_per_node": {
							Type:     schema.TypeInt,
							Optional: true,
							// no default value, but the user should set one of expansion_step_per_node and expansion_percentage_per_node
							ValidateDiagFunc: common.ValidateVolumeAutoscalingStepByPercentage(),
						},
						"max_size_per_node": {
							Type:             schema.TypeInt,
							Optional:         true,
							Default:          500,
							ValidateDiagFunc: common.ValidateVolumeAutoscalingMax(),
						},
					},
				},
			},
			"custom_ami": {
				Type:     schema.TypeList,
				Optional: true,
				Computed: true,
				MaxItems: 1,
				Elem: &schema.Resource{
					Schema: map[string]*schema.Schema{
						"ami": {
							Type:         schema.TypeString,
							Required:     true,
							ValidateFunc: validation.StringIsNotEmpty,
						},
						"os": {
							Type:         schema.TypeString,
							Required:     true,
							ValidateFunc: validation.StringInSlice([]string{"al2023"}, false),
						},
					},
				},
			},
			"default_warehouse": {
				Type:     schema.TypeList,
				Required: true,
				MinItems: 1,
				MaxItems: 1,
				Elem: &schema.Resource{
					Schema: map[string]*schema.Schema{
						"name": {
							Type:     schema.TypeString,
							Computed: true,
						},
						"compute_node_size": {
							Type:         schema.TypeString,
							Required:     true,
							ValidateFunc: validation.StringIsNotEmpty,
						},
						"compute_node_count": {
							Type:         schema.TypeInt,
							Optional:     true,
							Default:      3,
							ValidateFunc: validation.IntAtLeast(1),
							Description:  "Total compute node count. When deployment_mode is \"Group\" with 2 or 3 specified_azs, must be a positive multiple of len(specified_azs). While auto_scaling_policy is active this is the declared (initial) count only: the autoscaler owns the live count, and changes to this value are saved but not applied until auto_scaling_policy is removed. min_size/max_size only bound the autoscaler's moves and do not resize the warehouse by themselves.",
						},
						"deployment_mode": {
							Type:         schema.TypeString,
							Optional:     true,
							ValidateFunc: validation.StringInSlice([]string{DEPLOYMENT_MODE_GROUP, DEPLOYMENT_MODE_NODE}, false),
							Description:  "How compute nodes are placed across AZs. \"Group\" runs one CN group in each of specified_azs (1 to 3 AZs); \"Node\" spreads the nodes of one CN group over specified_azs (2 or 3 AZs), or over all AZs of the cluster when it is left out.",
						},
						"distribution_policy": {
							Type:       schema.TypeString,
							Optional:   true,
							Deprecated: "Use deployment_mode instead.",
							ValidateFunc: validation.StringInSlice([]string{
								SPECIFY_AZ,
								CROSSING_AZ,
								MULTI_AZ,
							}, false),
							DiffSuppressFunc: suppressPinnedPolicyDiff,
						},
						"specify_az": {
							Type:             schema.TypeString,
							Optional:         true,
							Deprecated:       "Use deployment_mode = \"Group\" with one AZ in specified_azs instead.",
							DiffSuppressFunc: suppressPinnedSpecifyAzDiff,
						},
						"specified_azs": {
							Type:             schema.TypeList,
							Optional:         true,
							MaxItems:         3,
							Elem:             &schema.Schema{Type: schema.TypeString},
							DiffSuppressFunc: suppressSpecifiedAZsDiff,
						},
						"cngroup_size": {
							Type:        schema.TypeInt,
							Computed:    true,
							Description: "Per-cngroup VM count, derived as effective_compute_node_count / cngroup_count. Read-only.",
						},
						"cngroup_count": {
							Type:        schema.TypeInt,
							Computed:    true,
							Description: "Current cngroup count as reported by the backend. Read-only. Scale-in cannot bring compute_node_count below this value.",
						},
						"effective_compute_node_count": {
							Type:        schema.TypeInt,
							Computed:    true,
							Description: "Live compute node count as reported by the backend. Read-only. Differs from compute_node_count while auto scaling or scheduled scaling has moved the warehouse.",
						},
						"resource_tags": {
							Type:        schema.TypeMap,
							Optional:    true,
							Elem:        &schema.Schema{Type: schema.TypeString},
							Description: "A map of tags to assign to the resource. For AWS, these are tags; for GCP, these are labels.",
						},
						"compute_node_volume_config": {
							Type:     schema.TypeList,
							Optional: true,
							MaxItems: 1,
							Elem: &schema.Resource{
								Schema: map[string]*schema.Schema{
									"vol_number": {
										Description: "Specifies the number of disk. The default value is 2.",
										Type:        schema.TypeInt,
										Optional:    true,
										Default:     2,
										ValidateFunc: func(i interface{}, k string) (warnings []string, errors []error) {
											v, ok := i.(int)
											if !ok {
												errors = append(errors, fmt.Errorf("expected type of %s to be int", k))
												return warnings, errors
											}

											if v < 1 || v > 16 {
												errors = append(errors, fmt.Errorf("%s`s value is invalid. The range of values is: [1,16]", k))
											}

											return warnings, errors
										},
									},
									"vol_size": {
										Description:      "Specifies the size of a single disk in GB. The default size for per disk is 100GB.",
										Type:             schema.TypeInt,
										Optional:         true,
										Default:          100,
										ValidateDiagFunc: common.ValidateVolumeSize(),
									},
									"iops": {
										Type:         schema.TypeInt,
										Optional:     true,
										ValidateFunc: validation.IntAtLeast(0),
										Computed:     true,
									},
									"throughput": {
										Type:         schema.TypeInt,
										Optional:     true,
										ValidateFunc: validation.IntAtLeast(0),
										Computed:     true,
									},
								},
							},
						},
						"auto_scaling_policy": {
							Type:     schema.TypeString,
							Optional: true,
							ValidateFunc: func(i interface{}, s string) ([]string, []error) {
								err := ValidateAutoScalingPolicyStr(i.(string))
								if err != nil {
									return nil, []error{err}
								}
								return nil, nil
							},
						},
						"scheduled_scaling_policy":            warehouseScheduledScalingPolicySchema(),
						"scheduled_scaling_policy_extra_info": warehouseScheduledScalingPolicyExtraInfoSchema(),
						"compute_node_configs": {
							Type:     schema.TypeMap,
							Optional: true,
							Elem:     &schema.Schema{Type: schema.TypeString},
						},
					},
				},
			},
			"warehouse": {
				Type:     schema.TypeList,
				Optional: true,
				Elem: &schema.Resource{
					Schema: map[string]*schema.Schema{
						"name": {
							Type:     schema.TypeString,
							Required: true,
							ValidateFunc: func(i interface{}, k string) (warnings []string, errors []error) {
								whName := i.(string)
								if len(whName) == 0 {
									errors = append(errors, fmt.Errorf("%s`s value is invalid. Warehouse name can not be empty", k))
								} else if whName == DEFAULT_WAREHOUSE_NAME {
									errors = append(errors, fmt.Errorf("%s`s value is invalid. Normal warehouses can't be named: %s", k, DEFAULT_WAREHOUSE_NAME))
								} else if strings.Contains(whName, "-") {
									errors = append(errors, fmt.Errorf("%s`s value is invalid. Warehouse name cannot contain '-'", k))
								}
								return warnings, errors
							},
						},
						"compute_node_size": {
							Type:         schema.TypeString,
							Required:     true,
							ValidateFunc: validation.StringIsNotEmpty,
						},
						"compute_node_count": {
							Type:         schema.TypeInt,
							Optional:     true,
							Default:      3,
							ValidateFunc: validation.IntAtLeast(1),
							Description:  "Total compute node count. When deployment_mode is \"Group\" with 2 or 3 specified_azs, must be a positive multiple of len(specified_azs). While auto_scaling_policy is active this is the declared (initial) count only: the autoscaler owns the live count, and changes to this value are saved but not applied until auto_scaling_policy is removed. min_size/max_size only bound the autoscaler's moves and do not resize the warehouse by themselves.",
						},
						"deployment_mode": {
							Type:         schema.TypeString,
							Optional:     true,
							ValidateFunc: validation.StringInSlice([]string{DEPLOYMENT_MODE_GROUP, DEPLOYMENT_MODE_NODE}, false),
							Description:  "How compute nodes are placed across AZs. \"Group\" runs one CN group in each of specified_azs (1 to 3 AZs); \"Node\" spreads the nodes of one CN group over specified_azs (2 or 3 AZs), or over all AZs of the cluster when it is left out.",
						},
						"distribution_policy": {
							Type:       schema.TypeString,
							Optional:   true,
							Deprecated: "Use deployment_mode instead.",
							ValidateFunc: validation.StringInSlice([]string{
								SPECIFY_AZ,
								CROSSING_AZ,
								MULTI_AZ,
							}, false),
							DiffSuppressFunc: suppressPinnedPolicyDiff,
						},
						"specify_az": {
							Type:             schema.TypeString,
							Optional:         true,
							Deprecated:       "Use deployment_mode = \"Group\" with one AZ in specified_azs instead.",
							DiffSuppressFunc: suppressPinnedSpecifyAzDiff,
						},
						"specified_azs": {
							Type:             schema.TypeList,
							Optional:         true,
							MaxItems:         3,
							Elem:             &schema.Schema{Type: schema.TypeString},
							DiffSuppressFunc: suppressSpecifiedAZsDiff,
						},
						"cngroup_size": {
							Type:        schema.TypeInt,
							Computed:    true,
							Description: "Per-cngroup VM count, derived as effective_compute_node_count / cngroup_count. Read-only.",
						},
						"cngroup_count": {
							Type:        schema.TypeInt,
							Computed:    true,
							Description: "Current cngroup count as reported by the backend. Read-only. Scale-in cannot bring compute_node_count below this value.",
						},
						"effective_compute_node_count": {
							Type:        schema.TypeInt,
							Computed:    true,
							Description: "Live compute node count as reported by the backend. Read-only. Differs from compute_node_count while auto scaling or scheduled scaling has moved the warehouse.",
						},
						"resource_tags": {
							Type:        schema.TypeMap,
							Optional:    true,
							Elem:        &schema.Schema{Type: schema.TypeString},
							Description: "A map of tags to assign to the resource. For AWS, these are tags; for GCP, these are labels.",
						},
						"compute_node_volume_config": {
							Type:     schema.TypeList,
							Optional: true,
							MaxItems: 1,
							Elem: &schema.Resource{
								Schema: map[string]*schema.Schema{
									"vol_number": {
										Description: "Specifies the number of disk. The default value is 2.",
										Type:        schema.TypeInt,
										Optional:    true,
										Default:     2,
										ValidateFunc: func(i interface{}, k string) (warnings []string, errors []error) {
											v, ok := i.(int)
											if !ok {
												errors = append(errors, fmt.Errorf("expected type of %s to be int", k))
												return warnings, errors
											}

											if v < 1 || v > 16 {
												errors = append(errors, fmt.Errorf("%s`s value is invalid. The range of values is: [1,16]", k))
											}

											return warnings, errors
										},
									},
									"vol_size": {
										Description:      "Specifies the size of a single disk in GB. The default size for per disk is 100GB.",
										Type:             schema.TypeInt,
										Optional:         true,
										ValidateDiagFunc: common.ValidateVolumeSize(),
									},
									"iops": {
										Type:         schema.TypeInt,
										Optional:     true,
										ValidateFunc: validation.IntAtLeast(0),
										Computed:     true,
									},
									"throughput": {
										Type:         schema.TypeInt,
										Optional:     true,
										ValidateFunc: validation.IntAtLeast(0),
										Computed:     true,
									},
								},
							},
						},
						"idle_suspend_interval": {
							Type:        schema.TypeInt,
							Description: "Specifies the amount of time (in minutes) during which a warehouse can stay idle. After the specified time period elapses, the warehouse will be automatically suspended.",
							Optional:    true,
							Default:     0,
							ValidateFunc: func(i interface{}, k string) (warnings []string, errors []error) {
								v, ok := i.(int)
								if !ok {
									errors = append(errors, fmt.Errorf("expected type of %s to be int", k))
									return warnings, errors
								}

								if v != 0 {
									if v < 15 || v > 999999 {
										errors = append(errors, fmt.Errorf("the %s range should be [15,999999]", k))
										return warnings, errors
									}
								}
								return warnings, errors
							},
						},
						"auto_scaling_policy": {
							Type:     schema.TypeString,
							Optional: true,
							ValidateFunc: func(i interface{}, s string) ([]string, []error) {
								err := ValidateAutoScalingPolicyStr(i.(string))
								if err != nil {
									return nil, []error{err}
								}
								return nil, nil
							},
						},
						"scheduled_scaling_policy":            warehouseScheduledScalingPolicySchema(),
						"scheduled_scaling_policy_extra_info": warehouseScheduledScalingPolicyExtraInfoSchema(),
						"expected_state": {
							Type:         schema.TypeString,
							Optional:     true,
							Default:      string(cluster.ClusterStateRunning),
							ValidateFunc: validation.StringInSlice([]string{string(cluster.ClusterStateSuspended), string(cluster.ClusterStateRunning)}, false),
						},
						"compute_node_configs": {
							Type:     schema.TypeMap,
							Optional: true,
							Elem:     &schema.Schema{Type: schema.TypeString},
						},
					},
				},
			},
			"warehouse_external_info": {
				Type:     schema.TypeMap,
				Computed: true,
				Elem: &schema.Schema{
					Type: schema.TypeString,
				},
			},
			"resource_tags": {
				Type:        schema.TypeMap,
				Optional:    true,
				Elem:        &schema.Schema{Type: schema.TypeString},
				Description: "A map of tags to assign to the resource. For AWS, these are tags; for GCP, these are labels.",
			},
			"default_admin_password": {
				Type:             schema.TypeString,
				Required:         true,
				Sensitive:        true,
				ValidateDiagFunc: common.ValidatePassword(),
			},
			"data_credential_id": {
				Type:     schema.TypeString,
				Required: true,
			},
			"deployment_credential_id": {
				Type:     schema.TypeString,
				Required: true,
			},
			"network_id": {
				Type:     schema.TypeString,
				Required: true,
			},
			"expected_cluster_state": {
				Type:         schema.TypeString,
				Optional:     true,
				Default:      string(cluster.ClusterStateRunning),
				ValidateFunc: validation.StringInSlice([]string{string(cluster.ClusterStateSuspended), string(cluster.ClusterStateRunning)}, false),
			},
			"free_tier": {
				Type:     schema.TypeBool,
				Computed: true,
			},
			"init_scripts": {
				Type:     schema.TypeSet,
				Optional: true,
				Elem: &schema.Resource{
					Schema: map[string]*schema.Schema{
						"script_path": {
							Type:     schema.TypeString,
							Required: true,
						},
						"logs_dir": {
							Type:     schema.TypeString,
							Required: true,
						},
					},
				},
			},
			"scripts": {
				Type:     schema.TypeSet,
				Optional: true,
				Computed: true,
				Elem: &schema.Resource{
					Schema: map[string]*schema.Schema{
						"script_path": {
							Type:     schema.TypeString,
							Required: true,
						},
						"logs_dir": {
							Type:     schema.TypeString,
							Required: true,
						},
						"rerun": {
							Type:     schema.TypeBool,
							Optional: true,
							Default:  false,
						},
					},
				},
			},
			"run_scripts_parallel": {
				Type:     schema.TypeBool,
				Optional: true,
				Default:  false,
			},
			"enabled_termination_protection": {
				Type:     schema.TypeBool,
				Optional: true,
				Default:  false,
			},
			"enabled_arrow_flight": {
				Type:     schema.TypeBool,
				Optional: true,
				Default:  false,
			},
			"table_name_case_insensitive": {
				Type:     schema.TypeBool,
				Optional: true,
				Default:  false,
			},
			skipInitScriptFailureKey: skipInitScriptFailureSchema(),
			"release_version": {
				Type:         schema.TypeString,
				Description:  "The StarRocks release channel the cluster is deployed on. Valid values: `stable`, `ga`, `preview` (case-insensitive). Default: `stable`. A region may offer several versions per channel; the newest version of the chosen channel at creation time is deployed, and `cluster_version` reports which one that was. This field only takes effect at cluster creation time and cannot be changed afterwards.",
				Optional:     true,
				Default:      "stable",
				ValidateFunc: common.ValidateReleaseVersion,
				StateFunc: func(v interface{}) string {
					return common.NormalizeReleaseVersion(v.(string))
				},
			},
			"cluster_version": {
				Type:        schema.TypeString,
				Computed:    true,
				Description: "The exact StarRocks version the cluster runs: the newest version of `release_version`'s channel at creation time, advanced by later patch upgrades.",
			},
			"audit_loader_plugin_enabled": {
				Type:        schema.TypeBool,
				Optional:    true,
				Default:     false,
				Description: "Whether the audit loader plugin is enabled (default: false)",
			},
			"query_port": {
				Type:     schema.TypeInt,
				Optional: true,
				Default:  9030,
				ValidateFunc: func(i interface{}, k string) (warnings []string, errors []error) {
					v, ok := i.(int)
					if !ok {
						errors = append(errors, fmt.Errorf("expected type of %s to be int", k))
						return warnings, errors
					}
					if v < 1 || v > 65535 {
						errors = append(errors, fmt.Errorf("the %s range should be 1-65535", k))
						return warnings, errors
					}
					if v == 443 {
						errors = append(errors, fmt.Errorf("%s : duplicate port 443 definitions", k))
						return warnings, errors
					}
					return warnings, errors
				},
			},
			"idle_suspend_interval": {
				Type:        schema.TypeInt,
				Description: "Specifies the amount of time (in minutes) during which a cluster can stay idle. After the specified time period elapses, the cluster will be automatically suspended.",
				Optional:    true,
				Default:     0,
				ValidateFunc: func(i interface{}, k string) (warnings []string, errors []error) {
					v, ok := i.(int)
					if !ok {
						errors = append(errors, fmt.Errorf("expected type of %s to be int", k))
						return warnings, errors
					}

					if v != 0 {
						if v < 15 || v > 999999 {
							errors = append(errors, fmt.Errorf("the %s range should be [15,999999]", k))
							return warnings, errors
						}
					}
					return warnings, errors
				},
			},
			"ldap_ssl_certs": {
				Type:     schema.TypeSet,
				Optional: true,
				Elem: &schema.Schema{
					Type: schema.TypeString,
					ValidateFunc: func(i interface{}, k string) (warnings []string, errors []error) {
						value, ok := i.(string)
						if !ok {
							errors = append(errors, fmt.Errorf("expected type of %s to be string", k))
							return warnings, errors
						}

						if len(value) > 0 {
							if !CheckS3Path(value) {
								errors = append(errors, fmt.Errorf("for %s invalid s3 path:%s", k, value))
							}
						} else {
							errors = append(errors, fmt.Errorf("%s`s value cann`t be empty", k))
						}
						return warnings, errors
					},
				},
			},
			"run_scripts_timeout": {
				Type:         schema.TypeInt,
				Optional:     true,
				Default:      3600,
				ValidateFunc: validation.IntAtMost(int(common.DeployOrScaleClusterTimeout.Seconds())),
			},
			"coordinator_node_configs": {
				Type:     schema.TypeMap,
				Optional: true,
				Elem:     &schema.Schema{Type: schema.TypeString},
			},
			"global_session_variables": {
				Type:     schema.TypeMap,
				Optional: true,
				Elem: &schema.Schema{
					Type:         schema.TypeString,
					ValidateFunc: validation.StringIsNotWhiteSpace,
				},
			},
			"ranger_certs_dir": {
				Type:         schema.TypeString,
				Optional:     true,
				ValidateFunc: validation.StringIsNotWhiteSpace,
			},
			"scheduling_policy": {
				Type:     schema.TypeList,
				Optional: true,
				MaxItems: 5,
				Elem: &schema.Resource{
					Schema: map[string]*schema.Schema{
						"policy_name": {
							Type:         schema.TypeString,
							Required:     true,
							ValidateFunc: validation.StringIsNotWhiteSpace,
						},
						"description": {
							Type:         schema.TypeString,
							Optional:     true,
							ValidateFunc: validation.StringIsNotWhiteSpace,
						},
						"time_zone": {
							Type:         schema.TypeString,
							Description:  "IANA Time-Zone",
							Optional:     true,
							Default:      "UTC",
							ValidateFunc: common.ValidateSchedulingPolicyTimeZone,
						},
						"active_days": {
							Type:     schema.TypeSet,
							Required: true,
							MinItems: 1,
							MaxItems: 7,
							Elem: &schema.Schema{
								Type:         schema.TypeString,
								ValidateFunc: validation.StringInSlice(cluster.WeekDays, false),
							},
						},
						"resume_at": {
							Type:         schema.TypeString,
							Optional:     true,
							ValidateFunc: common.ValidateSchedulingPolicyDateTime,
						},
						"suspend_at": {
							Type:         schema.TypeString,
							Optional:     true,
							ValidateFunc: common.ValidateSchedulingPolicyDateTime,
						},
						"enable": {
							Type:     schema.TypeBool,
							Optional: true,
							Default:  true,
						},
					},
				},
			},
			"scheduling_policy_extra_info": {
				Type:     schema.TypeMap,
				Computed: true,
				Elem: &schema.Schema{
					Type: schema.TypeString,
				},
			},
			"ranger_config_id": {
				Type:         schema.TypeString,
				Optional:     true,
				ValidateFunc: validation.StringIsNotWhiteSpace,
			},
			"disable_public_access": {
				Type:     schema.TypeBool,
				Optional: true,
				Default:  false,
			},
		},
		Importer: &schema.ResourceImporter{
			StateContext: schema.ImportStatePassthroughContext,
		},
		Timeouts: &schema.ResourceTimeout{
			Create: schema.DefaultTimeout(common.DeployOrScaleClusterTimeout),
			Update: schema.DefaultTimeout(common.DeployOrScaleClusterTimeout),
		},
		CustomizeDiff: customizeEl2Diff,
	}
}

// validateMultiAzConversionTarget mirrors the backend's validateConvertTargetNetwork
// (sr-cloud-platform central/service/web/service/cluster_convert_multi_az.go) plus the
// single-AZ -> multi-AZ direction gate. old is the cluster's current network; target is
// the network the caller is changing network_id to. It is a pure function (no API calls)
// so both customizeEl2Diff (plan-time, once the target network is known) and
// resourceElasticClusterV2Update (apply-time, immediately before invoking the conversion
// SDK call) can share one source of truth instead of re-deriving these invariants.
func validateMultiAzConversionTarget(old, target *network.Network) error {
	if old.MultiAz && old.BizID != target.BizID {
		return errors.New("changing `network_id` is only supported to convert a single-AZ cluster to multi-AZ (single-AZ network -> multi-AZ network); the cluster's current network is already multi-AZ")
	}
	if !target.MultiAz {
		return errors.New("changing `network_id` is only supported to convert a single-AZ cluster to multi-AZ; the target network is not a multi-AZ network")
	}
	if target.RegionId != old.RegionId || target.CspId != old.CspId {
		return errors.New("the target network must be in the same region and cloud as the cluster's current network")
	}

	rows := target.AZNetWorkInterfaces
	azSet := make(map[string]struct{}, len(rows))
	subnetSet := make(map[string]struct{}, len(rows))
	for _, row := range rows {
		azSet[row.Az] = struct{}{}
		subnetSet[row.SubnetId] = struct{}{}
	}
	if len(rows) != 3 || len(azSet) != 3 {
		return errors.New("the target network must span exactly 3 distinct availability zones")
	}
	// Containment among the AZ rows is the invariant, and it is the ONLY one: the existing FE/BE
	// nodes and the load balancer live in the cluster's current primary subnet and must stay valid
	// after the rebind. The target's own top-level subnet_id is deliberately NOT compared — a
	// natively-multi-AZ network config is allowed an empty top-level subnet, and the conversion
	// derives its primary AZ from the FE leader's AZ rather than from any top-level subnet field.
	// Both backend layers agree (web validateConvertTargetNetwork, data RebindToMultiAzNetworkTx);
	// requiring equality here would reject targets the backend accepts, so a config that applies
	// fine through the console would fail at plan time.
	if _, ok := subnetSet[old.SubnetId]; !ok {
		return errors.New("the target network must include the cluster's current primary subnet among its 3 AZ subnets")
	}
	if target.SecurityGroupId != old.SecurityGroupId {
		return errors.New("the target network's security_group_id must match the cluster's current network's security_group_id")
	}
	return nil
}

func customizeEl2Diff(ctx context.Context, d *schema.ResourceDiff, m interface{}) error {
	if err := checkEl2VolumeSizeLimits(d); err != nil {
		return err
	}

	c := m.(*client.CelerdataClient)
	clusterAPI := cluster.NewClustersAPI(c)
	networkAPI := network.NewNetworkAPI(c)

	csp := d.Get("csp").(string)
	region := d.Get("region").(string)
	isNewResource := d.Id() == ""

	n := d.Get("coordinator_node_size")
	newCoordinatorVmInfoResp, err := clusterAPI.GetVmInfo(ctx, &cluster.GetVmInfoReq{
		Csp:         csp,
		Region:      region,
		ProcessType: string(cluster.ClusterModuleTypeFE),
		VmCate:      n.(string),
	})
	if err != nil {
		log.Printf("[ERROR] query vm info failed, csp:%s region:%s vmCate:%s err:%+v", csp, region, n.(string), err)
		return fmt.Errorf("query vm info failed, csp:%s region:%s vmCate:%s errMsg:%s", csp, region, n.(string), err.Error())
	}
	if newCoordinatorVmInfoResp.VmInfo == nil {
		return fmt.Errorf("vm info not exists, csp:%s region:%s vmCate:%s", csp, region, n.(string))
	}

	warehouses := make([]interface{}, 0)
	warehouses = append(warehouses, d.Get("default_warehouse").([]interface{})[0])
	warehouses = append(warehouses, d.Get("warehouse").([]interface{})...)

	coordinatorNodeCount := d.Get("coordinator_node_count").(int)
	if d.HasChange("coordinator_node_count") {
		_, n := d.GetChange("coordinator_node_count")
		coordinatorNodeCount = n.(int)
	}

	// netIDChanged is true only for a single-AZ -> multi-AZ conversion attempt on an
	// existing cluster (Create always has HasChange("network_id") == false: there is no
	// "old" value to change from).
	netIDChanged := d.HasChange("network_id") && !isNewResource
	newNetID := d.Get("network_id").(string)
	newNetIDKnown := d.NewValueKnown("network_id")
	if len(newNetID) > 0 && newNetIDKnown {
		netResp, err := networkAPI.GetNetwork(ctx, newNetID)
		if err != nil {
			return err
		}

		disablePublicAccess := d.Get("disable_public_access").(bool)
		if disablePublicAccess && len(netResp.Network.VpcEndpointId) == 0 {
			return errors.New("The current cluster does not support disabling public access, the VPC endpoint config could not be found.")
		}

		// Direction first. A revert (multi-AZ -> single-AZ) is illegal whatever the
		// warehouses look like, and the single-AZ branch below would otherwise reject it
		// with "distribution_policy must be empty" -- a message about the wrong thing,
		// since the conversion pins a policy the config never asked for (see
		// suppressPinnedPolicyDiff) and the user cannot clear it while the cluster is on a
		// multi-AZ network.
		if netIDChanged {
			o, _ := d.GetChange("network_id")
			oldNetResp, err := networkAPI.GetNetwork(ctx, o.(string))
			if err != nil {
				return fmt.Errorf("get cluster's current network (%s): %s", o.(string), err.Error())
			}
			if err := validateMultiAzConversionTarget(oldNetResp.Network, netResp.Network); err != nil {
				return err
			}
		}

		if netResp.Network.MultiAz {
			if coordinatorNodeCount < 3 {
				if netIDChanged {
					return errors.New("multi-AZ conversion requires at least 3 coordinators; scale coordinator_node_count to 3 first")
				}
				return errors.New("in multi-AZ deployment mode, the number of coordinator nodes should be greater than or equal to 3")
			}
			// A multi-AZ network with an empty (or "specify_az") warehouse
			// distribution_policy is a legal state: a single->multi conversion leaves
			// warehouse policy untouched, and policy is managed independently at the
			// warehouse level (celerdatabyoc_elastic_cluster_v2.warehouse /
			// default_warehouse, or the change-distribution flow). Only the reverse
			// direction (single-AZ network forbids a non-empty policy) is enforced below.
			// Keeping that pinned state out of the plan's way is suppressPinnedPolicyDiff /
			// suppressPinnedSpecifyAzDiff, on the two attributes themselves.

			// specified_azs must reference AZ *names* that actually exist in the
			// cluster network (e.g. "us-west-2a"), not AZ ids ("usw2-az1") or
			// otherwise absent zones. When no specified_az matches a real subnet
			// the backend silently marks every subnet as standby, so the compute
			// nodes have no usable AZ, the deploy fails and the cluster is rolled
			// back. Reject it here at plan time instead.
			availableAZs := make(map[string]bool, len(netResp.Network.AZNetWorkInterfaces))
			azNames := make([]string, 0, len(netResp.Network.AZNetWorkInterfaces))
			for _, azNet := range netResp.Network.AZNetWorkInterfaces {
				if azNet == nil || len(azNet.Az) == 0 {
					continue
				}
				if !availableAZs[azNet.Az] {
					azNames = append(azNames, azNet.Az)
				}
				availableAZs[azNet.Az] = true
			}
			// Skip when the backend returns no AZ interfaces, to avoid rejecting
			// valid configs on incomplete network data.
			if len(availableAZs) > 0 {
				for i, v := range warehouses {
					vMap := v.(map[string]interface{})
					azs := toStringSlice(vMap["specified_azs"])
					if len(azs) == 0 {
						continue
					}
					whLabel := "default_warehouse"
					if i > 0 {
						whLabel = fmt.Sprintf("warehouse %q", vMap["name"].(string))
					}
					for _, az := range azs {
						if !availableAZs[az] {
							return fmt.Errorf("%s specified_azs contains %q, which is not an availability zone of network %q; valid AZs are %v", whLabel, az, d.Get("network_id").(string), azNames)
						}
					}
				}
			}
		} else {
			for _, v := range warehouses {
				vMap := v.(map[string]interface{})
				if len(vMap["distribution_policy"].(string)) > 0 {
					return errors.New("in single-AZ deployment mode, the distribution_policy parameter of warehouse must be empty")
				}
				if usesDeploymentMode(vMap) {
					return errors.New("in single-AZ deployment mode, the deployment_mode parameter of warehouse must be empty")
				}
			}
		}
	} else if netIDChanged {
		// network_id is changing to a value only known at apply time (e.g. a
		// celerdatabyoc_aws_network created in the same plan). The target's AZ/subnet/
		// security-group invariants can't be checked against a real network yet — that
		// full re-validation (via validateMultiAzConversionTarget) happens in the Update
		// pre-step once the target network_id is resolved. Only the structural,
		// network-independent rule can be enforced now.
		if coordinatorNodeCount < 3 {
			return errors.New("multi-AZ conversion requires at least 3 coordinators; scale coordinator_node_count to 3 first")
		}
	}

	oldDwRaw, _ := d.GetChange("default_warehouse")
	oldDwList := oldDwRaw.([]interface{})
	var oldDefaultMap map[string]interface{}
	if len(oldDwList) > 0 {
		oldDefaultMap, _ = oldDwList[0].(map[string]interface{})
	}
	oldWhRaw, _ := d.GetChange("warehouse")
	oldWhByName := make(map[string]map[string]interface{})
	for _, ow := range oldWhRaw.([]interface{}) {
		owMap := ow.(map[string]interface{})
		oldWhByName[owMap["name"].(string)] = owMap
	}

	rawConfig := d.GetRawConfig()
	for i, v := range warehouses {
		vMap := v.(map[string]interface{})
		deploymentMode := usesDeploymentMode(vMap)
		cnc := vMap["compute_node_count"].(int)
		rawWh := rawConfig.GetAttr("default_warehouse").Index(cty.NumberIntVal(0))
		if i > 0 {
			rawWh = rawConfig.GetAttr("warehouse").Index(cty.NumberIntVal(int64(i - 1)))
		}
		userSetComputeNodeCount := !rawWh.GetAttr("compute_node_count").IsNull()

		var oldWhMap map[string]interface{}
		whLabel := "default_warehouse"
		if i == 0 {
			if !isNewResource {
				oldWhMap = oldDefaultMap
			}
		} else {
			whName := vMap["name"].(string)
			whLabel = fmt.Sprintf("warehouse %q", whName)
			oldWhMap = oldWhByName[whName]
		}
		if deploymentMode {
			// AZs that are only known at apply time cannot be checked yet.
			if !rawWh.GetAttr("specified_azs").IsWhollyKnown() {
				continue
			}
			if err := validateDeploymentMode(whLabel, vMap); err != nil {
				return err
			}
		}
		placement := placementOf(vMap)
		policy, azs := placement.policy, placement.specifiedAZs

		var oldPlacement warehousePlacement
		// oldCount is the live node count the backend's distribution math runs on;
		// oldDeclaredCount is what the user declared, which differs from it while
		// auto scaling or scheduled scaling has moved the warehouse.
		var oldCount, oldDeclaredCount, oldCngroupCount, oldCngroupSize int
		if oldWhMap != nil {
			oldPlacement = placementOf(oldWhMap)
			oldCount = liveNodeCount(oldWhMap)
			oldDeclaredCount, _ = oldWhMap["compute_node_count"].(int)
			oldCngroupCount, _ = oldWhMap["cngroup_count"].(int)
			oldCngroupSize, _ = oldWhMap["cngroup_size"].(int)
		}
		oldPolicy, oldSpecifiedAZs := oldPlacement.policy, oldPlacement.specifiedAZs
		// Errors use the words of the form the block is written in.
		condition := "distribution_policy is \"multi_az\""
		if deploymentMode {
			condition = "deployment_mode is \"Group\" with 2 or 3 AZs"
		}
		from, to := oldPlacement.describe(deploymentMode), placement.describe(deploymentMode)

		if policy == MULTI_AZ {
			if len(placement.specifyAZ) > 0 {
				return errors.New("specify_az must be empty when distribution_policy is \"multi_az\"")
			}
			if len(azs) < 2 || len(azs) > 3 {
				return errors.New("in multi_az distribution policy, specified_azs must contain 2 or 3 AZs")
			}
			if !userSetComputeNodeCount {
				return fmt.Errorf("compute_node_count is required when %s", condition)
			}
			if cnc <= 0 || cnc%len(azs) != 0 {
				return fmt.Errorf("compute_node_count (%d) must be a positive multiple of len(specified_azs) (%d) when %s", cnc, len(azs), condition)
			}
			// Preserves source group-scaling partitions on the target per-AZ layout.
			if oldPolicy == SPECIFY_AZ && oldCount > 0 {
				expected := oldCount * len(azs)
				if cnc != expected {
					return fmt.Errorf("switching %s from %s to %s requires compute_node_count to be %d (current %d multiplied by %d AZs)", whLabel, from, to, expected, oldCount, len(azs))
				}
			}
			// multi_az AZ-count change (2↔3): backend keeps per-AZ count fixed
			// and recomputes total as perAZ × len(newAZs); the caller's
			// compute_node_count must match or backend math diverges from state.
			if oldPolicy == MULTI_AZ && len(oldSpecifiedAZs) > 0 && len(azs) != len(oldSpecifiedAZs) {
				if oldCount%len(oldSpecifiedAZs) != 0 {
					return fmt.Errorf("%s current compute_node_count %d is not divisible by current specified_azs count %d; cannot derive target per-AZ count", whLabel, oldCount, len(oldSpecifiedAZs))
				}
				expected := oldCount / len(oldSpecifiedAZs) * len(azs)
				if cnc != expected {
					return fmt.Errorf("changing %s specified_azs from %d to %d AZs requires compute_node_count to be %d (current %d × %d / %d)", whLabel, len(oldSpecifiedAZs), len(azs), expected, oldCount, len(azs), len(oldSpecifiedAZs))
				}
			}
		} else if !deploymentMode {
			if policy != SPECIFY_AZ && len(placement.specifyAZ) > 0 {
				return errors.New("specify_az parameter only takes effect when the distribution_policy value is \"specify_az\"")
			}
			if len(azs) > 0 {
				return errors.New("specified_azs parameter only takes effect when the distribution_policy value is \"multi_az\"")
			}
		}

		// Same-policy scaling keeps cngroup partitions evenly sized — but
		// multi_az AZ-count changes (2↔3) add or drop cngroups entirely, so
		// the source cngroup_count is no longer the relevant divisor for
		// those transitions.
		azCountChanged := oldPolicy == MULTI_AZ && policy == MULTI_AZ && len(oldSpecifiedAZs) > 0 && len(oldSpecifiedAZs) != len(azs)
		// Skipped while auto scaling owns the count: the change is recorded, not applied.
		if oldCngroupCount > 0 && oldPolicy == policy && !azCountChanged && cnc != oldDeclaredCount && cnc%oldCngroupCount != 0 &&
			!autoScalingOwnsNodeCount(oldWhMap, vMap) {
			return fmt.Errorf("%s compute_node_count %d must be a multiple of current cngroup_count %d", whLabel, cnc, oldCngroupCount)
		}

		// multi_az → specify_az: backend chunks new VMs with the source
		// cngroup_size, so compute_node_count must divide cleanly.
		if oldPolicy == MULTI_AZ && policy == SPECIFY_AZ && oldCngroupSize > 0 && cnc%oldCngroupSize != 0 {
			return fmt.Errorf("%s switching from %s to %s requires compute_node_count %d to be a multiple of current cngroup_size %d", whLabel, from, to, cnc, oldCngroupSize)
		}
	}

	feArch := newCoordinatorVmInfoResp.VmInfo.Arch

	if d.HasChange("coordinator_node_size") && !isNewResource {
		o, _ := d.GetChange("coordinator_node_size")
		oldVmInfoResp, err := clusterAPI.GetVmInfo(ctx, &cluster.GetVmInfoReq{
			Csp:         csp,
			Region:      region,
			ProcessType: string(cluster.ClusterModuleTypeFE),
			VmCate:      o.(string),
		})
		if err != nil {
			log.Printf("[ERROR] query vm info failed, csp:%s region:%s vmCate:%s err:%+v", csp, region, o.(string), err)
			return fmt.Errorf("query vm info failed, csp:%s region:%s vmCate:%s errMsg:%s", csp, region, o.(string), err.Error())
		}
		if oldVmInfoResp.VmInfo == nil {
			return fmt.Errorf("vm info not exists, csp:%s region:%s vmCate:%s", csp, region, o.(string))
		}
		if feArch != oldVmInfoResp.VmInfo.Arch {
			return fmt.Errorf("the vm instance architecture can not be changed, csp:%s region:%s oldVmCate:%s  newVmCate:%s", csp, region, o.(string), n.(string))
		}
	}

	if d.HasChange("coordinator_node_volume_config") && !isNewResource {
		o, n := d.GetChange("coordinator_node_volume_config")

		oldVolumeConfig := cluster.DefaultFeVolumeMap()
		newVolumeConfig := cluster.DefaultFeVolumeMap()

		if len(o.([]interface{})) > 0 {
			oldVolumeConfig = o.([]interface{})[0].(map[string]interface{})
		}
		if len(n.([]interface{})) > 0 {
			newVolumeConfig = n.([]interface{})[0].(map[string]interface{})
		}

		oldVolumeSize, newVolumeSize := oldVolumeConfig["vol_size"].(int), newVolumeConfig["vol_size"].(int)

		if newVolumeSize < oldVolumeSize {
			return fmt.Errorf("the coordinator node `vol_size` does not support decrease")
		}
	}

	if !newCoordinatorVmInfoResp.VmInfo.IsInstanceStore {
		if v, ok := d.GetOk("coordinator_node_volume_config"); ok {
			nodeType := "Coordinator node"
			volumeCate := newCoordinatorVmInfoResp.VmInfo.VmVolumeInfos[0].VolumeCate
			volumeConfig := v.([]interface{})[0].(map[string]interface{})
			err = VolumeParamVerify(ctx, &VolumeParamVerifyReq{
				ClusterAPI:   clusterAPI,
				VolumeCate:   volumeCate,
				VolumeConfig: volumeConfig,
			})
			if err != nil {
				log.Printf("[ERROR] verify %s volume params failed, volumeCate:%s volumeConfig:%+v err:%+v", nodeType, volumeCate, volumeConfig, err)
				return fmt.Errorf("verify %s volume params failed, volumeCate:%s volumeConfig:%+v err:%+v", nodeType, volumeCate, volumeConfig, err)
			}
		}
	}

	if d.HasChange("default_warehouse") {
		_, n := d.GetChange("default_warehouse")

		// Check vm arch
		whVmInfoMap := make(map[string]*cluster.VMInfo)
		for _, item := range n.([]interface{}) {
			m := item.(map[string]interface{})
			whName := strings.TrimSpace(m["name"].(string))
			vmCateName := m["compute_node_size"].(string)
			vmCateInfoResp, err := clusterAPI.GetVmInfo(ctx, &cluster.GetVmInfoReq{
				Csp:         csp,
				Region:      region,
				ProcessType: string(cluster.ClusterModuleTypeBE),
				VmCate:      vmCateName,
			})
			if err != nil {
				log.Printf("[ERROR] query vm info failed, csp:%s region:%s vmCate:%s err:%+v", csp, region, vmCateName, err)
				return fmt.Errorf("query vm info failed, csp:%s region:%s vmCate:%s errMsg:%s", csp, region, vmCateName, err.Error())
			}
			if vmCateInfoResp.VmInfo == nil {
				return fmt.Errorf("vm info not exists, csp:%s region:%s vmCate:%s", csp, region, vmCateName)
			}
			if vmCateInfoResp.VmInfo.Arch != feArch {
				return fmt.Errorf("the vm instance`s architecture of the warehouse[%s] must be the same as the coordinator node, expect:%s but found:%s", whName, feArch, vmCateInfoResp.VmInfo.Arch)
			}

			if vmCateInfoResp.VmInfo.IsInstanceStore {
				attrs := make([]string, 0)
				if v, ok := m["compute_node_volume_config"]; ok && len(v.([]interface{})) > 0 {
					attrs = append(attrs, "compute_node_volume_config")
				}
				if len(attrs) > 0 {
					return fmt.Errorf("the vm instance type[%s] of the warehouse[%s] does not support specifying the volume config of disks, field: %+v is not supported", vmCateName, whName, strings.Join(attrs, ","))
				}
			} else {
				if v, ok := m["compute_node_volume_config"]; ok && len(v.([]interface{})) > 0 {
					nodeType := "Compute node"
					volumeCate := vmCateInfoResp.VmInfo.VmVolumeInfos[0].VolumeCate
					volumeConfig := v.([]interface{})[0].(map[string]interface{})
					err = VolumeParamVerify(ctx, &VolumeParamVerifyReq{
						ClusterAPI:   clusterAPI,
						VolumeCate:   volumeCate,
						VolumeConfig: volumeConfig,
					})
					if err != nil {
						log.Printf("[ERROR] verify %s volume params failed, volumeCate:%s volumeConfig:%+v err:%+v", nodeType, volumeCate, volumeConfig, err)
						return fmt.Errorf("verify %s volume params failed, volumeCate:%s volumeConfig:%+v err:%+v", nodeType, volumeCate, volumeConfig, err)
					}
				}
			}
			whVmInfoMap[whName] = vmCateInfoResp.VmInfo
		}
	}

	if d.HasChange("warehouse") {

		_, n := d.GetChange("warehouse")
		// 1. pre check, warehosue name must be unique
		countMap := make(map[string]int, 0)
		for _, item := range n.([]interface{}) {
			m := item.(map[string]interface{})
			whName := strings.TrimSpace(m["name"].(string))
			if v, ok := countMap[whName]; ok {
				v++
				countMap[whName] = v
			} else {
				countMap[whName] = 1
			}
		}

		for k, v := range countMap {
			if v > 1 {
				return fmt.Errorf("only one warehouse with name '%s' is allowed", k)
			}
		}

		// 2. check vm arch
		whVmInfoMap := make(map[string]*cluster.VMInfo)
		for _, item := range n.([]interface{}) {
			m := item.(map[string]interface{})
			whName := strings.TrimSpace(m["name"].(string))
			vmCateName := m["compute_node_size"].(string)
			vmCateInfoResp, err := clusterAPI.GetVmInfo(ctx, &cluster.GetVmInfoReq{
				Csp:         csp,
				Region:      region,
				ProcessType: string(cluster.ClusterModuleTypeBE),
				VmCate:      vmCateName,
			})
			if err != nil {
				log.Printf("[ERROR] query vm info failed, csp:%s region:%s vmCate:%s err:%+v", csp, region, vmCateName, err)
				return fmt.Errorf("query vm info failed, csp:%s region:%s vmCate:%s errMsg:%s", csp, region, vmCateName, err.Error())
			}
			if vmCateInfoResp.VmInfo == nil {
				return fmt.Errorf("vm info not exists, csp:%s region:%s vmCate:%s", csp, region, vmCateName)
			}
			if vmCateInfoResp.VmInfo.Arch != feArch {
				return fmt.Errorf("the vm instance`s architecture of the warehouse[%s] must be the same as the coordinator node, expect:%s but found:%s", whName, feArch, vmCateInfoResp.VmInfo.Arch)
			}

			if vmCateInfoResp.VmInfo.IsInstanceStore {
				attrs := make([]string, 0)
				if v, ok := m["compute_node_volume_config"]; ok && len(v.([]interface{})) > 0 {
					attrs = append(attrs, "compute_node_volume_config")
				}
				if len(attrs) > 0 {
					return fmt.Errorf("the vm instance type[%s] of the warehouse[%s] does not support specifying the volume config of disks, field: %+v is not supported", vmCateName, whName, strings.Join(attrs, ","))
				}
			} else {
				if v, ok := m["compute_node_volume_config"]; ok && len(v.([]interface{})) > 0 {
					nodeType := "Compute node"
					volumeCate := vmCateInfoResp.VmInfo.VmVolumeInfos[0].VolumeCate
					volumeConfig := v.([]interface{})[0].(map[string]interface{})
					err = VolumeParamVerify(ctx, &VolumeParamVerifyReq{
						ClusterAPI:   clusterAPI,
						VolumeCate:   volumeCate,
						VolumeConfig: volumeConfig,
					})
					if err != nil {
						log.Printf("[ERROR] verify %s volume params failed, volumeCate:%s volumeConfig:%+v err:%+v", nodeType, volumeCate, volumeConfig, err)
						return fmt.Errorf("verify %s volume params failed, volumeCate:%s volumeConfig:%+v err:%+v", nodeType, volumeCate, volumeConfig, err)
					}
				}
			}

			whVmInfoMap[whName] = vmCateInfoResp.VmInfo
		}
	}

	if d.HasChange("global_session_variables") && d.Get("expected_cluster_state") != string(cluster.ClusterStateRunning) {
		o, n := d.GetChange("global_session_variables")
		return fmt.Errorf("when modify `global_session_variables` [from %s to %s], field `expected_cluster_state` should change to:%s", o, n, cluster.ClusterStateRunning)
	}

	if v, ok := d.GetOk("resource_tags"); ok {
		for k := range v.(map[string]interface{}) {
			if IsInternalTagKeys(csp, k) {
				return fmt.Errorf("cluster tag key %s is reserved for internal use and cannot be set", k)
			}
		}
	}

	if v, ok := d.GetOk("default_warehouse"); ok {
		defArr := v.([]interface{})
		if len(defArr) > 0 {
			defWh := defArr[0].(map[string]interface{})
			if rt, ok := defWh["resource_tags"]; ok && rt != nil {
				for k := range rt.(map[string]interface{}) {
					if IsInternalTagKeys(csp, k) {
						return fmt.Errorf("default warehouse tag key %s is reserved for internal use and cannot be set", k)
					}
				}
			}
		}
	}

	if v, ok := d.GetOk("warehouse"); ok {
		for _, item := range v.([]interface{}) {
			wh := item.(map[string]interface{})
			whName := strings.TrimSpace(wh["name"].(string))
			if rt, ok := wh["resource_tags"]; ok && rt != nil {
				for k := range rt.(map[string]interface{}) {
					if IsInternalTagKeys(csp, k) {
						return fmt.Errorf("warehouse:%s tag key %s is reserved for internal use and cannot be set", whName, k)
					}
				}
			}
		}
	}

	err = MarkScriptReRun(d)
	if err != nil {
		return err
	}

	// Mark cngroup_count/cngroup_size Unknown when their inputs change so
	// plan does not lock the old values; Update's final Read fills the new
	// truth from backend post-apply.
	markWarehouseCngroupUnknown(d)

	if err := SchedulingPolicyParamCheck(d); err != nil {
		return err
	}

	return WarehouseScheduledScalingPolicyParamCheck(d)
}

func markWarehouseCngroupUnknown(d *schema.ResourceDiff) {
	if d.HasChange("default_warehouse") {
		o, n := d.GetChange("default_warehouse")
		markWarehouseNodeFieldsUnknown(d, "default_warehouse.0", firstBlock(o), firstBlock(n))
	}

	if d.HasChange("warehouse") {
		o, n := d.GetChange("warehouse")
		oldWhs, _ := o.([]interface{})
		newWhs, _ := n.([]interface{})
		for i, item := range newWhs {
			newWh, ok := item.(map[string]interface{})
			if !ok {
				continue
			}
			oldWh := findWarehouseByName(oldWhs, newWh["name"].(string))
			markWarehouseNodeFieldsUnknown(d, fmt.Sprintf("warehouse.%d", i), oldWh, newWh)
		}
	}
}

// markWarehouseNodeFieldsUnknown marks the backend-derived node fields of the
// warehouse at prefix Unknown when the apply will move its nodes.
func markWarehouseNodeFieldsUnknown(d *schema.ResourceDiff, prefix string, oldWh, newWh map[string]interface{}) {
	triggers := []string{"deployment_mode", "distribution_policy", "specified_azs"}
	// A count change left to the autoscaler resizes nothing.
	if !autoScalingOwnsNodeCount(oldWh, newWh) {
		triggers = append(triggers, "compute_node_count")
	}

	nodesMove := false
	for _, f := range triggers {
		if d.HasChange(prefix + "." + f) {
			nodesMove = true
			break
		}
	}
	if nodesMove {
		_ = d.SetNewComputed(prefix + ".cngroup_count")
		_ = d.SetNewComputed(prefix + ".cngroup_size")
	}
	// Disabling auto scaling converges the live count to the declared one.
	if nodesMove || d.HasChange(prefix+".auto_scaling_policy") {
		_ = d.SetNewComputed(prefix + ".effective_compute_node_count")
	}
}

func resourceElasticClusterV2Create(ctx context.Context, d *schema.ResourceData, m interface{}) (diags diag.Diagnostics) {
	c := m.(*client.CelerdataClient)

	clusterAPI := cluster.NewClustersAPI(c)
	networkAPI := network.NewNetworkAPI(c)
	clusterName := d.Get("cluster_name").(string)
	clusterConf := &cluster.ClusterConf{
		ClusterName:                  clusterName,
		Csp:                          d.Get("csp").(string),
		Region:                       d.Get("region").(string),
		ClusterType:                  cluster.ClusterTypeElasic,
		Password:                     d.Get("default_admin_password").(string),
		SslConnEnable:                true,
		NetIfaceId:                   d.Get("network_id").(string),
		DeployCredlId:                d.Get("deployment_credential_id").(string),
		DataCredId:                   d.Get("data_credential_id").(string),
		RunScriptsParallel:           d.Get("run_scripts_parallel").(bool),
		QueryPort:                    int32(d.Get("query_port").(int)),
		RunScriptsTimeout:            int32(d.Get("run_scripts_timeout").(int)),
		EnabledTerminationProtection: d.Get("enabled_termination_protection").(bool),
		TableNameCaseInsensitive:     d.Get("table_name_case_insensitive").(bool),
		SkipInitScriptFailure:        expandSkipInitScriptFailure(d.GetRawConfig()),
		ReleaseVersion:               common.NormalizeReleaseVersion(d.Get("release_version").(string)),
		DisablePublicAccess:          d.Get("disable_public_access").(bool),
	}

	netResp, err := networkAPI.GetNetwork(ctx, d.Get("network_id").(string))
	if err != nil {
		return diag.FromErr(err)
	}

	coordinatorNodeCount := d.Get("coordinator_node_count").(int)
	if netResp.Network.MultiAz && coordinatorNodeCount < 3 {
		return diag.FromErr(errors.New("in multi-AZ deployment mode, the number of coordinator nodes should be greater than or equal to 3"))
	}

	if v, ok := d.GetOk("resource_tags"); ok {
		rTags := v.(map[string]interface{})
		tags := make([]*cluster.Kv, 0, len(rTags))
		for k, v := range rTags {
			tags = append(tags, &cluster.Kv{Key: k, Value: v.(string)})
		}
		clusterConf.Tags = tags
	}

	if v, ok := d.GetOk("init_scripts"); ok {
		vL := v.(*schema.Set).List()
		scripts := make([]*cluster.Script, 0, len(vL))
		for _, v := range vL {
			s := v.(map[string]interface{})
			scripts = append(scripts, &cluster.Script{
				ScriptPath: s["script_path"].(string),
				LogsDir:    s["logs_dir"].(string),
			})
		}

		clusterConf.Scripts = scripts
	}

	if _, ok := d.GetOk("custom_ami"); ok {
		customAmi := &cluster.CustomAmi{
			AmiID: d.Get("custom_ami.0.ami").(string),
			OS:    d.Get("custom_ami.0.os").(string),
		}

		clusterConf.CustomAmi = customAmi
	}

	coordinatorItem := &cluster.ClusterItem{
		Type:         cluster.ClusterModuleTypeFE,
		Name:         "FE",
		Num:          uint32(d.Get("coordinator_node_count").(int)),
		InstanceType: d.Get("coordinator_node_size").(string),
		DiskInfo: &cluster.DiskInfo{
			Number:  1,
			PerSize: 150,
		},
	}
	if v, ok := d.GetOk("coordinator_node_volume_config"); ok {
		volumeConfig := v.([]interface{})[0].(map[string]interface{})
		diskInfo := coordinatorItem.DiskInfo
		if v, ok := volumeConfig["vol_size"]; ok {
			diskInfo.PerSize = uint64(v.(int))
		}
		if v, ok := volumeConfig["iops"]; ok {
			diskInfo.Iops = uint64(v.(int))
		}
		if v, ok := volumeConfig["throughput"]; ok {
			diskInfo.Throughput = uint64(v.(int))
		}
	}

	clusterConf.ClusterItems = append(clusterConf.ClusterItems, coordinatorItem)

	defaultWhMap := d.Get("default_warehouse").([]interface{})[0].(map[string]interface{})
	defaultWhMap["name"] = DEFAULT_WAREHOUSE_NAME

	normalWhMaps := make([]map[string]interface{}, 0)
	for _, wh := range d.Get("warehouse").([]interface{}) {
		whMap := wh.(map[string]interface{})
		whMap["name"] = strings.TrimSpace(whMap["name"].(string))
		normalWhMaps = append(normalWhMaps, whMap)
	}

	var defaultWHTags []*cluster.Kv
	if v, ok := defaultWhMap["resource_tags"]; ok {
		rTags := v.(map[string]interface{})
		tags := make([]*cluster.Kv, 0, len(rTags))
		for k, v := range rTags {
			tags = append(tags, &cluster.Kv{Key: k, Value: v.(string)})
		}
		defaultWHTags = tags
	}

	defaultPlacement := placementOf(defaultWhMap)
	defaultWarehouseItem := &cluster.ClusterItem{
		Type:               cluster.ClusterModuleTypeWarehouse,
		Name:               defaultWhMap["name"].(string),
		Num:                uint32(defaultWhMap["compute_node_count"].(int)),
		InstanceType:       defaultWhMap["compute_node_size"].(string),
		DistributionPolicy: defaultPlacement.policy,
		SpecifyAZ:          defaultPlacement.specifyAZ,
		SpecifiedAZs:       defaultPlacement.specifiedAZs,
		Tags:               defaultWHTags,
		DiskInfo: &cluster.DiskInfo{
			Number:  2,
			PerSize: 100,
		},
	}

	if len(defaultWhMap["compute_node_volume_config"].([]interface{})) > 0 {
		diskInfo := defaultWarehouseItem.DiskInfo
		volumeConfig := defaultWhMap["compute_node_volume_config"].([]interface{})[0].(map[string]interface{})
		if v, ok := volumeConfig["vol_number"]; ok {
			diskInfo.Number = uint32(v.(int))
		}
		if v, ok := volumeConfig["vol_size"]; ok {
			diskInfo.PerSize = uint64(v.(int))
		}
		if v, ok := volumeConfig["iops"]; ok {
			diskInfo.Iops = uint64(v.(int))
		}
		if v, ok := volumeConfig["throughput"]; ok {
			diskInfo.Throughput = uint64(v.(int))
		}
	}

	clusterConf.ClusterItems = append(clusterConf.ClusterItems, defaultWarehouseItem)

	resp, err := clusterAPI.Deploy(ctx, &cluster.DeployReq{
		RequestId:   uuid.NewString(),
		ClusterConf: clusterConf,
	})
	if err != nil {
		return diag.FromErr(err)
	}
	log.Printf("[DEBUG] submit deploy succeeded, action id:%s cluster id:%s]", resp.ActionID, resp.ClusterID)

	clusterId := resp.ClusterID
	defaultWarehouseId := resp.DefaultWarehouseId
	d.SetId(clusterId)
	diags = append(diags, storageWarnings(clusterId, "coordinator nodes and default warehouse", resp.Warnings)...)
	stateResp, err := WaitClusterStateChangeComplete(ctx, &waitStateReq{
		clusterAPI: clusterAPI,
		clusterID:  resp.ClusterID,
		actionID:   resp.ActionID,
		timeout:    common.DeployOrScaleClusterTimeout,
		pendingStates: []string{
			string(cluster.ClusterStateDeploying),
			string(cluster.ClusterStateScaling),
			string(cluster.ClusterStateResuming),
			string(cluster.ClusterStateSuspending),
			string(cluster.ClusterStateReleasing),
			string(cluster.ClusterStateUpdating),
		},
		targetStates: []string{
			string(cluster.ClusterStateRunning),
			string(cluster.ClusterStateAbnormal),
		},
	})
	if err != nil {
		return diag.FromErr(fmt.Errorf("waiting for cluster (%s) change complete: %s", d.Id(), err))
	}

	if stateResp.ClusterState == string(cluster.ClusterStateAbnormal) {
		return diag.FromErr(abnormalErr(clusterId, "deploying the cluster", stateResp.AbnormalReason))
	}
	log.Printf("[DEBUG] deploy succeeded, action id:%s cluster id:%s]", resp.ActionID, resp.ClusterID)

	// The wait above is keyed by action id and reflects the deploy *order* state,
	// which reads Running as soon as the order is created. Follow-up operations
	// (e.g. CreateWarehouse) are validated by the backend against the cluster's
	// real state, which can still lag as Deploying/Abnormal for a short window.
	// Re-wait by cluster id so that state is Running before continuing.
	if _, err := waitClusterRunningByClusterID(ctx, clusterAPI, clusterId, common.DeployOrScaleClusterTimeout); err != nil {
		return diag.FromErr(err)
	}

	// SetVolumeAutoScalingConfig is rejected by the control plane on some clouds
	// (azure). Returning that error used to abort create here and skip every
	// step below (node configs, warehouses, RunScripts, ranger config, ...) on a
	// cluster that was already deployed, so on those clouds the call is skipped.
	csp := d.Get("csp").(string)
	if v, ok := d.GetOk("coordinator_node_volume_autoscaling"); ok {
		yamlConfig := v.([]interface{})[0].(map[string]interface{})
		autoscalingConfig, err := getVolumeAutoscalingFromYaml(yamlConfig)
		if err != nil {
			return diag.FromErr(fmt.Errorf("[DEBUG] failed to parse coordinator node volume autoscaling config, err:%w", err))
		}
		if !volumeAutoscalingSupported(csp) {
			// enable = false already matches the cluster; only a requested
			// enable is being dropped, so only that is worth telling the user.
			if autoscalingConfig.Enable {
				diags = append(diags, volumeAutoscalingUnsupportedWarning(csp))
			}
		} else {
			autoscalingConfig.ModuleType = cluster.ModuleTypeNumber_MODULE_TYPE_FE
			err = clusterAPI.SetVolumeAutoScalingConfig(ctx, &cluster.SetVolumeAutoScalingConfigsReq{
				ClusterId:                clusterId,
				VolumeAutoscalingConfigs: []*cluster.VolumeAutoScalingConfig{autoscalingConfig},
			})
			if err != nil {
				return diag.FromErr(fmt.Errorf("cluster (%s) failed to update coordinator node volume autoscaling config: %w", d.Id(), err))
			}
		}
	} else if volumeAutoscalingSupported(csp) {
		// If the user does not configure volume autoscaling, it will be enabled by default.
		autoscalingConfig := &cluster.VolumeAutoScalingConfig{
			Enable:                     true,
			TriggerExpansionPercentage: 85,
			ExpansionStepPerNode:       50,
			MaxSizePerNode:             500,
			ModuleType:                 cluster.ModuleTypeNumber_MODULE_TYPE_FE,
		}
		err = clusterAPI.SetVolumeAutoScalingConfig(ctx, &cluster.SetVolumeAutoScalingConfigsReq{
			ClusterId:                clusterId,
			VolumeAutoscalingConfigs: []*cluster.VolumeAutoScalingConfig{autoscalingConfig},
		})
		if err != nil {
			return diag.FromErr(fmt.Errorf("cluster (%s) failed to auto-enable coordinator node volume autoscaling: %w", d.Id(), err))
		}
	}

	if v, ok := d.GetOk("coordinator_node_configs"); ok && len(d.Get("coordinator_node_configs").(map[string]interface{})) > 0 {
		configMap := v.(map[string]interface{})
		configs := make(map[string]string, 0)
		for k, v := range configMap {
			configs[k] = v.(string)
		}
		warnDiag := UpsertClusterConfig(ctx, clusterAPI, &cluster.UpsertClusterConfigReq{
			ClusterID:  resp.ClusterID,
			ConfigType: cluster.CustomConfigTypeFE,
			Configs:    configs,
		})
		if warnDiag != nil {
			return warnDiag
		}
	}

	if v, ok := defaultWhMap["compute_node_configs"]; ok && len(defaultWhMap["compute_node_configs"].(map[string]interface{})) > 0 {
		configMap := v.(map[string]interface{})
		configs := make(map[string]string, 0)
		for k, v := range configMap {
			configs[k] = v.(string)
		}
		warnDiag := UpsertClusterConfig(ctx, clusterAPI, &cluster.UpsertClusterConfigReq{
			ClusterID:   resp.ClusterID,
			ConfigType:  cluster.CustomConfigTypeBE,
			WarehouseID: defaultWarehouseId,
			Configs:     configs,
		})
		if warnDiag != nil {
			return warnDiag
		}
	}

	enabled := d.Get("enabled_arrow_flight").(bool)
	if enabled {
		diagnostics := configArrowFlight(ctx, clusterAPI, &cluster.SetClusterArrowFlightReq{
			ClusterId: clusterId,
			Enabled:   enabled,
		})
		if diagnostics != nil {
			return diagnostics
		}
	}

	if v, ok := d.GetOk("global_session_variables"); ok && len(d.Get("global_session_variables").(map[string]interface{})) > 0 {
		diagnostics := SetGlobalSqlSessionVariables(ctx, v, clusterAPI, clusterId)
		if diagnostics != nil {
			return diagnostics
		}
	}

	if v, ok := d.GetOk("ldap_ssl_certs"); ok {

		arr := v.(*schema.Set).List()
		sslCerts := make([]string, 0)
		for _, v := range arr {
			value := v.(string)
			sslCerts = append(sslCerts, value)
		}

		if len(sslCerts) > 0 {
			warningDiag := UpsertClusterLdapSslCert(ctx, clusterAPI, d.Id(), sslCerts, false)
			if warningDiag != nil {
				return warningDiag
			}
		}
	}

	if v, ok := d.GetOk("ranger_certs_dir"); ok {
		rangerCertsDirPath := v.(string)
		warningDiag := UpsertClusterRangerCert(ctx, clusterAPI, d.Id(), rangerCertsDirPath, false)
		if warningDiag != nil {
			return warningDiag
		}
	}

	if d.Get("idle_suspend_interval").(int) > 0 {
		enable := true
		clusterId := resp.ClusterID
		intervalTimeMills := uint64(d.Get("idle_suspend_interval").(int) * 60 * 1000)
		warningDiag := UpdateClusterIdleConfig(ctx, clusterAPI, clusterId, intervalTimeMills, enable)
		if warningDiag != nil {
			return warningDiag
		}
	}

	if v, ok := d.GetOk("scheduling_policy"); ok {
		policies := v.([]interface{})
		for _, item := range policies {
			m := item.(map[string]interface{})
			err := SaveClusterSchedulingPolicy(ctx, clusterAPI, clusterId, m)
			if err != nil {
				return diag.Diagnostics{
					diag.Diagnostic{
						Severity: diag.Error,
						Summary:  fmt.Sprintf("Failed to save scheduling policy[%s], please retry again!", m["policy_name"].(string)),
						Detail:   err.Error(),
					},
				}
			}
		}
	}

	policyJson := defaultWhMap["auto_scaling_policy"].(string)
	if len(policyJson) > 0 {
		err := setWarehouseAutoScalingPolicy(ctx, clusterAPI, clusterId, defaultWarehouseId, policyJson)
		if err != nil {
			msg := fmt.Sprintf("Add warehouse auto-scaling configuration failed, errMsg:%s", err.Error())
			log.Printf("[ERROR] %s", msg)
			return diag.Diagnostics{
				diag.Diagnostic{
					Severity: diag.Error,
					Summary:  fmt.Sprintf("Config warehouse[%s] auto-scaling configuration failed", DEFAULT_WAREHOUSE_NAME),
					Detail:   msg,
				},
			}
		}
	}

	if errDiag := SaveWarehouseScheduledScalingPolicies(ctx, clusterAPI, clusterId, defaultWarehouseId,
		DEFAULT_WAREHOUSE_NAME, defaultWhMap["scheduled_scaling_policy"]); errDiag != nil {
		return errDiag
	}

	// create normal warehouses
	whDiags := createWarehouses(ctx, clusterAPI, clusterId, normalWhMaps)
	if whDiags.HasError() {
		return whDiags
	}
	diags = append(diags, whDiags...)

	RunScripts(ctx, RunScriptsReq{
		ResourceData:       d,
		ClusterAPI:         clusterAPI,
		ClusterID:          clusterId,
		RunScriptsParallel: d.Get("run_scripts_parallel").(bool),
		IsCreate:           true,
	})

	if v, ok := d.GetOk("ranger_config_id"); ok {
		rangerConfigID := v.(string)
		warningDiag := ApplyRangerV2(ctx, clusterAPI, clusterId, rangerConfigID)
		if warningDiag != nil {
			return warningDiag
		}
	}

	// Reconcile audit loader plugin state (post-install operation)
	desiredEnabled := d.Get("audit_loader_plugin_enabled").(bool)
	if _, err := reconcileAuditLoaderPlugin(ctx, clusterAPI, clusterId, desiredEnabled, string(cluster.ClusterStateRunning)); err != nil {
		return diag.FromErr(fmt.Errorf("cluster (%s) %s", clusterId, err.Error()))
	}

	if d.Get("expected_cluster_state").(string) == string(cluster.ClusterStateSuspended) {
		warningDiag := UpdateClusterState(ctx, clusterAPI, d.Get("id").(string), string(cluster.ClusterStateRunning), string(cluster.ClusterStateSuspended))
		if warningDiag != nil {
			return append(diags, warningDiag...)
		}
	}
	return append(diags, resourceElasticClusterV2Read(ctx, d, m)...)
}

func resourceElasticClusterV2Read(ctx context.Context, d *schema.ResourceData, m interface{}) diag.Diagnostics {
	c := m.(*client.CelerdataClient)

	clusterId := d.Id()
	clusterAPI := cluster.NewClustersAPI(c)
	networkAPI := network.NewNetworkAPI(c)
	log.Printf("[DEBUG] resourceElasticClusterV2Read cluster id:%s", clusterId)
	var diags diag.Diagnostics
	// Refresh blocks here while the cluster is in a transitional state (e.g. Scaling),
	// so log it to make a long wait distinguishable from a hang.
	waitTimeout := 30 * time.Minute
	log.Printf("[INFO] waiting for cluster[%s] to reach a stable state before reading (timeout: %s)", clusterId, waitTimeout)
	stateResp, err := WaitClusterStateChangeComplete(ctx, &waitStateReq{
		clusterAPI: clusterAPI,
		clusterID:  clusterId,
		timeout:    waitTimeout,
		pendingStates: []string{
			string(cluster.ClusterStateDeploying),
			string(cluster.ClusterStateScaling),
			string(cluster.ClusterStateResuming),
			string(cluster.ClusterStateSuspending),
			string(cluster.ClusterStateReleasing),
			string(cluster.ClusterStateUpdating),
		},
		targetStates: []string{
			string(cluster.ClusterStateRunning),
			string(cluster.ClusterStateSuspended),
			string(cluster.ClusterStateAbnormal),
			string(cluster.ClusterStateReleased),
		},
	})
	if err != nil {
		return diag.FromErr(fmt.Errorf("waiting for cluster (%s) change complete: %s", d.Id(), err))
	}
	log.Printf("[INFO] cluster[%s] reached stable state: %s", clusterId, stateResp.ClusterState)

	if stateResp.ClusterState == string(cluster.ClusterStateReleased) {
		log.Printf("[WARN] Cluster (%s) not found, removing from state", d.Id())
		d.SetId("")
		return diags
	}

	log.Printf("[DEBUG] get cluster, cluster[%s]", clusterId)
	resp, err := clusterAPI.Get(ctx, &cluster.GetReq{ClusterID: clusterId})
	if err != nil {
		if !d.IsNewResource() && status.Code(err) == codes.NotFound {
			log.Printf("[WARN] Cluster (%s) not found, removing from state", d.Id())
			d.SetId("")
			return diags
		}
		return diag.FromErr(err)
	}

	netResp, err := networkAPI.GetNetwork(ctx, resp.Cluster.NetIfaceID)
	if err != nil {
		return diag.FromErr(fmt.Errorf("get network (%s): %s", resp.Cluster.NetIfaceID, err.Error()))
	}

	jsonBytes, err := json.Marshal(resp.Cluster)
	if err != nil {
		log.Printf("[Error] marshaling to JSON:%s [DEBUG] get cluster, resp:%+v", err.Error(), resp.Cluster)
	} else {
		log.Printf("[DEBUG] get cluster, resp:%s", string(jsonBytes))
	}

	coordinatorNodeConfigsResp, err := clusterAPI.GetCustomConfig(ctx, &cluster.ListCustomConfigReq{
		ClusterID:  clusterId,
		ConfigType: cluster.CustomConfigTypeFE,
	})
	if err != nil {
		log.Printf("[ERROR] query cluster custom config failed, err:%+v", err)
		return diag.FromErr(err)
	}

	globalSessionVariables := make(map[string]string)
	if v, ok := d.GetOk("global_session_variables"); ok && len(v.(map[string]interface{})) > 0 {
		for k, v := range v.(map[string]interface{}) {
			globalSessionVariables[k] = v.(string)
		}
		if stateResp.ClusterState == string(cluster.ClusterStateRunning) {
			sessionVariablesResp, diagnostics := GetGlobalSqlSessionVariables(ctx, clusterAPI, clusterId, v)
			if diagnostics != nil {
				return diagnostics
			}
			globalSessionVariables = sessionVariablesResp.Variables
		}
	}

	volumeAutoscalingConfigs, err := clusterAPI.GetVolumeAutoScalingConfigs(ctx, &cluster.GetVolumeAutoScalingConfigsReq{
		ClusterId: clusterId,
	})
	if err != nil {
		log.Printf("[ERROR] get cluster volume autoscaling config failed, clusterId:%s err:%+v", clusterId, err)
		return diag.FromErr(err)
	}

	volumeAutoscalingConfigsMap := make(map[cluster.ModuleTypeNumber]*cluster.VolumeAutoScalingConfig)
	for _, v := range volumeAutoscalingConfigs.VolumeAutoscalingConfigs {
		volumeAutoscalingConfigsMap[v.ModuleType] = v
	}

	policies, policyExtraInfo, err := ListClusterSchedulingPolicy(ctx, clusterAPI, clusterId)
	if err != nil {
		log.Printf("[ERROR] list cluster schedule policy failed,clusterId:%s err:%+v", clusterId, err)
		return diag.FromErr(err)
	}

	terminationProtection, err := clusterAPI.GetClusterTerminationProtection(ctx, &cluster.GetClusterTerminationProtectionReq{ClusterId: clusterId})
	if err != nil {
		log.Printf("[ERROR] get cluster termination protection failed, clusterId:%s err:%+v", clusterId, err)
		return diag.FromErr(err)
	}

	arrowFlight, err := clusterAPI.GetClusterArrowFlight(ctx, &cluster.GetClusterArrowFlightReq{ClusterId: clusterId})
	if err != nil {
		return diag.Errorf("Failed to get cluster arrow flight, errMsg:%s", err.Error())
	}

	rangerConfigResp, err := clusterAPI.GetCustomConfig(ctx, &cluster.ListCustomConfigReq{
		ClusterID:  clusterId,
		ConfigType: cluster.CustomConfigTypeRangerV2,
	})
	if err != nil {
		log.Printf("[ERROR] query cluster ranger config failed, err:%+v", err)
		return diag.FromErr(err)
	}

	tableNameCaseInsensitive, err := clusterAPI.GetClusterTableNameCaseInsensitive(ctx, &cluster.GetClusterTableNameCaseInsensitiveReq{ClusterId: clusterId})
	if err != nil {
		log.Printf("[ERROR] get cluster config[table_name_case_insensitive] failed, clusterId:%s err:%+v", clusterId, err)
		return diag.FromErr(err)
	}

	if diags := readSkipInitScriptFailure(ctx, clusterAPI, d, clusterId); diags != nil {
		return diags
	}

	disablePublicAccess := resp.Cluster.DisablePublicAccess

	d.Set("disable_public_access", disablePublicAccess)
	d.Set("cluster_state", string(resp.Cluster.ClusterState))
	d.Set("cluster_version", resp.Cluster.ClusterVersion)
	d.Set("expected_cluster_state", string(resp.Cluster.ClusterState))
	d.Set("cluster_name", resp.Cluster.ClusterName)
	d.Set("data_credential_id", resp.Cluster.DataCredID)
	d.Set("network_id", resp.Cluster.NetIfaceID)
	d.Set("deployment_credential_id", resp.Cluster.DeployCredID)
	d.Set("coordinator_node_size", resp.Cluster.FeModule.InstanceType)
	d.Set("coordinator_node_count", int(resp.Cluster.FeModule.Num))
	d.Set("free_tier", resp.Cluster.FreeTier)
	d.Set("query_port", resp.Cluster.QueryPort)
	d.Set("idle_suspend_interval", resp.Cluster.IdleSuspendInterval)
	if resp.Cluster.CustomAmi != nil {
		d.Set("custom_ami", []interface{}{
			map[string]interface{}{
				"ami": resp.Cluster.CustomAmi.AmiID,
				"os":  resp.Cluster.CustomAmi.OS,
			},
		})
	}

	d.Set("csp", resp.Cluster.Csp)
	d.Set("region", resp.Cluster.Region)

	csp := d.Get("csp").(string)
	tags := make(map[string]string)
	for k, v := range resp.Cluster.Tags {
		if !IsInternalTagKeys(csp, k) {
			tags[k] = v
		}
	}
	d.Set("resource_tags", tags)
	d.Set("ldap_ssl_certs", resp.Cluster.LdapSslCerts)
	d.Set("ranger_certs_dir", resp.Cluster.RangerCertsDirPath)

	default_warehouses := make([]map[string]interface{}, 0)
	normal_warehouses := make([]map[string]interface{}, 0)

	warehouseExternalInfo := make(map[string]interface{}, 0)

	configuredSchedulePolicyNames := ConfiguredWarehouseSchedulePolicyNames(d)

	for _, v := range resp.Cluster.Warehouses {
		if v.Deleted {
			continue
		}
		warehouseId := v.Id
		warehouseName := v.Name
		isDefaultWarehouse := v.IsDefaultWarehouse

		whTags := make(map[string]string)
		for k, v := range v.Tags {
			if !IsInternalTagKeys(csp, k) {
				whTags[k] = v
			}
		}
		whMap := make(map[string]interface{}, 0)
		whMap["name"] = warehouseName
		whMap["compute_node_size"] = v.Module.InstanceType
		liveCount := int(v.Module.Num)
		whMap["compute_node_count"] = liveCount
		whMap["effective_compute_node_count"] = liveCount
		// Backend reports cngroup_count but not cngroup_size; derive size locally
		// to keep the field truthful (size = total nodes / cngroup count).
		cngroupSize := 0
		if v.CngroupCount > 0 {
			cngroupSize = int(v.Module.Num) / int(v.CngroupCount)
		}
		whMap["cngroup_size"] = cngroupSize
		whMap["cngroup_count"] = int(v.CngroupCount)
		whMap["resource_tags"] = whTags
		var priorWh map[string]interface{}
		if !isDefaultWarehouse {
			priorWh = warehouseByName(d.Get("warehouse"), warehouseName)
		} else if prior := d.Get("default_warehouse").([]interface{}); len(prior) > 0 {
			priorWh, _ = prior[0].(map[string]interface{})
		}
		setPlacementAttrs(whMap, priorWh, v, netResp.Network.MultiAz)

		whModule := v.Module
		if !whModule.IsInstanceStore {
			computeNodeVolumeConfig := make(map[string]interface{}, 0)
			computeNodeVolumeConfig["vol_number"] = whModule.VmVolNum
			computeNodeVolumeConfig["vol_size"] = whModule.VmVolSizeGB
			computeNodeVolumeConfig["iops"] = whModule.Iops
			computeNodeVolumeConfig["throughput"] = whModule.Throughput
			whMap["compute_node_volume_config"] = []interface{}{computeNodeVolumeConfig}
		}

		autoScalingConfigResp, err := clusterAPI.GetWarehouseAutoScalingConfig(ctx, &cluster.GetWarehouseAutoScalingConfigReq{
			WarehouseId: warehouseId,
		})
		if err != nil {
			log.Printf("[ERROR] Query warehouse auto scaling config failed, warehouseId:%s", warehouseId)
			return diag.Diagnostics{
				diag.Diagnostic{
					Severity: diag.Error,
					Summary:  fmt.Sprintf("Failed to get warehouse auto scaling config, warehouseId:[%s] ", warehouseId),
					Detail:   err.Error(),
				},
			}
		}

		policy := autoScalingConfigResp.Policy
		if policy != nil && policy.State {
			bytes, _ := json.Marshal(policy)
			whMap["auto_scaling_policy"] = string(bytes)
		}

		schedulePolicies, schedulePolicyExtraInfo, err := ListWarehouseScheduledScalingPolicies(ctx, clusterAPI,
			warehouseId, configuredSchedulePolicyNames[warehouseName])
		if err != nil {
			log.Printf("[ERROR] Query warehouse scheduled scaling policy failed, warehouseId:%s", warehouseId)
			return diag.Diagnostics{
				diag.Diagnostic{
					Severity: diag.Error,
					Summary:  fmt.Sprintf("Failed to get warehouse scheduled scaling policy, warehouseId:[%s] ", warehouseId),
					Detail:   err.Error(),
				},
			}
		}
		whMap["scheduled_scaling_policy"] = schedulePolicies
		whMap["scheduled_scaling_policy_extra_info"] = schedulePolicyExtraInfo

		// While auto scaling or scheduled scaling resizes the warehouse, keep the
		// declared count so the backend's moves do not surface as a plan diff;
		// effective_compute_node_count still reports the live count.
		if (policy != nil && policy.State) || hasEnabledSchedulePolicy(schedulePolicies) {
			if declared, ok := priorDeclaredNodeCount(d, isDefaultWarehouse, warehouseName); ok {
				whMap["compute_node_count"] = declared
			}
		}

		computeNodeConfigsResp, err := clusterAPI.GetCustomConfig(ctx, &cluster.ListCustomConfigReq{
			ClusterID:   clusterId,
			ConfigType:  cluster.CustomConfigTypeBE,
			WarehouseID: warehouseId,
		})
		if err != nil {
			log.Printf("[ERROR] query cluster custom config failed, err:%+v", err)
			return diag.FromErr(err)
		}
		if len(computeNodeConfigsResp.Configs) > 0 {
			whMap["compute_node_configs"] = computeNodeConfigsResp.Configs
		}

		if !isDefaultWarehouse {
			whMap["expected_state"] = v.State
			idleConfigResp, err := clusterAPI.GetWarehouseIdleConfig(ctx, &cluster.GetWarehouseIdleConfigReq{
				WarehouseId: warehouseId,
			})
			if err != nil {
				log.Printf("[ERROR] Query warehouse idle suspend config failed, warehouseId:%s", warehouseId)
				return diag.Diagnostics{
					diag.Diagnostic{
						Severity: diag.Error,
						Summary:  fmt.Sprintf("Failed to get warehouse idle suspend config, warehouseId:[%s] ", warehouseId),
						Detail:   err.Error(),
					},
				}
			}
			idleConfig := idleConfigResp.Config
			if idleConfig != nil && idleConfig.State {
				whMap["idle_suspend_interval"] = idleConfig.IntervalMs / 1000 / 60
			} else {
				whMap["idle_suspend_interval"] = 0
			}
			normal_warehouses = append(normal_warehouses, whMap)
		} else {
			default_warehouses = append(default_warehouses, whMap)
		}

		whInfo := &cluster.WarehouseExternalInfo{
			Id:                 warehouseId,
			IsInstanceStore:    v.Module.IsInstanceStore,
			IsDefaultWarehouse: isDefaultWarehouse,
		}
		whInfoBytes, _ := json.Marshal(whInfo)
		warehouseExternalInfo[warehouseName] = string(whInfoBytes)
	}

	if v, ok := d.GetOk("default_warehouse"); ok {
		configuredWH := v.([]interface{})[0].(map[string]interface{})
		if rawVol, ok := configuredWH["compute_node_volume_config"]; !ok || len(rawVol.([]interface{})) == 0 {
			default_warehouses[0]["compute_node_volume_config"] = nil
		}
	}

	if len(normal_warehouses) > 0 {
		configuredWHs := d.Get("warehouse").([]interface{})
		configuredWHsMap := make(map[string]map[string]interface{}, 0)

		for _, c := range configuredWHs {
			cwh := c.(map[string]interface{})
			if len(cwh["compute_node_volume_config"].([]interface{})) > 0 {
				configuredWHsMap[cwh["name"].(string)] = cwh["compute_node_volume_config"].([]interface{})[0].(map[string]interface{})
			}
		}
		for _, wh := range normal_warehouses {
			whName := wh["name"].(string)
			if v, ok := configuredWHsMap[whName]; !ok || v == nil {
				wh["compute_node_volume_config"] = nil
			}
		}
	}

	d.Set("default_warehouse", default_warehouses)
	d.Set("warehouse", normal_warehouses)
	d.Set("warehouse_external_info", warehouseExternalInfo)

	d.Set("coordinator_node_configs", coordinatorNodeConfigsResp.Configs)

	feModule := resp.Cluster.FeModule
	if !feModule.IsInstanceStore {
		feVolumeConfig := make(map[string]interface{}, 0)
		feVolumeConfig["vol_size"] = feModule.VmVolSizeGB
		feVolumeConfig["iops"] = feModule.Iops
		feVolumeConfig["throughput"] = feModule.Throughput
		if v, ok := d.GetOk("coordinator_node_volume_config"); ok && v != nil {
			d.Set("coordinator_node_volume_config", []interface{}{feVolumeConfig})
		}
	}

	if v, ok := d.GetOk("coordinator_node_volume_autoscaling"); ok && v != nil {
		if cfg, ok := volumeAutoscalingConfigsMap[cluster.ModuleTypeNumber_MODULE_TYPE_FE]; ok {
			d.Set("coordinator_node_volume_autoscaling", []interface{}{
				map[string]interface{}{
					"enable":                        cfg.Enable,
					"trigger_expansion_percentage":  cfg.TriggerExpansionPercentage,
					"expansion_step_per_node":       cfg.ExpansionStepPerNode,
					"expansion_percentage_per_node": cfg.ExpansionPercentagePerNode,
					"max_size_per_node":             cfg.MaxSizePerNode,
				},
			})
		}
	}

	if len(globalSessionVariables) > 0 {
		d.Set("global_session_variables", globalSessionVariables)
	}

	log.Printf("[DEBUG] get cluster, warehouses:%+v", resp.Cluster.Warehouses)

	d.Set("scheduling_policy", policies)
	d.Set("scheduling_policy_extra_info", policyExtraInfo)

	d.Set("enabled_termination_protection", terminationProtection.Enabled)
	d.Set("enabled_arrow_flight", arrowFlight.Enabled)
	d.Set("table_name_case_insensitive", tableNameCaseInsensitive.Enabled)

	// Check actual audit loader plugin status (don't reconcile here, just report actual state)
	checkResp, err := clusterAPI.CheckAuditLoaderPlugin(ctx, &cluster.CheckAuditLoaderPluginReq{
		ClusterID: clusterId,
	})
	if err != nil {
		log.Printf("[WARN] Failed to check audit loader plugin status: %s", err.Error())
		// If we can't check, leave state unchanged
	} else {
		actualInstalled := checkResp.Installed
		log.Printf("[DEBUG] Audit loader plugin actual state for cluster %s: installed=%t", clusterId, actualInstalled)
		// Always set to actual state - this will trigger Update if config differs
		d.Set("audit_loader_plugin_enabled", actualInstalled)
	}

	if len(rangerConfigResp.Configs) > 0 {
		d.Set("ranger_config_id", rangerConfigResp.Configs["biz_id"])
	}

	return diags
}

func resourceElasticClusterV2Delete(ctx context.Context, d *schema.ResourceData, m interface{}) diag.Diagnostics {
	c := m.(*client.CelerdataClient)

	clusterId := d.Id()
	clusterAPI := cluster.NewClustersAPI(c)
	log.Printf("[DEBUG] resourceElasticClusterV2Delete cluster id:%s", clusterId)
	var diags diag.Diagnostics

	_, err := WaitClusterStateChangeComplete(ctx, &waitStateReq{
		clusterAPI: clusterAPI,
		clusterID:  clusterId,
		timeout:    30 * time.Minute,
		pendingStates: []string{
			string(cluster.ClusterStateDeploying),
			string(cluster.ClusterStateScaling),
			string(cluster.ClusterStateResuming),
			string(cluster.ClusterStateSuspending),
			string(cluster.ClusterStateReleasing),
			string(cluster.ClusterStateUpdating),
		},
		targetStates: []string{
			string(cluster.ClusterStateRunning),
			string(cluster.ClusterStateSuspended),
			string(cluster.ClusterStateAbnormal),
			string(cluster.ClusterStateReleased),
		},
	})
	if err != nil {
		return diag.FromErr(fmt.Errorf("waiting for Cluster (%s) delete: %s", d.Id(), err))
	}

	log.Printf("[DEBUG] release cluster, cluster id:%s", clusterId)
	resp, err := clusterAPI.Release(ctx, &cluster.ReleaseReq{ClusterID: clusterId})
	if err != nil {
		return diag.FromErr(err)
	}

	log.Printf("[DEBUG] wait release cluster, cluster id:%s action id:%s", clusterId, resp.ActionID)
	stateResp, err := WaitClusterStateChangeComplete(ctx, &waitStateReq{
		clusterAPI: clusterAPI,
		actionID:   resp.ActionID,
		clusterID:  clusterId,
		timeout:    30 * time.Minute,
		pendingStates: []string{
			string(cluster.ClusterStateReleasing),
			string(cluster.ClusterStateRunning),
			string(cluster.ClusterStateSuspended),
			string(cluster.ClusterStateAbnormal),
			string(cluster.ClusterStateUpdating),
		},
		targetStates: []string{string(cluster.ClusterStateReleased), string(cluster.ClusterStateAbnormal)},
	})
	if err != nil {
		return diag.FromErr(fmt.Errorf("waiting for Cluster (%s) delete: %s", d.Id(), err))
	}

	if stateResp.ClusterState == string(cluster.ClusterStateAbnormal) {
		d.SetId("")
		return diag.FromErr(fmt.Errorf("release cluster failed: %s, we have successfully released your cluster, but cloud resources may not be released. Please release cloud resources manually according to the email", stateResp.AbnormalReason))
	}

	// d.SetId("") is automatically called assuming delete returns no errors, but
	// it is added here for explicitness.
	d.SetId("")
	return diags
}

func elasticClusterV2NeedUnlock(d *schema.ResourceData) bool {
	result := !d.IsNewResource() && d.Get("free_tier").(bool) &&
		(d.HasChange("coordinator_node_size") || d.HasChange("coordinator_node_count"))

	if !result && (d.HasChange("warehouse") || d.HasChange("default_warehouse")) {
		result = true
	}

	return result
}

func resourceElasticClusterV2Update(ctx context.Context, d *schema.ResourceData, m interface{}) diag.Diagnostics {
	var immutableFields = []string{"csp", "region", "cluster_name", "data_credential_id", "deployment_credential_id", "query_port"}
	for _, f := range immutableFields {
		if d.HasChange(f) && !d.IsNewResource() {
			return diag.FromErr(fmt.Errorf("the `%s` field is not allowed to be modified", f))
		}
	}
	// network_id is no longer in immutableFields: it may change to convert a
	// single-AZ cluster to multi-AZ. The directed guard (single-AZ -> multi-AZ only;
	// every other direction stays a hard error) is enforced below, together with the
	// conversion itself, right before netResp is fetched for the warehouse handlers.

	c := m.(*client.CelerdataClient)

	// Warning or errors can be collected in a slice type
	clusterId := d.Id()
	clusterAPI := cluster.NewClustersAPI(c)
	networkAPI := network.NewNetworkAPI(c)
	log.Printf("[DEBUG] resourceElasticClusterV2Update cluster id:%s", clusterId)
	stateResp, err := WaitClusterStateChangeComplete(ctx, &waitStateReq{
		clusterAPI: clusterAPI,
		clusterID:  clusterId,
		timeout:    30 * time.Minute,
		pendingStates: []string{
			string(cluster.ClusterStateDeploying),
			string(cluster.ClusterStateScaling),
			string(cluster.ClusterStateResuming),
			string(cluster.ClusterStateSuspending),
			string(cluster.ClusterStateReleasing),
			string(cluster.ClusterStateUpdating),
		},
		targetStates: []string{
			string(cluster.ClusterStateRunning),
			string(cluster.ClusterStateSuspended),
			string(cluster.ClusterStateAbnormal),
			string(cluster.ClusterStateReleased),
		},
	})
	if err != nil {
		return diag.FromErr(fmt.Errorf("waiting for cluster (%s) change complete: %s", d.Id(), err))
	}

	if stateResp.ClusterState == string(cluster.ClusterStateReleased) {
		log.Printf("[WARN] cluster (%s) not found", clusterId)
		d.SetId("")
		return diag.FromErr(fmt.Errorf("cluster (%s) not found", clusterId))
	}

	if stateResp.ClusterState == string(cluster.ClusterStateAbnormal) {
		return diag.FromErr(abnormalErr(clusterId, "changing the cluster state", stateResp.AbnormalReason))
	}

	// Top-level flags (config-ish, must run before REDUCE so reductions see the right state)
	if d.HasChange("idle_suspend_interval") && !d.IsNewResource() {
		o, n := d.GetChange("idle_suspend_interval")

		v := n.(int)
		enable := n.(int) > 0
		if !enable {
			v = o.(int)
		}
		intervalTimeMills := uint64(v * 60 * 1000)
		errDiag := UpdateClusterIdleConfig(ctx, clusterAPI, clusterId, intervalTimeMills, enable)
		if errDiag != nil {
			return errDiag
		}
	}

	if d.HasChange("scheduling_policy") && !d.IsNewResource() {
		diagError := HandleChangedClusterSchedulingPolicy(ctx, clusterAPI, d)
		if diagError != nil {
			return diagError
		}
	}

	if d.HasChange("disable_public_access") && !d.IsNewResource() {

		disablePublicAccess := d.Get("disable_public_access").(bool)
		err := clusterAPI.ChangeClusterPublicAccessConfig(ctx, &cluster.ChangeClusterPublicAccessConfigReq{
			ClusterId: clusterId,
			Enable:    !disablePublicAccess,
		})

		if err != nil {
			return diag.FromErr(fmt.Errorf("cluster (%s) failed to change public access config: %s", d.Id(), err.Error()))
		}
	}

	var diags diag.Diagnostics
	if needResume(d) {
		o, n := d.GetChange("expected_cluster_state")
		errDiag := UpdateClusterState(ctx, clusterAPI, d.Get("id").(string), o.(string), n.(string))
		if errDiag != nil {
			return errDiag
		}
	}

	if elasticClusterV2NeedUnlock(d) {
		err := clusterAPI.UnlockFreeTier(ctx, clusterId)
		if err != nil {
			return diag.FromErr(fmt.Errorf("cluster (%s) failed to unlock free tier: %s", d.Id(), err.Error()))
		}
	}

	if d.HasChange("default_admin_password") && !d.IsNewResource() {
		errDiag := ChangeAdminPassword(ctx, clusterAPI, d)
		if errDiag != nil {
			return errDiag
		}
	}

	// ---- REDUCE ----
	if needFeScaleIn(d) {
		if diags := handleFEScaleIn(ctx, d, clusterAPI, clusterId); diags != nil {
			return diags
		}
	}

	if diags := handleDeleteWarehouses(ctx, d, clusterAPI, clusterId); diags != nil {
		return diags
	}

	if diags := handleResumeWarehouses(ctx, d, clusterAPI, clusterId); diags != nil {
		return diags
	}

	// May carry warnings for count changes left to an active autoscaler.
	scaleDiags := handleScaleInWarehouses(ctx, d, clusterAPI, clusterId)
	if scaleDiags.HasError() {
		return scaleDiags
	}
	diags = append(diags, scaleDiags...)

	// ---- CONFIG ----
	if d.HasChange("global_session_variables") && !d.IsNewResource() {
		errDiag := HandleChangedGlobalSqlSessionVariables(ctx, clusterAPI, d)
		if errDiag != nil {
			return errDiag
		}
	}

	if d.HasChange("ldap_ssl_certs") && !d.IsNewResource() {
		if diags := handleLdapSslCertsChange(ctx, d, clusterAPI); diags != nil {
			return diags
		}
	}

	if d.HasChange("resource_tags") && !d.IsNewResource() {
		if diags := handleClusterResourceTagsChange(ctx, d, clusterAPI, clusterId); diags != nil {
			return diags
		}
	}

	if d.HasChange("init_scripts") && !d.IsNewResource() {
		if diags := handleInitScriptsChange(ctx, d, clusterAPI, clusterId); diags != nil {
			return diags
		}
	}

	if d.HasChange("ranger_certs_dir") && !d.IsNewResource() {
		rangerCertsDirPath := d.Get("ranger_certs_dir").(string)
		warningDiag := UpsertClusterRangerCert(ctx, clusterAPI, d.Id(), rangerCertsDirPath, true)
		if warningDiag != nil {
			return warningDiag
		}
	}

	if d.HasChange("enabled_termination_protection") && !d.IsNewResource() {
		enabled := d.Get("enabled_termination_protection").(bool)
		err := clusterAPI.SetClusterTerminationProtection(ctx, clusterId, &cluster.SetClusterTerminationProtectionReq{
			Enabled: enabled,
		})
		if err != nil {
			return diag.FromErr(fmt.Errorf("cluster (%s) failed to set termination protection: %s", d.Id(), err.Error()))
		}
	}

	if d.HasChange("enabled_arrow_flight") && !d.IsNewResource() {
		enabled := d.Get("enabled_arrow_flight").(bool)
		diagnostics := configArrowFlight(ctx, clusterAPI, &cluster.SetClusterArrowFlightReq{
			ClusterId: clusterId,
			Enabled:   enabled,
		})
		if diagnostics != nil {
			return diagnostics
		}
	}

	if d.HasChange("table_name_case_insensitive") && !d.IsNewResource() {
		return diag.FromErr(fmt.Errorf("`table_name_case_insensitive` of cluster (%s) cannot be modifeid after the cluster is created", d.Id()))
	}

	if diags := updateSkipInitScriptFailure(ctx, clusterAPI, d, clusterId); diags != nil {
		return diags
	}

	if d.HasChange("release_version") && !d.IsNewResource() {
		return diag.FromErr(fmt.Errorf("`release_version` of cluster (%s) cannot be modified after the cluster is created", d.Id()))
	}

	// Always reconcile audit loader plugin to ensure actual state matches desired config
	// This handles both explicit config changes and any state drift
	if !d.IsNewResource() {
		desiredEnabled := d.Get("audit_loader_plugin_enabled").(bool)
		log.Printf("[DEBUG] Reconciling audit loader plugin for cluster %s: desired=%t", clusterId, desiredEnabled)
		if _, err := reconcileAuditLoaderPlugin(ctx, clusterAPI, clusterId, desiredEnabled, stateResp.ClusterState); err != nil {
			return diag.FromErr(fmt.Errorf("cluster (%s) %s", d.Id(), err.Error()))
		}
	}

	if elasticClusterV2NeedUnlock(d) {
		err := clusterAPI.UnlockFreeTier(ctx, clusterId)
		if err != nil {
			return diag.FromErr(fmt.Errorf("cluster (%s) failed to unlock free tier: %s", d.Id(), err.Error()))
		}
	}

	if d.HasChange("coordinator_node_volume_autoscaling") && !d.IsNewResource() {
		_, v := d.GetChange("coordinator_node_volume_autoscaling")
		vList := v.([]interface{})
		var autoscalingConfig *cluster.VolumeAutoScalingConfig
		if len(vList) > 0 {
			yamlConfig := vList[0].(map[string]interface{})
			var err error
			autoscalingConfig, err = getVolumeAutoscalingFromYaml(yamlConfig)
			if err != nil {
				return diag.FromErr(err)
			}
		} else {
			autoscalingConfig = &cluster.VolumeAutoScalingConfig{
				Enable: false,
			}
		}

		if csp := d.Get("csp").(string); !volumeAutoscalingSupported(csp) {
			// Same as create: the control plane rejects the call here.
			if autoscalingConfig.Enable {
				diags = append(diags, volumeAutoscalingUnsupportedWarning(csp))
			}
		} else {
			autoscalingConfig.ModuleType = cluster.ModuleTypeNumber_MODULE_TYPE_FE
			err = clusterAPI.SetVolumeAutoScalingConfig(ctx, &cluster.SetVolumeAutoScalingConfigsReq{
				ClusterId:                clusterId,
				VolumeAutoscalingConfigs: []*cluster.VolumeAutoScalingConfig{autoscalingConfig},
			})
			if err != nil {
				return diag.FromErr(fmt.Errorf("cluster (%s) failed to update coordinator node volume autoscaling config: %s", d.Id(), err.Error()))
			}
		}
	}

	if d.HasChange("coordinator_node_configs") {
		if diags := handleCoordinatorNodeConfigsChange(ctx, d, clusterAPI, clusterId); diags != nil {
			return diags
		}
	}

	if d.HasChange("ranger_config_id") {
		if diags := handleRangerConfigIDChange(ctx, d, clusterAPI, clusterId); diags != nil {
			return diags
		}
	}

	// ---- MODIFY (size + AMI, merged when both change) ----
	feScaleUpChanged := d.HasChange("coordinator_node_size") && !d.IsNewResource()
	customAmiChanged := d.HasChange("custom_ami.0.ami") && !d.IsNewResource()

	// Single-AZ -> multi-AZ conversion pre-step. This is the directed guard for
	// network_id changes (immutableFields no longer includes it): re-validate every
	// invariant against live data (plan-time validation in customizeEl2Diff can go
	// stale between plan and apply, and can't validate at all when the target
	// network_id was unknown at plan time), then drive the backend conversion and wait
	// for it to land before any of the warehouse-handling code below runs against the
	// (post-conversion) target network.
	if d.HasChange("network_id") && !d.IsNewResource() {
		oldNetID, newNetID := d.GetChange("network_id")

		oldNetResp, err := networkAPI.GetNetwork(ctx, oldNetID.(string))
		if err != nil {
			return diag.FromErr(fmt.Errorf("get cluster's current network (%s): %s", oldNetID.(string), err.Error()))
		}
		newNetResp, err := networkAPI.GetNetwork(ctx, newNetID.(string))
		if err != nil {
			return diag.FromErr(fmt.Errorf("get target network (%s): %s", newNetID.(string), err.Error()))
		}
		if err := validateMultiAzConversionTarget(oldNetResp.Network, newNetResp.Network); err != nil {
			return diag.FromErr(err)
		}
		if d.Get("coordinator_node_count").(int) < 3 {
			return diag.FromErr(errors.New("multi-AZ conversion requires at least 3 coordinators; scale coordinator_node_count to 3 first"))
		}

		convResp, err := clusterAPI.ConvertClusterToMultiAz(ctx, &cluster.ConvertClusterToMultiAzReq{
			ClusterID: clusterId,
			NetworkID: newNetID.(string),
		})
		if err != nil {
			return diag.FromErr(fmt.Errorf("cluster (%s) failed to convert to multi-AZ: %s", clusterId, err.Error()))
		}

		convStateResp, err := WaitClusterStateChangeComplete(ctx, &waitStateReq{
			clusterAPI: clusterAPI,
			clusterID:  clusterId,
			actionID:   convResp.OrderID,
			timeout:    common.DeployOrScaleClusterTimeout,
			pendingStates: []string{
				string(cluster.ClusterStateDeploying),
				string(cluster.ClusterStateScaling),
				string(cluster.ClusterStateResuming),
				string(cluster.ClusterStateSuspending),
				string(cluster.ClusterStateReleasing),
				string(cluster.ClusterStateUpdating),
			},
			targetStates: []string{
				string(cluster.ClusterStateRunning),
				string(cluster.ClusterStateSuspended),
				string(cluster.ClusterStateAbnormal),
				string(cluster.ClusterStateReleased),
			},
		})
		if err != nil {
			return diag.FromErr(fmt.Errorf("waiting for cluster (%s) multi-AZ conversion to complete: %s", clusterId, err))
		}
		if convStateResp.ClusterState == string(cluster.ClusterStateAbnormal) {
			return diag.FromErr(fmt.Errorf("cluster (%s) became abnormal during multi-AZ conversion: %s", clusterId, convStateResp.AbnormalReason))
		}
		if convStateResp.ClusterState == string(cluster.ClusterStateReleased) {
			d.SetId("")
			return diag.FromErr(fmt.Errorf("cluster (%s) not found after multi-AZ conversion", clusterId))
		}
		// On any earlier failure in this block, the backend's conversion executor never
		// ran (or its rebind is all-or-nothing/idempotent per the conversion contract),
		// so network_id in state stays at its pre-conversion value; the next Read
		// resyncs it from the backend either way (self-healing on retry).
	}

	netResp, err := networkAPI.GetNetwork(ctx, d.Get("network_id").(string))
	if err != nil {
		return diag.FromErr(fmt.Errorf("get network (%s): %s", d.Get("network_id").(string), err.Error()))
	}

	// The storage handlers below (warehouse changes, coordinator volume, new warehouses) may
	// return warnings from the control plane on success, so only an error ends the update.
	whDiags := handleWarehousesChange(ctx, d, clusterAPI, clusterId, netResp.Network.MultiAz, customAmiChanged)
	if whDiags.HasError() {
		return whDiags
	}
	diags = append(diags, whDiags...)

	whDiags = handleDefaultWarehouseChange(ctx, d, clusterAPI, clusterId, netResp.Network.MultiAz, customAmiChanged)
	if whDiags.HasError() {
		return whDiags
	}
	diags = append(diags, whDiags...)

	switch {
	case feScaleUpChanged && customAmiChanged:
		if diags := handleFEScaleUpAndUpgradeAMI(ctx, d, clusterAPI, clusterId); diags != nil {
			return diags
		}
	case feScaleUpChanged:
		if diags := handleFEScaleUp(ctx, d, clusterAPI, clusterId); diags != nil {
			return diags
		}
	case customAmiChanged:
		// Warehouses already upgraded inside updateWarehouse; only FE AMI remains.
		if diags := handleFECustomAmiChange(ctx, d, clusterAPI, clusterId); diags != nil {
			return diags
		}
	}

	// The coordinator disks are modified after the resize above and before the scale-out
	// below. After the resize, because the control plane computes its storage warnings from
	// the instance type it has on record when the disks are modified, and the resize itself
	// returns none: the other way round the warning is about the old type. Before the
	// scale-out, so that new coordinators start with the new disk settings.
	if d.HasChange("coordinator_node_volume_config") {
		volumeDiags := handleFEVolumeConfigChange(ctx, d, clusterAPI, clusterId)
		if volumeDiags.HasError() {
			return volumeDiags
		}
		diags = append(diags, volumeDiags...)
	}

	// ---- ADD ----
	if needFeScaleOut(d) {
		if diags := handleFEScaleOut(ctx, d, clusterAPI, clusterId); diags != nil {
			return diags
		}
	}

	whDiags = handleCreateWarehouses(ctx, d, clusterAPI, clusterId)
	if whDiags.HasError() {
		return whDiags
	}
	diags = append(diags, whDiags...)

	// May carry warnings for count changes left to an active autoscaler.
	scaleDiags = handleScaleOutWarehouses(ctx, d, clusterAPI, clusterId)
	if scaleDiags.HasError() {
		return scaleDiags
	}
	diags = append(diags, scaleDiags...)

	if diags := handleSuspendWarehouses(ctx, d, clusterAPI, clusterId); diags != nil {
		return diags
	}

	// ---- post ----
	RunScripts(ctx, RunScriptsReq{
		ResourceData:       d,
		ClusterAPI:         clusterAPI,
		ClusterID:          clusterId,
		RunScriptsParallel: d.Get("run_scripts_parallel").(bool),
	})

	if needSuspend(d) {
		o, n := d.GetChange("expected_cluster_state")
		errDiag := UpdateClusterState(ctx, clusterAPI, d.Get("id").(string), o.(string), n.(string))
		if errDiag != nil {
			return errDiag
		}
	}

	// Refresh state so Computed fields (cngroup_count, cngroup_size) reflect
	// post-update backend reality. Without this, plan-time SetNewComputed marks
	// these Unknown but apply leaves them unset.
	return append(diags, resourceElasticClusterV2Read(ctx, d, m)...)
}

func upgradeAMI(ctx context.Context, clusterAPI cluster.IClusterAPI, req *cluster.UpgradeAMIReq) error {
	resp, err := clusterAPI.UpgradeAMI(ctx, req)
	if err != nil {
		return fmt.Errorf("failed to update custom ami, %s. %s", err.Error(), req)
	}

	infraActionResp, err := WaitClusterInfraActionStateChangeComplete(ctx, &waitStateReq{
		clusterAPI: clusterAPI,
		clusterID:  req.ClusterId,
		actionID:   resp.InfraActionId,
		timeout:    common.DeployOrScaleClusterTimeout,
		pendingStates: []string{
			string(cluster.ClusterInfraActionStatePending),
			string(cluster.ClusterInfraActionStateOngoing),
		},
		targetStates: []string{
			string(cluster.ClusterInfraActionStateSucceeded),
			string(cluster.ClusterInfraActionStateCompleted),
			string(cluster.ClusterInfraActionStateFailed),
		},
	})
	if err != nil {
		return fmt.Errorf("failed to wait upgrade ami, %s. action:%s,%s", err.Error(), resp.InfraActionId, req)
	}

	if infraActionResp.InfraActionState == string(cluster.ClusterInfraActionStateFailed) {
		return fmt.Errorf("failed to wait upgrade ami, %s. action:%s,%s", infraActionResp.ErrMsg, resp.InfraActionId, req)
	}

	return nil
}

func setWarehouseAutoScalingPolicy(ctx context.Context, clusterAPI cluster.IClusterAPI, clusterId, warehouseId, policyJson string) error {

	if len(policyJson) > 0 {
		autoScalingConfig := &cluster.WarehouseAutoScalingConfig{}
		json.Unmarshal([]byte(policyJson), autoScalingConfig)
		req := &cluster.SaveWarehouseAutoScalingConfigReq{
			ClusterId:                  clusterId,
			WarehouseId:                warehouseId,
			WarehouseAutoScalingConfig: *autoScalingConfig,
			State:                      true,
		}
		_, err := clusterAPI.SaveWarehouseAutoScalingConfig(ctx, req)
		return err
	}
	return nil
}

// createWarehouse creates one warehouse and applies its settings. On success the result is nil
// or holds only warnings: the storage warnings of the control plane. Callers must check
// HasError, not nil.
func createWarehouse(ctx context.Context, clusterAPI cluster.IClusterAPI, clusterId string, whParamMap map[string]interface{}) diag.Diagnostics {

	warehouseName := whParamMap["name"].(string)

	diskNumber := 2
	perDiskSize := 100
	iops := 0
	throughput := 0
	if len(whParamMap["compute_node_volume_config"].([]interface{})) > 0 {
		volumeConfig := whParamMap["compute_node_volume_config"].([]interface{})[0].(map[string]interface{})
		if v, ok := volumeConfig["vol_number"]; ok {
			diskNumber = v.(int)
		}
		if v, ok := volumeConfig["vol_size"]; ok {
			perDiskSize = v.(int)
		}
		if v, ok := volumeConfig["iops"]; ok {
			iops = v.(int)
		}
		if v, ok := volumeConfig["throughput"]; ok {
			throughput = v.(int)
		}
	}

	var whTags []*cluster.Kv
	if v, ok := whParamMap["resource_tags"]; ok {
		rTags := v.(map[string]interface{})
		tags := make([]*cluster.Kv, 0, len(rTags))
		for k, v := range rTags {
			tags = append(tags, &cluster.Kv{Key: k, Value: v.(string)})
		}
		whTags = tags
	}

	placement := placementOf(whParamMap)
	req := &cluster.CreateWarehouseReq{
		ClusterId:          clusterId,
		Name:               warehouseName,
		VmCate:             whParamMap["compute_node_size"].(string),
		VmNum:              int32(whParamMap["compute_node_count"].(int)),
		VolumeSizeGB:       int64(perDiskSize),
		VolumeNum:          int32(diskNumber),
		Iops:               int64(iops),
		Throughput:         int64(throughput),
		DistributionPolicy: placement.policy,
		SpecifyAZ:          placement.specifyAZ,
		SpecifiedAZs:       placement.specifiedAZs,
		Tags:               whTags,
	}

	log.Printf("[DEBUG] Create warehouse, req:%+v", req)
	resp, err := clusterAPI.CreateWarehouse(ctx, req)
	if err != nil {
		log.Printf("[ERROR] Create warehouse failed, err:%+v", err)
		return diag.FromErr(err)
	}
	log.Printf("[DEBUG] Create warehouse, resp:%+v", resp)
	warnings := storageWarnings(clusterId, warehouseTarget(warehouseName), resp.Warnings)

	warehouseId := resp.WarehouseId
	infraActionId := resp.ActionID
	if len(infraActionId) > 0 {
		stateResp, err := WaitClusterStateChangeComplete(ctx, &waitStateReq{
			clusterAPI: clusterAPI,
			clusterID:  clusterId,
			actionID:   resp.ActionID,
			timeout:    common.DeployOrScaleClusterTimeout,
			pendingStates: []string{
				string(cluster.ClusterStateDeploying),
				string(cluster.ClusterStateScaling),
				string(cluster.ClusterStateResuming),
				string(cluster.ClusterStateSuspending),
				string(cluster.ClusterStateReleasing),
				string(cluster.ClusterStateUpdating),
			},
			targetStates: []string{
				string(cluster.ClusterStateRunning),
				string(cluster.ClusterStateAbnormal),
			},
		})

		if err != nil {
			summary := fmt.Sprintf("create warehouse[%s] of the cluster[%s] failed, errMsg:%s", warehouseName, clusterId, err.Error())
			return diag.FromErr(fmt.Errorf("%s", summary))
		}

		if stateResp.ClusterState == string(cluster.ClusterStateAbnormal) {
			return diag.FromErr(abnormalErr(clusterId, "creating warehouse", stateResp.AbnormalReason))
		}
	}

	if v, ok := whParamMap["auto_scaling_policy"]; ok {
		policyJson := v.(string)
		err := setWarehouseAutoScalingPolicy(ctx, clusterAPI, clusterId, warehouseId, policyJson)
		if err != nil {
			msg := fmt.Sprintf("Add warehouse auto-scaling configuration failed, errMsg:%s", err.Error())
			log.Printf("[ERROR] %s", msg)
			return diag.Diagnostics{
				diag.Diagnostic{
					Severity: diag.Error,
					Summary:  fmt.Sprintf("Config warehouse[%s] auto-scaling configuration failed", warehouseName),
					Detail:   msg,
				},
			}
		}
	}

	if errDiag := SaveWarehouseScheduledScalingPolicies(ctx, clusterAPI, clusterId, warehouseId,
		warehouseName, whParamMap["scheduled_scaling_policy"]); errDiag != nil {
		return errDiag
	}

	if v, ok := whParamMap["compute_node_configs"]; ok && len(whParamMap["compute_node_configs"].(map[string]interface{})) > 0 {
		configMap := v.(map[string]interface{})
		configs := make(map[string]string, len(configMap))
		for k, v := range configMap {
			configs[k] = v.(string)
		}
		warnDiag := UpsertClusterConfig(ctx, clusterAPI, &cluster.UpsertClusterConfigReq{
			ClusterID:   clusterId,
			ConfigType:  cluster.CustomConfigTypeBE,
			WarehouseID: warehouseId,
			Configs:     configs,
		})
		if warnDiag != nil {
			return warnDiag
		}
	}

	expectedState := whParamMap["expected_state"].(string)
	if expectedState == string(cluster.ClusterStateSuspended) {
		summary := fmt.Sprintf("Suspend warehouse[%s] failed", warehouseName)
		suspendWhResp, err := clusterAPI.SuspendWarehouse(ctx, &cluster.SuspendWarehouseReq{
			WarehouseId: warehouseId,
		})
		if err != nil {
			return diag.Diagnostics{
				diag.Diagnostic{
					Severity: diag.Error,
					Summary:  summary,
					Detail:   err.Error(),
				},
			}
		}
		infraActionId := suspendWhResp.ActionID
		if len(infraActionId) > 0 {
			stateResp, err := WaitClusterStateChangeComplete(ctx, &waitStateReq{
				clusterAPI: clusterAPI,
				clusterID:  clusterId,
				actionID:   infraActionId,
				timeout:    common.DeployOrScaleClusterTimeout,
				pendingStates: []string{
					string(cluster.ClusterStateDeploying),
					string(cluster.ClusterStateScaling),
					string(cluster.ClusterStateResuming),
					string(cluster.ClusterStateSuspending),
					string(cluster.ClusterStateReleasing),
					string(cluster.ClusterStateUpdating),
				},
				targetStates: []string{
					string(cluster.ClusterStateSuspended),
					string(cluster.ClusterStateAbnormal),
				},
			})

			summary := fmt.Sprintf("suspend warehouse[%s] failed", warehouseName)
			if err != nil {
				return diag.Diagnostics{
					diag.Diagnostic{
						Severity: diag.Error,
						Summary:  summary,
						Detail:   fmt.Sprintf("%s. errMsg:%s", summary, err.Error()),
					},
				}
			}

			if stateResp.ClusterState == string(cluster.ClusterStateAbnormal) {
				return diag.Diagnostics{
					diag.Diagnostic{
						Severity: diag.Error,
						Summary:  summary,
						Detail:   fmt.Sprintf("%s. errMsg:%s", summary, stateResp.AbnormalReason),
					},
				}
			}
		}
	}

	idleSuspendInterval := whParamMap["idle_suspend_interval"].(int)
	if idleSuspendInterval > 0 {
		err = clusterAPI.UpdateWarehouseIdleConfig(ctx, &cluster.UpdateWarehouseIdleConfigReq{
			WarehouseId: warehouseId,
			IntervalMs:  int64(idleSuspendInterval * 60 * 1000),
			State:       true,
		})
		if err != nil {
			return diag.Diagnostics{
				diag.Diagnostic{
					Severity: diag.Error,
					Summary:  fmt.Sprintf("Config warehouse[%s] idle config failed", warehouseName),
					Detail:   err.Error(),
				},
			}
		}
	}
	return warnings
}

// createWarehouses creates the warehouses of a new cluster in order. It stops at the first
// failure, which it reports under the warehouse's name; otherwise it returns the warnings the
// control plane attached to the warehouses it created.
func createWarehouses(ctx context.Context, clusterAPI cluster.IClusterAPI, clusterId string, whParamMaps []map[string]interface{}) diag.Diagnostics {
	var diags diag.Diagnostics
	for _, v := range whParamMaps {
		whDiags := createWarehouse(ctx, clusterAPI, clusterId, v)
		for _, dg := range whDiags {
			if dg.Severity == diag.Error {
				return diag.Diagnostics{
					diag.Diagnostic{
						Severity: diag.Error,
						Summary:  fmt.Sprintf("Create warehouse[%s] failed. %s", v["name"].(string), dg.Summary),
						Detail:   dg.Detail,
					},
				}
			}
		}
		diags = append(diags, whDiags...)
	}
	return diags
}

// updateWarehouse applies the changes of one existing warehouse. On success the result is nil
// or holds only warnings: the storage warnings of the control plane. Callers must check
// HasError, not nil.
func updateWarehouse(ctx context.Context, req *UpdateWarehouseReq, multiAz bool) diag.Diagnostics {
	var warnings diag.Diagnostics
	csp := req.d.Get("csp").(string)
	region := req.d.Get("region").(string)
	clusterAPI := req.clusterAPI
	clusterId := req.clusterId
	oldParamMap, newParamMap := req.oldParamMap, req.newParamMap
	whExternalInfo := req.whExternalInfo

	warehouseId := whExternalInfo.Id
	isDefaultWarehouse := whExternalInfo.IsDefaultWarehouse
	computeNodeIsInstanceStore := whExternalInfo.IsInstanceStore

	warehouseName := newParamMap["name"].(string)

	placement, oldPlacement := placementOf(newParamMap), placementOf(oldParamMap)
	if multiAz && oldPlacement.needsChangeTo(placement) {
		computeNodeCount := uint32(newParamMap["compute_node_count"].(int))
		resp, err := clusterAPI.ChangeWarehouseDistribution(ctx, &cluster.ChangeWarehouseDistributionReq{
			WarehouseID:        warehouseId,
			DistributionPolicy: placement.policy,
			SpecifyAz:          placement.specifyAZ,
			SpecifiedAZs:       placement.specifiedAZs,
			ComputeNodeCount:   computeNodeCount,
		})
		if isNoDistributionChange(err) {
			// The warehouse is already there, but the state could not say so: a
			// block in the deprecated form does not show the AZs of a Node warehouse.
			log.Printf("[INFO] warehouse %s is already distributed as declared: %v", warehouseName, placement)
			resp, err = nil, nil
		}
		if err != nil {
			return diag.FromErr(fmt.Errorf("failed to change warehouse distribution, clusterId:%s warehouseId:%s, errMsg:%s", clusterId, warehouseId, err.Error()))
		}

		if resp != nil {
			stateResp, err := WaitClusterStateChangeComplete(ctx, &waitStateReq{
				clusterAPI: clusterAPI,
				clusterID:  clusterId,
				actionID:   resp.InfraActionId,
				timeout:    common.DeployOrScaleClusterTimeout,
				pendingStates: []string{
					string(cluster.ClusterStateDeploying),
					string(cluster.ClusterStateScaling),
					string(cluster.ClusterStateResuming),
					string(cluster.ClusterStateSuspending),
					string(cluster.ClusterStateReleasing),
					string(cluster.ClusterStateUpdating),
				},
				targetStates: []string{
					string(cluster.ClusterStateRunning),
					string(cluster.ClusterStateAbnormal),
				},
			})

			if err != nil {
				return diag.FromErr(fmt.Errorf("failed to wait change warehouse distribution[%s], clusterId:%s warehouseId:%s, errMsg:%s", resp.InfraActionId, clusterId, warehouseId, err.Error()))
			}

			if stateResp.ClusterState == string(cluster.ClusterStateAbnormal) {
				return diag.FromErr(fmt.Errorf("failed to wait change warehouse distribution[%s], clusterId:%s warehouseId:%s, errMsg:%s", resp.InfraActionId, clusterId, warehouseId, stateResp.AbnormalReason))
			}
		}
	}

	// Modify warehouse node size (optionally combined with AMI upgrade)
	computeNodeSizeChanged := oldParamMap["compute_node_size"].(string) != newParamMap["compute_node_size"].(string)
	if computeNodeSizeChanged {
		vmCate := newParamMap["compute_node_size"].(string)

		if req.customAmiChanged {
			if err := handleWarehouseScaleUpAndUpgradeAMI(ctx, req.d, clusterAPI, clusterId, warehouseId, vmCate); err != nil {
				return diag.FromErr(err)
			}
		} else {
			vmCateInfoResp, err := clusterAPI.GetVmInfo(ctx, &cluster.GetVmInfoReq{
				Csp:         csp,
				Region:      region,
				ProcessType: string(cluster.ClusterModuleTypeBE),
				VmCate:      vmCate,
			})
			if err != nil {
				log.Printf("[ERROR] query vm info failed, csp:%s region:%s vmCate:%s err:%+v", csp, region, vmCate, err)
				return diag.FromErr(fmt.Errorf("query vm info failed, csp:%s region:%s vmCate:%s errMsg:%s", csp, region, vmCate, err.Error()))
			}

			if vmCateInfoResp.VmInfo == nil {
				return diag.FromErr(fmt.Errorf("vm info not exists, csp:%s region:%s vmCate:%s", csp, region, vmCate))
			}

			scaleReq := &cluster.ScaleWarehouseSizeReq{
				WarehouseId: warehouseId,
				VmCate:      vmCate,
			}

			if computeNodeIsInstanceStore && !vmCateInfoResp.VmInfo.IsInstanceStore {
				newVolumeConfig := cluster.DefaultBeVolumeMap()
				if len(newParamMap["compute_node_volume_config"].([]interface{})) > 0 {
					newVolumeConfig = newParamMap["compute_node_volume_config"].([]interface{})[0].(map[string]interface{})
				}

				if newVolumeConfig["vol_number"].(int) > int(vmCateInfoResp.VmInfo.MaxDataDiskCount) {
					return diag.FromErr(fmt.Errorf("the maximum allowed `vol_number` for this VM type is: %d", vmCateInfoResp.VmInfo.MaxDataDiskCount))
				}

				if newVolumeConfig["vol_number"].(int) < 1 {
					return diag.FromErr(fmt.Errorf("the minimum allowed `vol_number` is: 1"))
				}

				if v, ok := newVolumeConfig["vol_number"]; ok {
					scaleReq.VmVolNum = int64(v.(int))
				}
				if v, ok := newVolumeConfig["vol_size"]; ok {
					scaleReq.VmVolSize = int64(v.(int))
				}
				if v, ok := newVolumeConfig["iops"]; ok {
					scaleReq.Iops = int64(v.(int))
				}
				if v, ok := newVolumeConfig["throughput"]; ok {
					scaleReq.Throughput = int64(v.(int))
				}
			}

			resp, err := clusterAPI.ScaleWarehouseSize(ctx, scaleReq)

			if err != nil {
				return diag.FromErr(fmt.Errorf("failed to scale warehouse size, clusterId:%s warehouseId:%s, errMsg:%s", clusterId, warehouseId, err))
			}
			warnings = append(warnings, storageWarnings(clusterId, warehouseTarget(warehouseName), resp.Warnings)...)

			stateResp, err := WaitClusterStateChangeComplete(ctx, &waitStateReq{
				clusterAPI: clusterAPI,
				actionID:   resp.ActionID,
				clusterID:  clusterId,
				timeout:    common.DeployOrScaleClusterTimeout,
				pendingStates: []string{
					string(cluster.ClusterStateRunning),
					string(cluster.ClusterStateScaling)},
				targetStates: []string{string(cluster.ClusterStateRunning), string(cluster.ClusterStateAbnormal)},
			})
			if err != nil {
				return diag.FromErr(fmt.Errorf("waiting for cluster (%s) running: %s", clusterId, err))
			}

			if stateResp.ClusterState == string(cluster.ClusterStateAbnormal) {
				return diag.FromErr(abnormalErr(clusterId, "updating warehouse", stateResp.AbnormalReason))
			}
		}
	} else if req.customAmiChanged {
		// Upgrade warehouse AMI when size is unchanged
		_, nAmi := req.d.GetChange("custom_ami.0.ami")
		_, nOs := req.d.GetChange("custom_ami.0.os")
		if err := upgradeAMI(ctx, clusterAPI, &cluster.UpgradeAMIReq{
			ClusterId:   clusterId,
			Os:          nOs.(string),
			Ami:         nAmi.(string),
			WarehouseId: warehouseId,
			ModuleType:  cluster.ClusterModuleTypeWarehouse,
		}); err != nil {
			return diag.FromErr(err)
		}
	}

	// Moidify warehouse volume config
	oldVolumeConfig, newVolumeConfig := cluster.DefaultBeVolumeMap(), cluster.DefaultBeVolumeMap()
	if len(oldParamMap["compute_node_volume_config"].([]interface{})) > 0 {
		oldVolumeConfig = oldParamMap["compute_node_volume_config"].([]interface{})[0].(map[string]interface{})
	}
	if len(newParamMap["compute_node_volume_config"].([]interface{})) > 0 {
		newVolumeConfig = newParamMap["compute_node_volume_config"].([]interface{})[0].(map[string]interface{})
	}
	VolumeConfigChanged := !cluster.Equal(oldVolumeConfig, newVolumeConfig)

	if VolumeConfigChanged {
		log.Printf("[DEBUG] warehouse[%s] volume config changed, old:%+v, new:%+v", warehouseName, oldVolumeConfig, newVolumeConfig)
	}

	if !computeNodeIsInstanceStore && VolumeConfigChanged {
		beVmCate := oldParamMap["compute_node_size"].(string)
		if computeNodeSizeChanged {
			beVmCate = newParamMap["compute_node_size"].(string)
		}
		beVmInfoResp, err := clusterAPI.GetVmInfo(ctx, &cluster.GetVmInfoReq{
			Csp:         csp,
			Region:      region,
			ProcessType: string(cluster.ClusterModuleTypeBE),
			VmCate:      beVmCate,
		})
		if err != nil {
			log.Printf("[ERROR] query instance type failed, csp:%s region:%s instance type:%s err:%+v", csp, region, beVmCate, err)
			return diag.FromErr(fmt.Errorf("query instance type failed, csp:%s region:%s instance type:%s errMsg:%s", csp, region, beVmCate, err.Error()))
		}
		if beVmInfoResp.VmInfo == nil {
			return diag.FromErr(fmt.Errorf("instance type not exists, csp:%s region:%s instance type:%s", csp, region, beVmCate))
		}

		if newVolumeConfig["vol_number"].(int) > int(beVmInfoResp.VmInfo.MaxDataDiskCount) {
			return diag.FromErr(fmt.Errorf("the maximum allowed `vol_number` for this VM type is: %d", beVmInfoResp.VmInfo.MaxDataDiskCount))
		}

		if newVolumeConfig["vol_number"].(int) < 1 {
			return diag.FromErr(fmt.Errorf("the minimum allowed `vol_number` is: 1"))
		}

		req := &cluster.ModifyClusterVolumeReq{
			ClusterId:   clusterId,
			WarehouseID: warehouseId,
			Type:        cluster.ClusterModuleTypeWarehouse,
		}
		if v, ok := newVolumeConfig["vol_number"]; ok && v != oldVolumeConfig["vol_number"] {
			req.VmVolNum = int32(v.(int))
		}
		if v, ok := newVolumeConfig["vol_size"]; ok && v != oldVolumeConfig["vol_size"] {
			req.VmVolSize = int64(v.(int))
		}
		if v, ok := newVolumeConfig["iops"]; ok && v != oldVolumeConfig["iops"] {
			req.Iops = int64(v.(int))
		}
		if v, ok := newVolumeConfig["throughput"]; ok && v != oldVolumeConfig["throughput"] {
			req.Throughput = int64(v.(int))
		}

		log.Printf("[DEBUG] modify warehouse[%s] volume config, req:%+v", warehouseName, req)
		modifyVolumeResp, err := clusterAPI.ModifyClusterVolume(ctx, req)
		if err != nil {
			log.Printf("[ERROR] modify warehouse[%s] volume config failed, err:%+v", warehouseName, err)
			return diag.FromErr(err)
		}
		// Replaces what scale-size answered above, the only thing warnings can hold here. That
		// answer was for the new instance type with the disks as they still were; this one is
		// for the disks as they end up, with every unchanged setting included.
		warnings = storageWarnings(clusterId, warehouseTarget(warehouseName), modifyVolumeResp.Warnings)
		infraActionId := modifyVolumeResp.ActionID
		if len(infraActionId) > 0 {
			infraActionResp, err := WaitClusterInfraActionStateChangeComplete(ctx, &waitStateReq{
				clusterAPI: clusterAPI,
				clusterID:  clusterId,
				actionID:   infraActionId,
				timeout:    30 * time.Minute,
				pendingStates: []string{
					string(cluster.ClusterInfraActionStatePending),
					string(cluster.ClusterInfraActionStateOngoing),
				},
				targetStates: []string{
					string(cluster.ClusterInfraActionStateSucceeded),
					string(cluster.ClusterInfraActionStateCompleted),
					string(cluster.ClusterInfraActionStateFailed),
				},
			})

			summary := fmt.Sprintf("Modify warehouse[%s] volume config failed", warehouseName)

			if err != nil {
				return diag.Diagnostics{
					diag.Diagnostic{
						Severity: diag.Error,
						Summary:  summary,
						Detail:   err.Error(),
					},
				}
			}

			if infraActionResp.InfraActionState == string(cluster.ClusterInfraActionStateFailed) {
				return diag.Diagnostics{
					diag.Diagnostic{
						Severity: diag.Error,
						Summary:  summary,
						Detail:   infraActionResp.ErrMsg,
					},
				}
			}
		}
	}

	// Modify idle suspend interval
	if !isDefaultWarehouse {
		idleSuspendIntervalChanged := oldParamMap["idle_suspend_interval"].(int) != newParamMap["idle_suspend_interval"].(int)
		if idleSuspendIntervalChanged {
			idleSuspendInterval := newParamMap["idle_suspend_interval"].(int)
			err := clusterAPI.UpdateWarehouseIdleConfig(ctx, &cluster.UpdateWarehouseIdleConfigReq{
				WarehouseId: warehouseId,
				IntervalMs:  int64(idleSuspendInterval * 60 * 1000),
				State:       idleSuspendInterval > 0,
			})
			if err != nil {
				return diag.Diagnostics{
					diag.Diagnostic{
						Severity: diag.Error,
						Summary:  "Config warehouse idle config failed",
						Detail:   err.Error(),
					},
				}
			}
		}
	}

	// Modify sr config
	oldSrConfigMap := oldParamMap["compute_node_configs"].(map[string]interface{})
	oldConfigs := make(map[string]string, 0)
	for k, v := range oldSrConfigMap {
		oldConfigs[k] = v.(string)
	}

	newSrConfigMap := newParamMap["compute_node_configs"].(map[string]interface{})
	newConfigs := make(map[string]string, 0)
	for k, v := range newSrConfigMap {
		newConfigs[k] = v.(string)
	}
	srConfigChanged := !cluster.Equal(oldConfigs, newConfigs)
	if srConfigChanged {
		warnDiag := UpsertClusterConfig(ctx, clusterAPI, &cluster.UpsertClusterConfigReq{
			ClusterID:   clusterId,
			ConfigType:  cluster.CustomConfigTypeBE,
			WarehouseID: warehouseId,
			Configs:     newConfigs,
		})
		if warnDiag != nil {
			return warnDiag
		}
	}

	oldTagMap := oldParamMap["resource_tags"].(map[string]interface{})
	oldTags := make(map[string]string, len(oldTagMap))
	for k, v := range oldTagMap {
		oldTags[k] = v.(string)
	}

	newTagMap := newParamMap["resource_tags"].(map[string]interface{})
	newTags := make(map[string]string, len(newTagMap))
	for k, v := range newTagMap {
		newTags[k] = v.(string)
	}

	tagsChanged := !cluster.Equal(oldTags, newTags)
	if tagsChanged {
		err := clusterAPI.UpdateResourceTags(ctx, &cluster.UpdateResourceTagsReq{
			ClusterId:   clusterId,
			WarehouseId: warehouseId,
			Tags:        newTags,
		})
		if err != nil {
			return diag.FromErr(fmt.Errorf("warehouse (%s) failed to update resource tags: %s", warehouseId, err.Error()))
		}
	}

	// Modify auto scaling policy
	autoScalingPolicyChanged := oldParamMap["auto_scaling_policy"].(string) != newParamMap["auto_scaling_policy"].(string)
	if autoScalingPolicyChanged {
		policyJson := ""
		if v, ok := newParamMap["auto_scaling_policy"]; ok {
			policyJson = v.(string)
		}

		if len(policyJson) > 0 {
			autoScalingConfig := &cluster.WarehouseAutoScalingConfig{}
			json.Unmarshal([]byte(policyJson), autoScalingConfig)
			req := &cluster.SaveWarehouseAutoScalingConfigReq{
				ClusterId:                  clusterId,
				WarehouseId:                warehouseId,
				WarehouseAutoScalingConfig: *autoScalingConfig,
				State:                      true,
			}
			_, err := clusterAPI.SaveWarehouseAutoScalingConfig(ctx, req)
			if err != nil {
				msg := fmt.Sprintf("Update warehouse auto-scaling configuration failed, errMsg:%s", err.Error())
				log.Printf("[ERROR] %s", msg)
				return diag.FromErr(fmt.Errorf("%s", msg))
			}
		} else {
			err := clusterAPI.DeleteWarehouseAutoScalingConfig(ctx, &cluster.DeleteWarehouseAutoScalingConfigReq{
				WarehouseId: warehouseId,
			})
			if err != nil {
				return diag.Diagnostics{
					diag.Diagnostic{
						Severity: diag.Error,
						Summary:  "Delete warehouse auto scaling config failed",
						Detail:   err.Error(),
					},
				}
			}

			// The autoscaler may have left the live count away from the declared
			// one; converge now rather than on the next apply. A declared change was
			// already sent by handleScaleWarehouses, and a distribution change
			// that carries the count itself needs nothing more; an enabled scheduled policy still owns it.
			declared := newParamMap["compute_node_count"].(int)
			live := liveNodeCount(oldParamMap)
			if declared == oldParamMap["compute_node_count"].(int) && declared != live && live > 0 &&
				!(multiAz && oldPlacement.changeSetsNodeCount(placement)) &&
				!hasEnabledSchedulePolicy(newParamMap["scheduled_scaling_policy"]) {
				if err := scaleWarehouseNum(ctx, clusterAPI, clusterId, warehouseId, int32(declared)); err != nil {
					return diag.FromErr(err)
				}
			}
		}
	}

	// Modify scheduled scaling policies. The policy ids live in the computed
	// extra info recorded by the last Read.
	schedulePolicyExtraInfo := make(map[string]string)
	if v, ok := oldParamMap["scheduled_scaling_policy_extra_info"]; ok && v != nil {
		for k, id := range v.(map[string]interface{}) {
			schedulePolicyExtraInfo[k] = id.(string)
		}
	}
	if errDiag := HandleChangedWarehouseScheduledScalingPolicy(ctx, clusterAPI, clusterId, warehouseId, warehouseName,
		oldParamMap["scheduled_scaling_policy"], newParamMap["scheduled_scaling_policy"], schedulePolicyExtraInfo); errDiag != nil {
		return errDiag
	}

	return warnings
}

func deleteWarehouse(ctx context.Context, clusterAPI cluster.IClusterAPI, clusterId, warehouseId string) (diags diag.Diagnostics) {

	resp, err := clusterAPI.ReleaseWarehouse(ctx, &cluster.ReleaseWarehouseReq{
		WarehouseId: warehouseId,
	})

	if err != nil {
		log.Printf("[ERROR] release warehouse failed, err:%+v", err)
		return diag.FromErr(err)
	}

	infraActionId := resp.ActionID
	if len(infraActionId) > 0 {
		stateResp, err := WaitClusterStateChangeComplete(ctx, &waitStateReq{
			clusterAPI: clusterAPI,
			clusterID:  clusterId,
			actionID:   resp.ActionID,
			timeout:    common.DeployOrScaleClusterTimeout,
			pendingStates: []string{
				string(cluster.ClusterStateDeploying),
				string(cluster.ClusterStateRunning),
				string(cluster.ClusterStateScaling),
				string(cluster.ClusterStateResuming),
				string(cluster.ClusterStateSuspending),
				string(cluster.ClusterStateReleasing),
				string(cluster.ClusterStateUpdating),
			},
			targetStates: []string{
				string(cluster.ClusterStateReleased),
				string(cluster.ClusterStateAbnormal),
			},
		})

		if err != nil {
			summary := fmt.Sprintf("release warehouse[%s] of the cluster[%s] failed, errMsg:%s", warehouseId, clusterId, err.Error())
			return diag.FromErr(fmt.Errorf(summary))
		}

		if stateResp.ClusterState == string(cluster.ClusterStateAbnormal) {
			return diag.FromErr(abnormalErr(clusterId, "deleting warehouse", stateResp.AbnormalReason))
		}
	}
	return diags
}

func suspendWarehouse(ctx context.Context, clusterAPI cluster.IClusterAPI, clusterId, warehouseId, warehouseName string) (diags diag.Diagnostics) {
	suspendWhResp, err := clusterAPI.SuspendWarehouse(ctx, &cluster.SuspendWarehouseReq{
		WarehouseId: warehouseId,
	})
	if err != nil {
		return diag.Diagnostics{
			diag.Diagnostic{
				Severity: diag.Error,
				Summary:  "Suspend warehouse failed",
				Detail:   err.Error(),
			},
		}
	}
	infraActionId := suspendWhResp.ActionID
	if len(infraActionId) > 0 {
		stateResp, err := WaitClusterStateChangeComplete(ctx, &waitStateReq{
			clusterAPI: clusterAPI,
			clusterID:  clusterId,
			actionID:   infraActionId,
			timeout:    common.DeployOrScaleClusterTimeout,
			pendingStates: []string{
				string(cluster.ClusterStateDeploying),
				string(cluster.ClusterStateRunning),
				string(cluster.ClusterStateScaling),
				string(cluster.ClusterStateResuming),
				string(cluster.ClusterStateSuspending),
				string(cluster.ClusterStateReleasing),
				string(cluster.ClusterStateUpdating),
			},
			targetStates: []string{
				string(cluster.ClusterStateSuspended),
				string(cluster.ClusterStateAbnormal),
			},
		})

		if err != nil {
			msg := fmt.Sprintf("suspend warehouse[%s] of the cluster[%s] failed, errMsg:%s", warehouseName, clusterId, err.Error())
			return diag.Diagnostics{
				diag.Diagnostic{
					Severity: diag.Error,
					Summary:  "Suspend warehouse",
					Detail:   msg,
				},
			}
		}

		if stateResp.ClusterState == string(cluster.ClusterStateAbnormal) {
			return diag.Diagnostics{
				diag.Diagnostic{
					Severity: diag.Error,
					Summary:  "Suspend warehouse",
					Detail:   stateResp.AbnormalReason,
				},
			}
		}
	}
	return diags
}

func resumeWarehouse(ctx context.Context, clusterAPI cluster.IClusterAPI, clusterId, warehouseId, warehouseName string) (diags diag.Diagnostics) {
	resumeWhResp, err := clusterAPI.ResumeWarehouse(ctx, &cluster.ResumeWarehouseReq{
		WarehouseId: warehouseId,
	})
	if err != nil {
		return diag.Diagnostics{
			diag.Diagnostic{
				Severity: diag.Error,
				Summary:  "Resume warehouse failed",
				Detail:   err.Error(),
			},
		}
	}
	infraActionId := resumeWhResp.ActionID
	if len(infraActionId) > 0 {
		stateResp, err := WaitClusterStateChangeComplete(ctx, &waitStateReq{
			clusterAPI: clusterAPI,
			clusterID:  clusterId,
			actionID:   infraActionId,
			timeout:    common.DeployOrScaleClusterTimeout,
			pendingStates: []string{
				string(cluster.ClusterStateDeploying),
				string(cluster.ClusterStateScaling),
				string(cluster.ClusterStateResuming),
				string(cluster.ClusterStateSuspending),
				string(cluster.ClusterStateSuspended),
				string(cluster.ClusterStateReleasing),
				string(cluster.ClusterStateUpdating),
			},
			targetStates: []string{
				string(cluster.ClusterStateRunning),
				string(cluster.ClusterStateAbnormal),
			},
		})

		if err != nil {
			summary := fmt.Sprintf("resume warehouse[%s] of the cluster[%s] failed, errMsg:%s", warehouseName, clusterId, err.Error())
			return diag.FromErr(fmt.Errorf(summary))
		}

		if stateResp.ClusterState == string(cluster.ClusterStateAbnormal) {
			return diag.FromErr(abnormalErr(clusterId, "resuming warehouse", stateResp.AbnormalReason))
		}
	}
	return diags
}

func isAllRunning(c *cluster.Cluster) bool {
	if c.ClusterState != cluster.ClusterStateRunning {
		return false
	}

	for _, wh := range c.Warehouses {
		if wh.State != cluster.ClusterStateRunning {
			return false
		}
	}

	return true
}

type UpdateWarehouseReq struct {
	d                *schema.ResourceData
	clusterAPI       cluster.IClusterAPI
	clusterId        string
	oldParamMap      map[string]interface{}
	newParamMap      map[string]interface{}
	whExternalInfo   *cluster.WarehouseExternalInfo
	customAmiChanged bool
}

func handleLdapSslCertsChange(ctx context.Context, d *schema.ResourceData, clusterAPI cluster.IClusterAPI) diag.Diagnostics {
	sslCerts := make([]string, 0)
	if v, ok := d.GetOk("ldap_ssl_certs"); ok {
		arr := v.(*schema.Set).List()
		for _, v := range arr {
			sslCerts = append(sslCerts, v.(string))
		}
	}
	warningDiag := UpsertClusterLdapSslCert(ctx, clusterAPI, d.Id(), sslCerts, true)
	if warningDiag != nil {
		return warningDiag
	}
	return nil
}

func handleClusterResourceTagsChange(ctx context.Context, d *schema.ResourceData, clusterAPI cluster.IClusterAPI, clusterId string) diag.Diagnostics {
	_, n := d.GetChange("resource_tags")

	nTags := n.(map[string]interface{})
	tags := make(map[string]string, len(nTags))
	for k, v := range nTags {
		tags[k] = v.(string)
	}

	err := clusterAPI.UpdateResourceTags(ctx, &cluster.UpdateResourceTagsReq{
		ClusterId: clusterId,
		Tags:      tags,
	})
	if err != nil {
		return diag.FromErr(fmt.Errorf("cluster (%s) failed to update resource tags: %s", d.Id(), err.Error()))
	}
	return nil
}

func handleInitScriptsChange(ctx context.Context, d *schema.ResourceData, clusterAPI cluster.IClusterAPI, clusterId string) diag.Diagnostics {
	_, n := d.GetChange("init_scripts")
	vL := n.(*schema.Set).List()

	scripts := make([]*cluster.Script, 0, len(vL))
	for _, v := range vL {
		s := v.(map[string]interface{})
		scripts = append(scripts, &cluster.Script{
			ScriptPath: s["script_path"].(string),
			LogsDir:    s["logs_dir"].(string),
		})
	}

	err := clusterAPI.UpdateDeploymentScripts(ctx, &cluster.UpdateDeploymentScriptsReq{
		ClusterId: clusterId,
		Scripts:   scripts,
		Parallel:  d.Get("run_scripts_parallel").(bool),
		Timeout:   int32(d.Get("run_scripts_timeout").(int)),
	})
	if err != nil {
		return diag.FromErr(fmt.Errorf("failed to update cluster(%s) init-scripts: %s", d.Id(), err.Error()))
	}
	return nil
}

func handleFEScaleUp(ctx context.Context, d *schema.ResourceData, clusterAPI cluster.IClusterAPI, clusterId string) diag.Diagnostics {
	_, n := d.GetChange("coordinator_node_size")

	resp, err := clusterAPI.ScaleUp(ctx, &cluster.ScaleUpReq{
		RequestId:  uuid.NewString(),
		ClusterId:  clusterId,
		ModuleType: cluster.ClusterModuleTypeFE,
		VmCategory: n.(string),
	})
	if err != nil {
		return diag.FromErr(fmt.Errorf("cluster (%s) failed to scale up coordinator nodes: %s", d.Id(), err))
	}

	stateResp, err := WaitClusterStateChangeComplete(ctx, &waitStateReq{
		clusterAPI:    clusterAPI,
		actionID:      resp.ActionId,
		clusterID:     clusterId,
		timeout:       common.DeployOrScaleClusterTimeout,
		pendingStates: []string{string(cluster.ClusterStateScaling)},
		targetStates:  []string{string(cluster.ClusterStateRunning), string(cluster.ClusterStateAbnormal)},
	})
	if err != nil {
		return diag.FromErr(fmt.Errorf("waiting for cluster (%s) running %s", d.Id(), err))
	}

	if stateResp.ClusterState == string(cluster.ClusterStateAbnormal) {
		return diag.FromErr(abnormalErr(clusterId, "scaling up coordinator nodes", stateResp.AbnormalReason))
	}

	return nil
}

func handleFEScaleUpAndUpgradeAMI(ctx context.Context, d *schema.ResourceData, clusterAPI cluster.IClusterAPI, clusterId string) diag.Diagnostics {
	_, nSize := d.GetChange("coordinator_node_size")
	_, nAmi := d.GetChange("custom_ami.0.ami")
	_, nOs := d.GetChange("custom_ami.0.os")

	resp, err := clusterAPI.ScaleUpFEAndUpgradeAMI(ctx, &cluster.ScaleUpFEAndUpgradeAMIReq{
		RequestId:  uuid.NewString(),
		ClusterId:  clusterId,
		VmCategory: nSize.(string),
		Ami:        nAmi.(string),
		Os:         nOs.(string),
	})
	if err != nil {
		return diag.FromErr(fmt.Errorf("cluster (%s) failed to scale up FE and upgrade AMI: %s", d.Id(), err))
	}

	stateResp, err := WaitClusterStateChangeComplete(ctx, &waitStateReq{
		clusterAPI:    clusterAPI,
		actionID:      resp.ActionId,
		clusterID:     clusterId,
		timeout:       common.DeployOrScaleClusterTimeout,
		pendingStates: []string{string(cluster.ClusterStateScaling)},
		targetStates:  []string{string(cluster.ClusterStateRunning), string(cluster.ClusterStateAbnormal)},
	})
	if err != nil {
		return diag.FromErr(fmt.Errorf("waiting for cluster (%s) running: %s", d.Id(), err))
	}

	if stateResp.ClusterState == string(cluster.ClusterStateAbnormal) {
		return diag.FromErr(abnormalErr(clusterId, "scaling up coordinator nodes and upgrading the AMI", stateResp.AbnormalReason))
	}

	return nil
}

func handleFEScaleIn(ctx context.Context, d *schema.ResourceData, clusterAPI cluster.IClusterAPI, clusterId string) diag.Diagnostics {
	o, n := d.GetChange("coordinator_node_count")
	if n.(int) >= o.(int) {
		return nil
	}

	resp, err := clusterAPI.ScaleIn(ctx, &cluster.ScaleInReq{
		RequestId:  uuid.NewString(),
		ClusterId:  clusterId,
		ModuleType: cluster.ClusterModuleTypeFE,
		ExpectNum:  int32(n.(int)),
	})
	if err != nil {
		return diag.FromErr(fmt.Errorf("cluster (%s) failed to scale in fe nodes: %s", d.Id(), err))
	}

	stateResp, err := WaitClusterStateChangeComplete(ctx, &waitStateReq{
		clusterAPI:    clusterAPI,
		actionID:      resp.ActionId,
		clusterID:     clusterId,
		timeout:       common.DeployOrScaleClusterTimeout,
		pendingStates: []string{string(cluster.ClusterStateScaling)},
		targetStates:  []string{string(cluster.ClusterStateRunning), string(cluster.ClusterStateAbnormal)},
	})
	if err != nil {
		return diag.FromErr(fmt.Errorf("waiting for cluster (%s) running: %s", d.Id(), err))
	}

	if stateResp.ClusterState == string(cluster.ClusterStateAbnormal) {
		return diag.FromErr(abnormalErr(clusterId, "scaling in coordinator nodes", stateResp.AbnormalReason))
	}

	return nil
}

func handleFEScaleOut(ctx context.Context, d *schema.ResourceData, clusterAPI cluster.IClusterAPI, clusterId string) diag.Diagnostics {
	o, n := d.GetChange("coordinator_node_count")
	if n.(int) <= o.(int) {
		return nil
	}

	resp, err := clusterAPI.ScaleOut(ctx, &cluster.ScaleOutReq{
		RequestId:  uuid.NewString(),
		ClusterId:  clusterId,
		ModuleType: cluster.ClusterModuleTypeFE,
		ExpectNum:  int32(n.(int)),
	})
	if err != nil {
		return diag.FromErr(fmt.Errorf("cluster (%s) failed to scale out fe nodes: %s", d.Id(), err))
	}

	stateResp, err := WaitClusterStateChangeComplete(ctx, &waitStateReq{
		clusterAPI:    clusterAPI,
		actionID:      resp.ActionId,
		clusterID:     clusterId,
		timeout:       common.DeployOrScaleClusterTimeout,
		pendingStates: []string{string(cluster.ClusterStateScaling)},
		targetStates:  []string{string(cluster.ClusterStateRunning), string(cluster.ClusterStateAbnormal)},
	})
	if err != nil {
		return diag.FromErr(fmt.Errorf("waiting for cluster (%s) running: %s", d.Id(), err))
	}

	if stateResp.ClusterState == string(cluster.ClusterStateAbnormal) {
		return diag.FromErr(abnormalErr(clusterId, "scaling out coordinator nodes", stateResp.AbnormalReason))
	}

	return nil
}

// handleFEVolumeConfigChange modifies the coordinator disks. Only the fields that changed are
// sent; 0 tells the control plane to keep the stored value. On success the result is nil or
// holds only warnings: the storage warnings of the control plane. Callers must check HasError,
// not nil.
func handleFEVolumeConfigChange(ctx context.Context, d *schema.ResourceData, clusterAPI cluster.IClusterAPI, clusterId string) diag.Diagnostics {
	o, n := d.GetChange("coordinator_node_volume_config")

	oldVolumeConfig, newVolumeConfig := cluster.DefaultFeVolumeMap(), cluster.DefaultFeVolumeMap()

	if len(o.([]interface{})) > 0 {
		oldVolumeConfig = o.([]interface{})[0].(map[string]interface{})
	}
	if len(n.([]interface{})) > 0 {
		newVolumeConfig = n.([]interface{})[0].(map[string]interface{})
	}

	nodeType := cluster.ClusterModuleTypeFE
	req := &cluster.ModifyClusterVolumeReq{
		ClusterId: clusterId,
		Type:      nodeType,
	}

	if v, ok := newVolumeConfig["vol_size"]; ok && v != oldVolumeConfig["vol_size"] {
		req.VmVolSize = int64(v.(int))
	}
	if v, ok := newVolumeConfig["iops"]; ok && v != oldVolumeConfig["iops"] {
		req.Iops = int64(v.(int))
	}
	if v, ok := newVolumeConfig["throughput"]; ok && v != oldVolumeConfig["throughput"] {
		req.Throughput = int64(v.(int))
	}

	log.Printf("[DEBUG] modify cluster volume detail, req:%+v", req)
	resp, err := clusterAPI.ModifyClusterVolume(ctx, req)
	if err != nil {
		log.Printf("[ERROR] modify cluster volume detail failed, err:%+v", err)
		return diag.FromErr(err)
	}
	warnings := storageWarnings(clusterId, "coordinator nodes", resp.Warnings)

	infraActionId := resp.ActionID
	if len(infraActionId) == 0 {
		return warnings
	}

	infraActionResp, err := WaitClusterInfraActionStateChangeComplete(ctx, &waitStateReq{
		clusterAPI: clusterAPI,
		clusterID:  clusterId,
		actionID:   infraActionId,
		timeout:    30 * time.Minute,
		pendingStates: []string{
			string(cluster.ClusterInfraActionStatePending),
			string(cluster.ClusterInfraActionStateOngoing),
		},
		targetStates: []string{
			string(cluster.ClusterInfraActionStateSucceeded),
			string(cluster.ClusterInfraActionStateCompleted),
			string(cluster.ClusterInfraActionStateFailed),
		},
	})

	summary := fmt.Sprintf("Modify %s node volume detail of the cluster[%s] failed", nodeType, clusterId)
	if err != nil {
		return diag.Diagnostics{{
			Severity: diag.Error,
			Summary:  summary,
			Detail:   err.Error(),
		}}
	}

	if infraActionResp.InfraActionState == string(cluster.ClusterInfraActionStateFailed) {
		return diag.Diagnostics{{
			Severity: diag.Error,
			Summary:  summary,
			Detail:   infraActionResp.ErrMsg,
		}}
	}

	return warnings
}

func handleCoordinatorNodeConfigsChange(ctx context.Context, d *schema.ResourceData, clusterAPI cluster.IClusterAPI, clusterId string) diag.Diagnostics {
	configMap := d.Get("coordinator_node_configs").(map[string]interface{})
	configs := make(map[string]string, 0)
	for k, v := range configMap {
		configs[k] = v.(string)
	}

	warnDiag := UpsertClusterConfig(ctx, clusterAPI, &cluster.UpsertClusterConfigReq{
		ClusterID:  clusterId,
		ConfigType: cluster.CustomConfigTypeFE,
		Configs:    configs,
	})
	if warnDiag != nil {
		return warnDiag
	}

	return nil
}

func handleDefaultWarehouseChange(ctx context.Context, d *schema.ResourceData, clusterAPI cluster.IClusterAPI, clusterId string, multiAz bool, customAmiChanged bool) diag.Diagnostics {
	if !d.HasChange("default_warehouse") && !customAmiChanged {
		return nil
	}

	whExternalInfoMap := d.Get("warehouse_external_info").(map[string]interface{})

	dOld, dNew := d.GetChange("default_warehouse")
	oldWh := dOld.([]interface{})[0].(map[string]interface{})
	newWh := dNew.([]interface{})[0].(map[string]interface{})
	whExternalInfoStr := whExternalInfoMap[DEFAULT_WAREHOUSE_NAME].(string)
	whExternalInfo := &cluster.WarehouseExternalInfo{}
	json.Unmarshal([]byte(whExternalInfoStr), whExternalInfo)

	// The result may hold storage warnings only; the caller checks HasError.
	return updateWarehouse(ctx, &UpdateWarehouseReq{
		d:                d,
		clusterAPI:       clusterAPI,
		clusterId:        clusterId,
		oldParamMap:      oldWh,
		newParamMap:      newWh,
		whExternalInfo:   whExternalInfo,
		customAmiChanged: customAmiChanged,
	}, multiAz)
}

func handleWarehousesChange(ctx context.Context, d *schema.ResourceData, clusterAPI cluster.IClusterAPI, clusterId string, multiAz bool, customAmiChanged bool) diag.Diagnostics {
	if !d.HasChange("warehouse") && !customAmiChanged {
		return nil
	}

	o, n := d.GetChange("warehouse")
	old := o.([]interface{})
	newV := n.([]interface{})
	whExternalInfoMap := d.Get("warehouse_external_info").(map[string]interface{})

	oldWhMap := make(map[string]map[string]interface{})
	for _, v := range old {
		whMap := v.(map[string]interface{})
		oldWhMap[whMap["name"].(string)] = whMap
	}

	// Storage warnings are collected; only an error stops the remaining warehouses.
	var diags diag.Diagnostics
	for _, v := range newV {
		newWh := v.(map[string]interface{})
		whName := newWh["name"].(string)
		if oldWh, ok := oldWhMap[whName]; ok {
			whExternalInfoStr := whExternalInfoMap[whName].(string)
			whExternalInfo := &cluster.WarehouseExternalInfo{}
			json.Unmarshal([]byte(whExternalInfoStr), whExternalInfo)

			whDiags := updateWarehouse(ctx, &UpdateWarehouseReq{
				d:                d,
				clusterAPI:       clusterAPI,
				clusterId:        clusterId,
				oldParamMap:      oldWh,
				newParamMap:      newWh,
				whExternalInfo:   whExternalInfo,
				customAmiChanged: customAmiChanged,
			}, multiAz)
			if whDiags.HasError() {
				return whDiags
			}
			diags = append(diags, whDiags...)
		}
	}

	return diags
}

func handleScaleOutWarehouses(ctx context.Context, d *schema.ResourceData, clusterAPI cluster.IClusterAPI, clusterId string) diag.Diagnostics {
	return handleScaleWarehouses(ctx, d, clusterAPI, clusterId, true)
}

func handleScaleInWarehouses(ctx context.Context, d *schema.ResourceData, clusterAPI cluster.IClusterAPI, clusterId string) diag.Diagnostics {
	return handleScaleWarehouses(ctx, d, clusterAPI, clusterId, false)
}

// handleScaleWarehouses resizes warehouses whose compute_node_count changed in
// the isScaleOut direction. A change left to an active autoscaler is recorded in
// state without resizing, and reported as a warning in the returned diagnostics.
func handleScaleWarehouses(ctx context.Context, d *schema.ResourceData, clusterAPI cluster.IClusterAPI, clusterId string, isScaleOut bool) diag.Diagnostics {
	if !d.HasChange("warehouse") && !d.HasChange("default_warehouse") {
		return nil
	}

	var diags diag.Diagnostics

	whExternalInfoMap := d.Get("warehouse_external_info").(map[string]interface{})

	if d.HasChange("warehouse") {
		o, n := d.GetChange("warehouse")
		old := o.([]interface{})
		newV := n.([]interface{})
		oldWhMap := make(map[string]map[string]interface{})
		for _, v := range old {
			whMap := v.(map[string]interface{})
			oldWhMap[whMap["name"].(string)] = whMap
		}

		for _, v := range newV {
			newWh := v.(map[string]interface{})
			whName := newWh["name"].(string)
			oldWh, ok := oldWhMap[whName]
			if !ok {
				continue
			}
			// Skip when ChangeWarehouseDistribution already moved the count:
			// cross-policy honors the caller's NodeCount, and same-policy
			// multi_az with a different AZ count (2↔3) auto-recomputes total
			// as perAZ × len(newAZs). Same-AZ-count membership swap leaves
			// count unchanged on backend, so ScaleWarehouseNum must still run
			// to apply any caller-requested count change.
			if placementOf(oldWh).changeSetsNodeCount(placementOf(newWh)) {
				continue
			}
			whExternalInfoStr := whExternalInfoMap[whName].(string)
			whExternalInfo := &cluster.WarehouseExternalInfo{}
			json.Unmarshal([]byte(whExternalInfoStr), whExternalInfo)
			oldCnt := oldWh["compute_node_count"].(int)
			newCnt := newWh["compute_node_count"].(int)
			if (isScaleOut && newCnt > oldCnt) || (!isScaleOut && newCnt < oldCnt) {
				if autoScalingOwnsNodeCount(oldWh, newWh) {
					diags = append(diags, autoScalingSkippedScaleWarning(whName, newCnt))
					continue
				}
				if err := scaleWarehouseNum(ctx, clusterAPI, clusterId, whExternalInfo.Id, int32(newCnt)); err != nil {
					return diag.FromErr(err)
				}
			}
		}
	}

	if d.HasChange("default_warehouse") {
		defaultOld, defaultNew := d.GetChange("default_warehouse")
		defaultOldWh := defaultOld.([]interface{})[0].(map[string]interface{})
		defaultNewWh := defaultNew.([]interface{})[0].(map[string]interface{})

		// Same skip rule as extra warehouses: skip only when
		// ChangeWarehouseDistribution moved the count (cross-policy or
		// multi_az AZ-count change). Same-AZ-count membership swap falls
		// through to ScaleWarehouseNum so caller-requested count changes
		// are not silently dropped.
		if placementOf(defaultOldWh).changeSetsNodeCount(placementOf(defaultNewWh)) {
			return diags
		}

		defaultWhExternalInfoStr := whExternalInfoMap[DEFAULT_WAREHOUSE_NAME].(string)
		defaultWhExternalInfo := &cluster.WarehouseExternalInfo{}
		json.Unmarshal([]byte(defaultWhExternalInfoStr), defaultWhExternalInfo)

		defaultOldCnt := defaultOldWh["compute_node_count"].(int)
		defaultNewCnt := defaultNewWh["compute_node_count"].(int)
		if (isScaleOut && defaultNewCnt > defaultOldCnt) || (!isScaleOut && defaultNewCnt < defaultOldCnt) {
			if autoScalingOwnsNodeCount(defaultOldWh, defaultNewWh) {
				return append(diags, autoScalingSkippedScaleWarning(DEFAULT_WAREHOUSE_NAME, defaultNewCnt))
			}
			if err := scaleWarehouseNum(ctx, clusterAPI, clusterId, defaultWhExternalInfo.Id, int32(defaultNewCnt)); err != nil {
				return diag.FromErr(err)
			}
		}
	}

	return diags
}

func scaleWarehouseNum(ctx context.Context, clusterAPI cluster.IClusterAPI, clusterId, warehouseId string, vmNum int32) error {
	resp, err := clusterAPI.ScaleWarehouseNum(ctx, &cluster.ScaleWarehouseNumReq{
		WarehouseId: warehouseId,
		VmNum:       vmNum,
	})
	if err != nil {
		return fmt.Errorf("failed to scale warehouse number, clusterId:%s warehouseId:%s, errMsg:%s", clusterId, warehouseId, err)
	}

	stateResp, err := WaitClusterStateChangeComplete(ctx, &waitStateReq{
		clusterAPI: clusterAPI,
		actionID:   resp.ActionID,
		clusterID:  clusterId,
		timeout:    common.DeployOrScaleClusterTimeout,
		pendingStates: []string{
			string(cluster.ClusterStateRunning),
			string(cluster.ClusterStateScaling)},
		targetStates: []string{string(cluster.ClusterStateRunning), string(cluster.ClusterStateAbnormal)},
	})
	if err != nil {
		return fmt.Errorf("waiting for cluster (%s) running: %s", clusterId, err)
	}

	if stateResp.ClusterState == string(cluster.ClusterStateAbnormal) {
		return abnormalErr(clusterId, "scaling warehouse compute nodes", stateResp.AbnormalReason)
	}
	return nil
}

func handleResumeWarehouses(ctx context.Context, d *schema.ResourceData, clusterAPI cluster.IClusterAPI, clusterId string) diag.Diagnostics {
	if !d.HasChange("warehouse") {
		return nil
	}

	o, n := d.GetChange("warehouse")
	old := o.([]interface{})
	newV := n.([]interface{})

	oldWhMap := make(map[string]map[string]interface{})
	for _, v := range old {
		whMap := v.(map[string]interface{})
		oldWhMap[whMap["name"].(string)] = whMap
	}

	whExternalInfoMap := d.Get("warehouse_external_info").(map[string]interface{})

	for _, v := range newV {
		newWh := v.(map[string]interface{})
		whName := newWh["name"].(string)

		oldWh, ok := oldWhMap[whName]
		if !ok {
			continue
		}
		whExternalInfoStr := whExternalInfoMap[whName].(string)
		whExternalInfo := &cluster.WarehouseExternalInfo{}
		json.Unmarshal([]byte(whExternalInfoStr), whExternalInfo)

		if whExternalInfo.IsDefaultWarehouse {
			continue
		}

		expectedStateChanged := oldWh["expected_state"].(string) != newWh["expected_state"].(string)
		if expectedStateChanged && newWh["expected_state"].(string) == string(cluster.ClusterStateRunning) {
			diags := resumeWarehouse(ctx, clusterAPI, clusterId, whExternalInfo.Id, whName)
			if diags != nil {
				return diags
			}
		}
	}

	return nil
}

func handleSuspendWarehouses(ctx context.Context, d *schema.ResourceData, clusterAPI cluster.IClusterAPI, clusterId string) diag.Diagnostics {
	if !d.HasChange("warehouse") {
		return nil
	}

	o, n := d.GetChange("warehouse")
	old := o.([]interface{})
	newV := n.([]interface{})

	oldWhMap := make(map[string]map[string]interface{})
	for _, v := range old {
		whMap := v.(map[string]interface{})
		oldWhMap[whMap["name"].(string)] = whMap
	}

	whExternalInfoMap := d.Get("warehouse_external_info").(map[string]interface{})

	for _, v := range newV {
		newWh := v.(map[string]interface{})
		whName := newWh["name"].(string)

		oldWh, ok := oldWhMap[whName]
		if !ok {
			continue
		}
		whExternalInfoStr := whExternalInfoMap[whName].(string)
		whExternalInfo := &cluster.WarehouseExternalInfo{}
		json.Unmarshal([]byte(whExternalInfoStr), whExternalInfo)

		if whExternalInfo.IsDefaultWarehouse {
			continue
		}

		expectedStateChanged := oldWh["expected_state"].(string) != newWh["expected_state"].(string)
		if expectedStateChanged && newWh["expected_state"].(string) == string(cluster.ClusterStateSuspended) {
			diags := suspendWarehouse(ctx, clusterAPI, clusterId, whExternalInfo.Id, whName)
			if diags != nil {
				return diags
			}
		}
	}

	return nil
}

func handleDeleteWarehouses(ctx context.Context, d *schema.ResourceData, clusterAPI cluster.IClusterAPI, clusterId string) diag.Diagnostics {
	if !d.HasChange("warehouse") {
		return nil
	}

	o, n := d.GetChange("warehouse")
	old := o.([]interface{})
	newV := n.([]interface{})
	whExternalInfoMap := d.Get("warehouse_external_info").(map[string]interface{})

	newWhMap := make(map[string]map[string]interface{})
	for _, v := range newV {
		whMap := v.(map[string]interface{})
		newWhMap[whMap["name"].(string)] = whMap
	}

	for _, v := range old {
		oldWh := v.(map[string]interface{})
		whName := oldWh["name"].(string)
		if _, ok := newWhMap[whName]; ok {
			continue
		}
		whExternalInfoStr := whExternalInfoMap[whName].(string)
		whExternalInfo := &cluster.WarehouseExternalInfo{}
		json.Unmarshal([]byte(whExternalInfoStr), whExternalInfo)

		diags := deleteWarehouse(ctx, clusterAPI, clusterId, whExternalInfo.Id)
		if diags != nil {
			return diags
		}
	}

	return nil
}

func handleCreateWarehouses(ctx context.Context, d *schema.ResourceData, clusterAPI cluster.IClusterAPI, clusterId string) diag.Diagnostics {
	if !d.HasChange("warehouse") {
		return nil
	}

	o, n := d.GetChange("warehouse")
	old := o.([]interface{})
	newV := n.([]interface{})

	oldWhMap := make(map[string]map[string]interface{})
	for _, v := range old {
		whMap := v.(map[string]interface{})
		oldWhMap[whMap["name"].(string)] = whMap
	}

	// Storage warnings are collected; only an error stops the remaining warehouses.
	var diags diag.Diagnostics
	for _, v := range newV {
		newWh := v.(map[string]interface{})
		whName := newWh["name"].(string)
		if _, ok := oldWhMap[whName]; ok {
			continue
		}
		whDiags := createWarehouse(ctx, clusterAPI, clusterId, newWh)
		if whDiags.HasError() {
			return whDiags
		}
		diags = append(diags, whDiags...)
	}

	return diags
}

func handleRangerConfigIDChange(ctx context.Context, d *schema.ResourceData, clusterAPI cluster.IClusterAPI, clusterId string) diag.Diagnostics {
	rangerConfigID := d.Get("ranger_config_id").(string)
	var warningDiag diag.Diagnostics
	if rangerConfigID == "" {
		warningDiag = ClearRangerV2(ctx, clusterAPI, clusterId)
	} else {
		warningDiag = ApplyRangerV2(ctx, clusterAPI, clusterId, rangerConfigID)
	}
	if warningDiag != nil {
		return warningDiag
	}
	return nil
}

func handleFECustomAmiChange(ctx context.Context, d *schema.ResourceData, clusterAPI cluster.IClusterAPI, clusterId string) diag.Diagnostics {
	o, _ := d.GetChange("custom_ami")
	if len(o.([]interface{})) == 0 {
		return diag.FromErr(errors.New("custom ami can only be specified when creating cluster"))
	}

	if d.HasChange("custom_ami.0.os") && !d.IsNewResource() {
		oOs, nOs := d.GetChange("custom_ami.0.os")
		if len(oOs.(string)) > 0 && oOs.(string) != nOs.(string) {
			return diag.FromErr(errors.New("custom ami os can not be changed"))
		}
	}

	if !d.HasChange("custom_ami.0.ami") || d.IsNewResource() {
		return nil
	}

	_, nAmi := d.GetChange("custom_ami.0.ami")
	_, nOs := d.GetChange("custom_ami.0.os")

	clusterResp, err := clusterAPI.Get(ctx, &cluster.GetReq{ClusterID: clusterId})
	if err != nil {
		return diag.FromErr(err)
	}

	if !isAllRunning(clusterResp.Cluster) {
		return diag.FromErr(errors.New("custom ami can only be upgraded when the cluster and all warehouse states are running"))
	}

	if err := upgradeAMI(ctx, clusterAPI, &cluster.UpgradeAMIReq{
		ClusterId:  clusterId,
		Os:         nOs.(string),
		Ami:        nAmi.(string),
		ModuleType: cluster.ClusterModuleTypeFE,
	}); err != nil {
		return diag.FromErr(err)
	}

	return nil
}

func handleWarehouseScaleUpAndUpgradeAMI(ctx context.Context, d *schema.ResourceData, clusterAPI cluster.IClusterAPI, clusterId, warehouseId, vmCate string) error {
	_, nAmi := d.GetChange("custom_ami.0.ami")
	_, nOs := d.GetChange("custom_ami.0.os")

	resp, err := clusterAPI.ScaleUpWarehouseAndUpgradeAMI(ctx, &cluster.ScaleUpWarehouseAndUpgradeAMIReq{
		RequestId:   uuid.NewString(),
		ClusterId:   clusterId,
		WarehouseId: warehouseId,
		VmCategory:  vmCate,
		Ami:         nAmi.(string),
		Os:          nOs.(string),
	})
	if err != nil {
		return fmt.Errorf("failed to scale up warehouse and upgrade AMI, clusterId:%s warehouseId:%s, errMsg:%s", clusterId, warehouseId, err)
	}

	stateResp, err := WaitClusterStateChangeComplete(ctx, &waitStateReq{
		clusterAPI: clusterAPI,
		actionID:   resp.ActionId,
		clusterID:  clusterId,
		timeout:    common.DeployOrScaleClusterTimeout,
		pendingStates: []string{
			string(cluster.ClusterStateRunning),
			string(cluster.ClusterStateScaling)},
		targetStates: []string{string(cluster.ClusterStateRunning), string(cluster.ClusterStateAbnormal)},
	})
	if err != nil {
		return fmt.Errorf("waiting for cluster (%s) running: %s", clusterId, err)
	}

	if stateResp.ClusterState == string(cluster.ClusterStateAbnormal) {
		return abnormalErr(clusterId, "scaling up warehouse nodes and upgrading the AMI", stateResp.AbnormalReason)
	}

	return nil
}

func toStringSlice(v interface{}) []string {
	if v == nil {
		return nil
	}
	raw, ok := v.([]interface{})
	if !ok {
		return nil
	}
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		if s, ok := item.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

// equalAsSet reports whether a and b contain the same elements regardless of order.
// specified_azs is order-insensitive semantically (cngroups are derived per-AZ),
// but the schema is TypeList; treat list-reorder as no diff.
func equalAsSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	seen := make(map[string]struct{}, len(a))
	for _, s := range a {
		seen[s] = struct{}{}
	}
	for _, s := range b {
		if _, ok := seen[s]; !ok {
			return false
		}
		delete(seen, s) // a repeated AZ is not the same set
	}
	return true
}

// suppressSpecifiedAZsDiff suppresses plan diffs caused purely by reordering
// specified_azs. Terraform invokes this for both the count key (".#") and each
// element index. A reorder never changes the count, so the count key is decided
// on its own old/new values; for element keys we resolve the parent list and
// compare as sets.
//
// The count check matters when specified_azs is removed from the config: the new
// side of GetChange then falls back to the state value, so the set comparison
// alone would keep the old AZs in the plan.
func suppressSpecifiedAZsDiff(k, old, new string, d *schema.ResourceData) bool {
	lastDot := strings.LastIndex(k, ".")
	if lastDot < 0 {
		return false
	}
	parent := k[:lastDot]
	if !strings.HasSuffix(parent, ".specified_azs") {
		return false
	}
	if strings.HasSuffix(k, ".#") {
		return old == new
	}
	oldList, newList := d.GetChange(parent)
	return equalAsSet(toStringSlice(oldList), toStringSlice(newList))
}

func configArrowFlight(ctx context.Context, clusterAPI cluster.IClusterAPI, req *cluster.SetClusterArrowFlightReq) diag.Diagnostics {
	summary := "Failed to config arrow flight."

	resp, err := clusterAPI.SetClusterArrowFlight(ctx, req)
	if err != nil {
		return diag.Diagnostics{
			diag.Diagnostic{
				Severity: diag.Error,
				Summary:  summary,
				Detail:   err.Error(),
			},
		}
	}

	log.Printf("[DEBUG] configArrowFlight, req:%v resp:%+v", req, resp)

	infraActionResp, err := WaitClusterInfraActionStateChangeComplete(ctx, &waitStateReq{
		clusterAPI: clusterAPI,
		clusterID:  req.ClusterId,
		actionID:   resp.ActionID,
		timeout:    30 * time.Minute,
		pendingStates: []string{
			string(cluster.ClusterInfraActionStatePending),
			string(cluster.ClusterInfraActionStateOngoing),
		},
		targetStates: []string{
			string(cluster.ClusterInfraActionStateSucceeded),
			string(cluster.ClusterInfraActionStateCompleted),
			string(cluster.ClusterInfraActionStateFailed),
		},
	})

	if err != nil {
		return diag.Diagnostics{
			diag.Diagnostic{
				Severity: diag.Error,
				Summary:  summary,
				Detail:   err.Error(),
			},
		}
	}

	if infraActionResp.InfraActionState == string(cluster.ClusterInfraActionStateFailed) {
		return diag.Diagnostics{
			diag.Diagnostic{
				Severity: diag.Error,
				Summary:  summary,
				Detail:   infraActionResp.ErrMsg,
			},
		}
	}

	return nil
}

// reconcileAuditLoaderPlugin ensures the actual plugin state matches the desired state
// Returns the actual installed state (true if installed, false if not)
func reconcileAuditLoaderPlugin(ctx context.Context, clusterAPI cluster.IClusterAPI, clusterId string, desiredEnabled bool, clusterState string) (bool, error) {
	// Only operate when cluster is in Running state
	if clusterState != string(cluster.ClusterStateRunning) {
		log.Printf("[DEBUG] Cluster %s not in Running state (%s), skipping audit loader plugin reconciliation", clusterId, clusterState)
		return false, nil
	}

	// Check current installation status
	checkResp, err := clusterAPI.CheckAuditLoaderPlugin(ctx, &cluster.CheckAuditLoaderPluginReq{
		ClusterID: clusterId,
	})
	if err != nil {
		return false, fmt.Errorf("failed to check audit loader plugin status for cluster %s: %w", clusterId, err)
	}

	actualInstalled := checkResp.Installed
	log.Printf("[DEBUG] Audit loader plugin for cluster %s: desired=%t, actual=%t", clusterId, desiredEnabled, actualInstalled)

	// If already in desired state, nothing to do
	if actualInstalled == desiredEnabled {
		log.Printf("[DEBUG] Audit loader plugin already in desired state for cluster %s", clusterId)
		return actualInstalled, nil
	}

	// Reconcile: install or uninstall as needed
	if desiredEnabled && !actualInstalled {
		// Need to install
		log.Printf("[INFO] Installing audit loader plugin for cluster %s", clusterId)
		installResp, err := clusterAPI.InstallAuditLoaderPlugin(ctx, &cluster.InstallAuditLoaderPluginReq{
			ClusterID: clusterId,
		})
		if err != nil {
			return actualInstalled, fmt.Errorf("failed to install audit loader plugin: %w", err)
		}

		log.Printf("[INFO] Audit loader plugin install initiated for cluster %s, action_id: %s", clusterId, installResp.InfraActionID)

		// Wait for installation to complete
		if len(installResp.InfraActionID) > 0 {
			infraActionResp, err := WaitClusterInfraActionStateChangeComplete(ctx, &waitStateReq{
				clusterAPI: clusterAPI,
				clusterID:  clusterId,
				actionID:   installResp.InfraActionID,
				timeout:    30 * time.Minute,
				pendingStates: []string{
					string(cluster.ClusterInfraActionStatePending),
					string(cluster.ClusterInfraActionStateOngoing),
				},
				targetStates: []string{
					string(cluster.ClusterInfraActionStateSucceeded),
					string(cluster.ClusterInfraActionStateCompleted),
					string(cluster.ClusterInfraActionStateFailed),
				},
			})
			if err != nil {
				return actualInstalled, fmt.Errorf("failed to wait for audit loader plugin install: %w", err)
			}
			if infraActionResp.InfraActionState == string(cluster.ClusterInfraActionStateFailed) {
				return actualInstalled, fmt.Errorf("audit loader plugin install failed: %s", infraActionResp.ErrMsg)
			}
		}

		log.Printf("[INFO] Audit loader plugin successfully installed for cluster %s", clusterId)
		return true, nil

	} else if !desiredEnabled && actualInstalled {
		// Need to uninstall
		log.Printf("[INFO] Uninstalling audit loader plugin for cluster %s", clusterId)
		uninstallResp, err := clusterAPI.UninstallAuditLoaderPlugin(ctx, &cluster.UninstallAuditLoaderPluginReq{
			ClusterID: clusterId,
		})
		if err != nil {
			return actualInstalled, fmt.Errorf("failed to uninstall audit loader plugin: %w", err)
		}

		log.Printf("[INFO] Audit loader plugin uninstall initiated for cluster %s, action_id: %s", clusterId, uninstallResp.InfraActionID)

		// Wait for uninstallation to complete
		if len(uninstallResp.InfraActionID) > 0 {
			infraActionResp, err := WaitClusterInfraActionStateChangeComplete(ctx, &waitStateReq{
				clusterAPI: clusterAPI,
				clusterID:  clusterId,
				actionID:   uninstallResp.InfraActionID,
				timeout:    30 * time.Minute,
				pendingStates: []string{
					string(cluster.ClusterInfraActionStatePending),
					string(cluster.ClusterInfraActionStateOngoing),
				},
				targetStates: []string{
					string(cluster.ClusterInfraActionStateSucceeded),
					string(cluster.ClusterInfraActionStateCompleted),
					string(cluster.ClusterInfraActionStateFailed),
				},
			})
			if err != nil {
				return actualInstalled, fmt.Errorf("failed to wait for audit loader plugin uninstall: %w", err)
			}
			if infraActionResp.InfraActionState == string(cluster.ClusterInfraActionStateFailed) {
				return actualInstalled, fmt.Errorf("audit loader plugin uninstall failed: %s", infraActionResp.ErrMsg)
			}
		}

		log.Printf("[INFO] Audit loader plugin successfully uninstalled for cluster %s", clusterId)
		return false, nil
	}

	return actualInstalled, nil
}

// volumeAutoscalingSupported reports whether the control plane accepts
// SetVolumeAutoScalingConfig for clusters on csp. Azure rejects it ("it is not
// allowed to set storage autoscaling on azure for now",
// cluster_svc_volume_autoscaling.go); reads still work there and return no
// configs. Drop the azure case once the control plane supports it.
func volumeAutoscalingSupported(csp string) bool {
	return csp != cluster.CSP_AZURE
}

// volumeAutoscalingUnsupportedWarning is returned when the configuration asks
// for coordinator node volume autoscaling on a cloud that does not support it,
// so the request is not dropped silently.
func volumeAutoscalingUnsupportedWarning(csp string) diag.Diagnostic {
	return diag.Diagnostic{
		Severity: diag.Warning,
		Summary:  fmt.Sprintf("coordinator_node_volume_autoscaling is not supported on %s", csp),
		Detail: fmt.Sprintf("Coordinator node volume autoscaling cannot be enabled on %s yet, so "+
			"coordinator_node_volume_autoscaling.enable = true was not applied. Set it to false "+
			"or remove the block to silence this warning.", csp),
	}
}

func getVolumeAutoscalingFromYaml(yamlConfig map[string]interface{}) (*cluster.VolumeAutoScalingConfig, error) {
	autoscalingConfig := &cluster.VolumeAutoScalingConfig{}
	if enable, ok := yamlConfig["enable"]; ok {
		autoscalingConfig.Enable = enable.(bool)
	}
	if triggerExpansionPercentage, ok := yamlConfig["trigger_expansion_percentage"]; ok {
		autoscalingConfig.TriggerExpansionPercentage = uint32(triggerExpansionPercentage.(int))
	}
	if expansionStepPerNode, ok := yamlConfig["expansion_step_per_node"]; ok {
		autoscalingConfig.ExpansionStepPerNode = uint32(expansionStepPerNode.(int))
	}
	if expansionPercentagePerNode, ok := yamlConfig["expansion_percentage_per_node"]; ok {
		autoscalingConfig.ExpansionPercentagePerNode = uint32(expansionPercentagePerNode.(int))
	}
	if maxSizePerNode, ok := yamlConfig["max_size_per_node"]; ok {
		autoscalingConfig.MaxSizePerNode = uint32(maxSizePerNode.(int))
	}

	if autoscalingConfig.ExpansionPercentagePerNode != 0 && autoscalingConfig.ExpansionStepPerNode != 0 {
		return nil, errors.New("cannot set both expansion_percentage_per_node and expansion_step_per_node")
	} else if autoscalingConfig.ExpansionPercentagePerNode == 0 && autoscalingConfig.ExpansionStepPerNode == 0 {
		return nil, errors.New("you must set one of expansion_percentage_per_node and expansion_step_per_node")
	}

	return autoscalingConfig, nil
}

// abnormalErr builds the error for "the operation finished with the cluster in Abnormal".
//
// It exists because AbnormalReason is not always populated -- an action that fails while the
// backend is still initializing it comes back empty, and the bare errors.New("") this code used
// to return renders as terraform's "Empty Summary: This is always a bug in the provider and
// should be reported to the provider developers". That message is about the wrong bug entirely:
// it says nothing about the cluster, and it sends whoever reads it hunting in the provider.
//
// Measured on stage 2026-08-05: a coordinator 3 -> 5 scale-out on a freshly converted multi-AZ
// cluster produced exactly that, hiding a backend workspace error; the warehouse scale-out that
// ran next in the same suite produced it again from a different call site. Hence one helper and
// every elastic_v2 wait site routed through it, rather than fixing them one bite at a time.
//
// resource_classic_cluster.go and resource_elastic_cluster.go carry the same bare pattern; they
// are left alone because this feature does not touch those resources.
func abnormalErr(clusterID, operation, abnormalReason string) error {
	if len(abnormalReason) == 0 {
		abnormalReason = "the backend reported no reason; check the cluster's action history"
	}
	return fmt.Errorf("cluster (%s) became abnormal while %s: %s", clusterID, operation, abnormalReason)
}

// setWarehouseAZPlacement fills a warehouse's distribution_policy, specify_az and
// specified_azs into whMap from the backend's view of it.
//
// specify_az is only meaningful for a specify_az warehouse. The backend's
// ChangeWarehouseDistribution keeps SpecifyAZ = specified_azs[0] on a multi_az
// warehouse (sr-cloud-platform central/service/cluster/data_service/warehouse_svc.go), and a config cannot
// declare it there (customizeEl2Diff rejects specify_az with multi_az). Backfilling it
// would leave `specify_az "<az>" -> null` in every plan after a switch to multi_az,
// and the apply never clears it because updateWarehouse ignores specify_az unless the
// policy is specify_az. So a multi_az warehouse reads back with an empty specify_az.
func setWarehouseAZPlacement(whMap map[string]interface{}, networkMultiAz bool, wh *cluster.Warehouse) {
	whMap["specified_azs"] = []string{}
	whMap["specify_az"] = wh.SpecifyAZ
	if !networkMultiAz {
		whMap["distribution_policy"] = ""
		return
	}
	whMap["distribution_policy"] = wh.DistributionPolicyStr
	if wh.DistributionPolicyStr == MULTI_AZ {
		whMap["specified_azs"] = wh.SpecifiedAZs
		whMap["specify_az"] = ""
	}
}

// suppressPinnedPolicyDiff makes an undeclared warehouse distribution_policy mean "whatever
// placement the backend pinned", not "clear it".
//
// A single-AZ -> multi-AZ conversion pins every previously-Unset warehouse to
// SpecifyAZ/<primary az> (the backend's SetWarehousesBEDistributionSpecifyAZTx) without moving
// a single node, and Read backfills that into state. A config that never declared a policy
// reads back as "", so without this the first plan after a conversion is
// `distribution_policy "specify_az" -> null` on every warehouse, and updateWarehouse turns that
// into a ChangeWarehouseDistribution call with an empty policy, which the backend rejects with
// "param distribution_policy is invalid" -- every apply after a successful conversion fails
// until the user hand-copies the pinned values into their config. Measured on stage 2026-08-05:
// it took out 6 of the elastic_v2_az_conversion e2e cases, starting with a plain re-apply of
// the vars that had just succeeded.
//
// CROSSING_AZ is absorbed for the same reason: creating a cluster on a multi-AZ network with no
// declared policy makes the backend default the warehouse to CrossingAZ, which Read backfills
// into state. The next plan is then `distribution_policy "crossing_az" -> null` and the apply
// fails with the same empty-policy ChangeWarehouseDistribution call. Observed on sandbox
// 2026-10-16 on default_warehouse right after a multi-AZ create.
//
// MULTI_AZ is not absorbed: it never reaches state without a config asking for it, so an
// emptied policy there is a real user-requested change and must still reach the backend.
//
// A block that sets deployment_mode has declared its placement, and its distribution_policy is
// really being removed.
func suppressPinnedPolicyDiff(k, old, new string, d *schema.ResourceData) bool {
	if declaresDeploymentMode(strings.TrimSuffix(k, "distribution_policy"), d) {
		return false
	}
	return new == "" && (old == SPECIFY_AZ || old == CROSSING_AZ)
}

// suppressPinnedSpecifyAzDiff does the same for specify_az, but only while its sibling
// distribution_policy is itself being suppressed. Two reasons it has to be conditional:
// ChangeWarehouseDistribution takes the pair, and updateWarehouse's
// placement comparison includes specify_az whenever the policy is SPECIFY_AZ -- so
// absorbing the policy alone would still diff on the AZ and re-issue the rejected call. And
// suppressing specify_az unconditionally would break a legitimate switch to MULTI_AZ (config
// clears specify_az; a suppressed diff would leave the old AZ in place and trip
// customizeEl2Diff's "specify_az must be empty when distribution_policy is multi_az").
//
// Resolving the sibling from the flattened key mirrors suppressSpecifiedAZsDiff. What it reads
// is the sibling's EFFECTIVE value, after suppressPinnedPolicyDiff has already run on it:
// terraform walks a block's attributes in sorted key order, so distribution_policy is resolved
// before specify_az, and by this point a suppressed policy reads back as the pinned SPECIFY_AZ
// rather than as the config's "" (verified against a converted stage cluster 2026-08-05 --
// GetChange reports new == "specify_az" here, not ""). So the condition is simply "the policy
// this warehouse ends up with is the pin": a config declaring some other policy reads back as
// that policy and its specify_az is left to diff normally.
func suppressPinnedSpecifyAzDiff(k, old, new string, d *schema.ResourceData) bool {
	if new != "" || old == "" {
		return false
	}
	policyKey := strings.TrimSuffix(k, "specify_az")
	if policyKey == k || declaresDeploymentMode(policyKey, d) {
		return false
	}
	policyKey += "distribution_policy"
	policy, _ := d.Get(policyKey).(string)
	return policy == SPECIFY_AZ
}
