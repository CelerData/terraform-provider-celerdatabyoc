package celerdatabyoc

import (
	"context"
	"crypto/md5"
	"fmt"
	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/customdiff"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/validation"
	"log"
	"terraform-provider-celerdatabyoc/celerdata-sdk/client"
	"terraform-provider-celerdatabyoc/celerdata-sdk/service/cluster"
	"terraform-provider-celerdatabyoc/common"
)

func resourceClusterUser() *schema.Resource {
	legacy := []string{"cluster_id", "login_user", "login_password"}
	connection := connectionSchema(false)
	connection.ConflictsWith = legacy
	connection.ExactlyOneOf = []string{"db_connection", "login_user"}
	return &schema.Resource{
		CreateContext: createDatabaseUser,
		ReadContext:   queryDatabaseUser,
		UpdateContext: updateDatabaseUser,
		DeleteContext: deleteDatabaseUser,
		CustomizeDiff: customdiff.All(forceNewOnConnectionCluster("cluster_id")),
		Schema: map[string]*schema.Schema{
			"db_connection": connection,
			"cluster_id": {
				Description:   "Deprecated: use db_connection. Changing it forces a new resource.",
				Type:          schema.TypeString,
				Optional:      true,
				ValidateFunc:  validation.StringIsNotEmpty,
				ConflictsWith: []string{"db_connection"},
				RequiredWith:  []string{"login_user", "login_password"},
			},
			"login_user": {
				Description:   "Deprecated: use db_connection. User who has the authority to create new users",
				Type:          schema.TypeString,
				Optional:      true,
				ValidateFunc:  validation.StringIsNotEmpty,
				ConflictsWith: []string{"db_connection"},
				RequiredWith:  []string{"cluster_id", "login_password"},
				ExactlyOneOf:  []string{"db_connection", "login_user"},
			},
			"login_password": {
				Description:   "Deprecated: use db_connection.",
				Type:          schema.TypeString,
				Optional:      true,
				Sensitive:     true,
				ValidateFunc:  validation.StringIsNotEmpty,
				ConflictsWith: []string{"db_connection"},
				RequiredWith:  []string{"cluster_id", "login_user"},
			},
			"user_name": {
				Description:  "The user to be created",
				Type:         schema.TypeString,
				Required:     true,
				ForceNew:     true,
				ValidateFunc: validation.StringIsNotEmpty,
			},
			"user_password": {
				Type:             schema.TypeString,
				Required:         true,
				Sensitive:        true,
				ValidateDiagFunc: common.ValidatePassword(),
			},
		},
		Importer: &schema.ResourceImporter{
			StateContext: schema.ImportStatePassthroughContext,
		},
	}
}

func setToStrings(v interface{}) []string {
	set, ok := v.(*schema.Set)
	if !ok || set == nil {
		return []string{}
	}
	result := make([]string, 0, set.Len())
	for _, item := range set.List() {
		result = append(result, item.(string))
	}
	return result
}

// requireConnection resolves the connection for a write, which cannot proceed without one.
func requireConnection(d *schema.ResourceData) (*dbConnection, diag.Diagnostics) {
	conn, ok, err := resolveConnection(d)
	if err != nil {
		return nil, diag.FromErr(err)
	}
	if !ok {
		return nil, diag.Errorf("db_connection is required: set db_connection (cluster_id, login_user, login_password)")
	}
	return conn, nil
}

// requireRunningCluster fails unless the cluster exists and is running.
func requireRunningCluster(ctx context.Context, clusterApi cluster.IClusterAPI, clusterId string) diag.Diagnostics {
	resp, err := clusterApi.Get(ctx, &cluster.GetReq{ClusterID: clusterId})
	if err != nil {
		return genErrorDiag(clusterId, err)
	}
	if diagnostics, hasDiag := checkIsClusterExist(resp.Cluster, clusterId); hasDiag {
		return diagnostics
	}
	if diagnostics, hasDiag := checkClusterIsRunning(resp.Cluster, nil, true); hasDiag {
		return diagnostics
	}
	return nil
}

// skipRefresh reports why a Read keeps the current state instead of refreshing it.
func skipRefresh(summary, detail string) diag.Diagnostics {
	return diag.Diagnostics{{Severity: diag.Warning, Summary: summary, Detail: detail}}
}

func queryDatabaseUser(ctx context.Context, data *schema.ResourceData, i interface{}) diag.Diagnostics {
	userName := data.Get("user_name").(string)
	conn, ok, err := resolveConnection(data)
	if err != nil {
		return diag.FromErr(err)
	}
	if !ok {
		return skipRefresh("database user not refreshed",
			fmt.Sprintf("no connection is configured for user %s yet; add db_connection to the configuration to refresh it", userName))
	}

	clusterApi := databaseAPI(i)
	resp, err := clusterApi.Get(ctx, &cluster.GetReq{ClusterID: conn.ClusterID})
	if err != nil {
		return genErrorDiag(conn.ClusterID, err)
	}

	clusterInfo := resp.Cluster
	if clusterInfo == nil || clusterInfo.ClusterState == cluster.ClusterStateReleased {
		data.SetId("")
		return diag.Diagnostics{}
	}

	if diagnostics, hasDiag := checkClusterIsRunning(clusterInfo, nil, false); hasDiag {
		return diagnostics
	}

	checkDatabaseUserResp, err := clusterApi.CheckDatabaseUser(ctx, &cluster.CheckDatabaseUserReq{
		ClusterId:     conn.ClusterID,
		UserInfo:      cluster.DatabaseUserInfo{UserName: userName},
		LoginUserInfo: conn.loginInfo(),
	})
	if err != nil {
		if isAuthError(err) {
			return skipRefresh("database user not refreshed",
				fmt.Sprintf("login %s was rejected (%s); update db_connection.login_password to refresh user %s", conn.LoginUser, err.Error(), userName))
		}
		log.Printf("[ERROR] check database user error:%s", err.Error())
		return diag.Errorf("Failed to query user %s info. errMsg:%s", userName, err.Error())
	}

	if !checkDatabaseUserResp.Exist {
		data.SetId("")
		return diag.Diagnostics{}
	}
	data.SetId(genDatabaseUserId(conn.ClusterID, userName))
	return diag.Diagnostics{}
}

func createDatabaseUser(ctx context.Context, data *schema.ResourceData, i interface{}) diag.Diagnostics {
	conn, diags := requireConnection(data)
	if diags != nil {
		return diags
	}
	clusterApi := databaseAPI(i)
	if diags := requireRunningCluster(ctx, clusterApi, conn.ClusterID); diags != nil {
		return diags
	}

	userName := data.Get("user_name").(string)
	_, err := clusterApi.CreateDatabaseUser(ctx, &cluster.CreateDatabaseUserReq{
		ClusterId: conn.ClusterID,
		NewUserInfo: cluster.DatabaseUserInfo{
			UserName: userName,
			Password: data.Get("user_password").(string),
		},
		LoginUserInfo: conn.loginInfo(),
	})
	if err != nil {
		log.Printf("[ERROR] create database user %s error:%s", userName, err.Error())
		return diag.Errorf("Failed to create database user %s errMsg:%s", userName, err.Error())
	}
	data.SetId(genDatabaseUserId(conn.ClusterID, userName))
	return diag.Diagnostics{}
}

func checkClusterIsRunning(clusterInfo *cluster.Cluster, diagnostics diag.Diagnostics, needRunning bool) (diag.Diagnostics, bool) {
	if clusterInfo.ClusterState != cluster.ClusterStateRunning {

		severity := diag.Warning
		if needRunning {
			severity = diag.Error
		}

		diagnostics = append(diagnostics, diag.Diagnostic{
			Severity: severity,
			Summary:  "cluster not in \"running\" state",
			Detail: fmt.Sprintf("cluster[%s] not in \"running\" state, "+
				"database operations require cluster to be in \"running\" state",
				clusterInfo.ClusterName),
		})
		return diagnostics, true
	}
	return nil, false
}

func genErrorDiag(clusterId string, err error) diag.Diagnostics {
	log.Printf("[ERROR] get cluster, error:%s", err.Error())
	return diag.FromErr(err)
}

func checkIsClusterExist(clusterInfo *cluster.Cluster, clusterId string) (diag.Diagnostics, bool) {
	var diagnostics diag.Diagnostics
	if clusterInfo == nil || clusterInfo.ClusterState == cluster.ClusterStateReleased {
		diagnostics = append(diagnostics, diag.Diagnostic{
			Severity: diag.Error,
			Summary:  "cluster doesn't exist",
			Detail:   fmt.Sprintf("cluster[%s] does not exist", clusterId),
		})
		return diagnostics, true
	}
	return diagnostics, false
}

func genDatabaseUserId(clusterId string, userName string) string {
	key := fmt.Sprintf("%s-%s", clusterId, userName)
	id := fmt.Sprintf("%x", md5.Sum([]byte(key)))
	return id
}

func deleteDatabaseUser(ctx context.Context, data *schema.ResourceData, i interface{}) diag.Diagnostics {
	conn, diags := requireConnection(data)
	if diags != nil {
		return diags
	}
	clusterApi := databaseAPI(i)

	var diagnostics diag.Diagnostics
	resp, err := clusterApi.Get(ctx, &cluster.GetReq{ClusterID: conn.ClusterID})
	if err != nil {
		return genErrorDiag(conn.ClusterID, err)
	}

	clusterInfo := resp.Cluster
	if clusterInfo == nil || clusterInfo.ClusterState == cluster.ClusterStateReleased {
		data.SetId("")
		diagnostics = append(diagnostics, diag.Diagnostic{
			Severity: diag.Warning,
			Summary:  "cluster doesn't exist",
			Detail:   fmt.Sprintf("cluster[%s] does not exist", conn.ClusterID),
		})
		return diagnostics
	}

	diagnostics, hasDiag := checkClusterIsRunning(clusterInfo, diagnostics, false)
	if hasDiag {
		return diagnostics
	}

	userName := data.Get("user_name").(string)
	_, err = clusterApi.DropDatabaseUser(ctx, &cluster.DropDatabaseUserReq{
		ClusterId:     conn.ClusterID,
		UserInfo:      cluster.DatabaseUserInfo{UserName: userName},
		LoginUserInfo: conn.loginInfo(),
	})
	if err != nil {
		log.Printf("[ERROR] drop database user %s error:%s", userName, err.Error())
		return diag.Errorf("Failed to drop database user %s. errMsg:%s", userName, err.Error())
	}
	data.SetId("")
	return diag.Diagnostics{}
}

func updateDatabaseUser(ctx context.Context, data *schema.ResourceData, i interface{}) diag.Diagnostics {
	// A new login alone (password rotation, moving to connection) needs no call.
	if !data.HasChange("user_password") {
		return diag.Diagnostics{}
	}
	conn, diags := requireConnection(data)
	if diags != nil {
		return diags
	}
	clusterApi := databaseAPI(i)
	if diags := requireRunningCluster(ctx, clusterApi, conn.ClusterID); diags != nil {
		return diags
	}

	userName := data.Get("user_name").(string)
	// On failure keep the old password in state so the next plan retries it.
	data.Partial(true)
	_, err := clusterApi.ResetDatabaseUserPassword(ctx, &cluster.ResetDatabaseUserPasswordReq{
		ClusterId: conn.ClusterID,
		UserInfo: cluster.DatabaseUserInfo{
			UserName: userName,
			Password: data.Get("user_password").(string),
		},
		LoginUserInfo: conn.loginInfo(),
	})
	if err != nil {
		log.Printf("[ERROR] Failed to change user %s's password, errMsg:%s", userName, err.Error())
		return diag.Errorf("Failed to change %s's password. errMsg:%s", userName, err.Error())
	}
	data.Partial(false)
	return diag.Diagnostics{}
}

func getApiClient(i interface{}) cluster.IClusterAPI {
	c := i.(*client.CelerdataClient)
	return cluster.NewClustersAPI(c)
}
