package celerdatabyoc

import (
	"context"
	"crypto/md5"
	"fmt"
	"log"
	"terraform-provider-celerdatabyoc/celerdata-sdk/client"
	"terraform-provider-celerdatabyoc/celerdata-sdk/service/cluster"
	"terraform-provider-celerdatabyoc/common"

	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/validation"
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
		Schema: map[string]*schema.Schema{
			"db_connection":   connection,
			deletionPolicyKey: deletionPolicySchema(),
			"cluster_id": {
				Description:   "Deprecated: use db_connection. A new cluster_id moves the user to that cluster.",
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
			StateContext: importClusterUser,
		},
	}
}

func setToStrings(v any) []string {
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
	c, gone, diags := lookupCluster(ctx, clusterApi, clusterId)
	if diags != nil {
		return diags
	}
	if gone {
		diagnostics, _ := checkIsClusterExist(nil, clusterId)
		return diagnostics
	}
	if diagnostics, hasDiag := checkClusterIsRunning(c, nil, true); hasDiag {
		return diagnostics
	}
	return nil
}

// skipRefresh reports why a Read keeps the current state instead of refreshing it.
func skipRefresh(summary, detail string) diag.Diagnostics {
	return diag.Diagnostics{{Severity: diag.Warning, Summary: summary, Detail: detail}}
}

func queryDatabaseUser(ctx context.Context, data *schema.ResourceData, i any) diag.Diagnostics {
	backfillDeletionPolicy(data)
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
	clusterInfo, gone, diags := lookupCluster(ctx, clusterApi, conn.ClusterID)
	if diags != nil {
		return diags
	}
	if gone {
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

func createDatabaseUser(ctx context.Context, data *schema.ResourceData, i any) diag.Diagnostics {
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
	log.Printf("[ERROR] get cluster[%s], error:%s", clusterId, err.Error())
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

const clusterUserIDFormat = "<cluster_id>/<user_name>"

// importClusterUser takes <cluster_id>/<user_name>. The state keeps the ID
// format that create and read set, so imported and created users match.
func importClusterUser(_ context.Context, d *schema.ResourceData, _ any) ([]*schema.ResourceData, error) {
	parts, err := decodeID(d.Id(), 2, clusterUserIDFormat)
	if err != nil {
		return nil, err
	}
	if parts[0] == "" || parts[1] == "" {
		return nil, fmt.Errorf("invalid import id %q, expected %s", d.Id(), clusterUserIDFormat)
	}
	if err := d.Set("user_name", parts[1]); err != nil {
		return nil, err
	}
	d.SetId(genDatabaseUserId(parts[0], parts[1]))
	return []*schema.ResourceData{d}, nil
}

// requireImportedUser fails unless the imported user exists in the cluster.
func requireImportedUser(ctx context.Context, clusterApi cluster.IClusterAPI, conn *dbConnection, userName string) diag.Diagnostics {
	resp, err := clusterApi.CheckDatabaseUser(ctx, &cluster.CheckDatabaseUserReq{
		ClusterId:     conn.ClusterID,
		UserInfo:      cluster.DatabaseUserInfo{UserName: userName},
		LoginUserInfo: conn.loginInfo(),
	})
	if err != nil {
		return diag.Errorf("Failed to query user %s info. errMsg:%s", userName, err.Error())
	}
	if resp.Exist {
		return nil
	}
	return diag.Diagnostics{{
		Severity: diag.Error,
		Summary:  fmt.Sprintf("imported user %s not found; run terraform state rm and import it again", userName),
		Detail: fmt.Sprintf("user %s does not exist in cluster %s. Check the user name in the import ID and the cluster_id in the configuration, "+
			"then run `terraform state rm` on this resource and import it again.", userName, conn.ClusterID),
	}}
}

func genDatabaseUserId(clusterId string, userName string) string {
	key := fmt.Sprintf("%s-%s", clusterId, userName)
	id := fmt.Sprintf("%x", md5.Sum([]byte(key)))
	return id
}

func deleteDatabaseUser(ctx context.Context, data *schema.ResourceData, i any) diag.Diagnostics {
	clusterApi := databaseAPI(i)
	conn, skip, diags := deletePrecheck(ctx, clusterApi, data)
	if skip || diags != nil {
		return diags
	}
	userName := data.Get("user_name").(string)
	if err := dropDatabaseUser(ctx, clusterApi, conn, userName); err != nil {
		log.Printf("[ERROR] drop database user %s error:%s", userName, err.Error())
		return diag.Errorf("Failed to drop database user %s. errMsg:%s", userName, err.Error())
	}
	return diag.Diagnostics{}
}

// dropDatabaseUser skips a missing user (DROP USER has no IF EXISTS).
func dropDatabaseUser(ctx context.Context, clusterApi cluster.IClusterAPI, conn *dbConnection, userName string) error {
	resp, err := clusterApi.CheckDatabaseUser(ctx, &cluster.CheckDatabaseUserReq{
		ClusterId:     conn.ClusterID,
		UserInfo:      cluster.DatabaseUserInfo{UserName: userName},
		LoginUserInfo: conn.loginInfo(),
	})
	if err != nil {
		return err
	}
	if !resp.Exist {
		return nil
	}
	_, err = clusterApi.DropDatabaseUser(ctx, &cluster.DropDatabaseUserReq{
		ClusterId:     conn.ClusterID,
		UserInfo:      cluster.DatabaseUserInfo{UserName: userName},
		LoginUserInfo: conn.loginInfo(),
	})
	return err
}

func updateDatabaseUser(ctx context.Context, data *schema.ResourceData, i any) diag.Diagnostics {
	clusterApi := databaseAPI(i)
	userName := data.Get("user_name").(string)
	moved, diags := moveCluster(ctx, clusterApi, data, true, clusterMove{
		what: "user " + userName,
		create: func(conn *dbConnection) error {
			_, err := clusterApi.CreateDatabaseUser(ctx, &cluster.CreateDatabaseUserReq{
				ClusterId:     conn.ClusterID,
				NewUserInfo:   cluster.DatabaseUserInfo{UserName: userName, Password: data.Get("user_password").(string)},
				LoginUserInfo: conn.loginInfo(),
			})
			return err
		},
		remove: func(conn *dbConnection) error { return dropDatabaseUser(ctx, clusterApi, conn, userName) },
	})
	if moved {
		if !diags.HasError() {
			conn, _, _ := resolveConnection(data)
			data.SetId(genDatabaseUserId(conn.ClusterID, userName))
		}
		return diags
	}
	// A new login alone (password rotation, moving to connection) needs no call.
	if !data.HasChange("user_password") {
		return diag.Diagnostics{}
	}
	// Keep the old password on any failure, so the next apply retries.
	data.Partial(true)
	conn, diags := requireConnection(data)
	if diags != nil {
		return diags
	}
	if diags := requireRunningCluster(ctx, clusterApi, conn.ClusterID); diags != nil {
		return diags
	}
	// No connection in the old state: the first apply after an import. A wrong
	// import ID would otherwise fail the password change on every apply.
	if previousConnection(data, true) == nil {
		if diags := requireImportedUser(ctx, clusterApi, conn, userName); diags != nil {
			return diags
		}
	}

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

func getApiClient(i any) cluster.IClusterAPI {
	c := i.(*client.CelerdataClient)
	return cluster.NewClustersAPI(c)
}
