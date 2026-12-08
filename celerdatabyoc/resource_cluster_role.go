package celerdatabyoc

import (
	"context"

	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/validation"

	"terraform-provider-celerdatabyoc/celerdata-sdk/service/cluster"
)

const clusterRoleIDFormat = "<cluster_id>/<role_name>"

func resourceClusterRole() *schema.Resource {
	return &schema.Resource{
		Description:   "A role in the StarRocks database of a cluster.",
		CreateContext: createClusterRole,
		ReadContext:   readClusterRole,
		UpdateContext: updateConnectionOnly,
		DeleteContext: deleteClusterRole,
		CustomizeDiff: forceNewOnConnectionCluster(),
		Schema: map[string]*schema.Schema{
			"database_connection": connectionSchema(true),
			"role_name": {
				Description:  "Name of the role.",
				Type:         schema.TypeString,
				Required:     true,
				ForceNew:     true,
				ValidateFunc: validation.StringIsNotEmpty,
			},
		},
		Importer: &schema.ResourceImporter{
			StateContext: importClusterRole,
		},
	}
}

func clusterRoleReq(conn *dbConnection, d *schema.ResourceData) *cluster.DatabaseRoleReq {
	return &cluster.DatabaseRoleReq{
		ClusterId:     conn.ClusterID,
		LoginUserInfo: conn.loginInfo(),
		RoleName:      d.Get("role_name").(string),
	}
}

func createClusterRole(ctx context.Context, d *schema.ResourceData, meta interface{}) diag.Diagnostics {
	api := databaseAPI(meta)
	conn, diags := writePrecheck(ctx, api, d)
	if diags != nil {
		return diags
	}
	if err := api.CreateDatabaseRole(ctx, clusterRoleReq(conn, d)); err != nil {
		return diag.Errorf("failed to create role %s: %s", d.Get("role_name").(string), err.Error())
	}
	d.SetId(encodeID(conn.ClusterID, d.Get("role_name").(string)))
	return nil
}

func readClusterRole(ctx context.Context, d *schema.ResourceData, meta interface{}) diag.Diagnostics {
	api := databaseAPI(meta)
	conn, skip, diags := readPrecheck(ctx, api, d)
	if skip {
		return diags
	}
	resp, err := api.CheckDatabaseRole(ctx, clusterRoleReq(conn, d))
	if err != nil {
		return readError(d, conn, err)
	}
	if !resp.Exist {
		d.SetId("")
	}
	return nil
}

func deleteClusterRole(ctx context.Context, d *schema.ResourceData, meta interface{}) diag.Diagnostics {
	api := databaseAPI(meta)
	conn, gone, diags := deletePrecheck(ctx, api, d)
	if gone || diags != nil {
		return diags
	}
	if err := api.DropDatabaseRole(ctx, clusterRoleReq(conn, d)); err != nil {
		return diag.Errorf("failed to drop role %s: %s", d.Get("role_name").(string), err.Error())
	}
	return nil
}

func importClusterRole(_ context.Context, d *schema.ResourceData, _ interface{}) ([]*schema.ResourceData, error) {
	parts, err := decodeID(d.Id(), 2, clusterRoleIDFormat)
	if err != nil {
		return nil, err
	}
	if err := d.Set("role_name", parts[1]); err != nil {
		return nil, err
	}
	return []*schema.ResourceData{d}, nil
}
