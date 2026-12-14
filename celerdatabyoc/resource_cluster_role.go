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
		UpdateContext: updateClusterRole,
		DeleteContext: deleteClusterRole,
		Schema: map[string]*schema.Schema{
			"db_connection":   connectionSchema(true),
			deletionPolicyKey: deletionPolicySchema(),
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

// updateClusterRole moves the role to a new cluster; a new login alone needs no call.
func updateClusterRole(ctx context.Context, d *schema.ResourceData, meta interface{}) diag.Diagnostics {
	api := databaseAPI(meta)
	moved, diags := moveCluster(ctx, api, d, false, clusterMove{
		what:   "role " + d.Get("role_name").(string),
		create: func(conn *dbConnection) error { return api.CreateDatabaseRole(ctx, clusterRoleReq(conn, d)) },
		remove: func(conn *dbConnection) error { return dropClusterRole(ctx, api, conn, d) },
	})
	if moved && !diags.HasError() {
		d.SetId(encodeID(d.Get("db_connection.cluster_id").(string), d.Get("role_name").(string)))
	}
	return diags
}

// dropClusterRole drops the role unless it is already gone: DROP ROLE fails on a
// role that does not exist.
func dropClusterRole(ctx context.Context, api cluster.IClusterAPI, conn *dbConnection, d *schema.ResourceData) error {
	resp, err := api.CheckDatabaseRole(ctx, clusterRoleReq(conn, d))
	if err != nil {
		return err
	}
	if !resp.Exist {
		return nil
	}
	return api.DropDatabaseRole(ctx, clusterRoleReq(conn, d))
}

func deleteClusterRole(ctx context.Context, d *schema.ResourceData, meta interface{}) diag.Diagnostics {
	api := databaseAPI(meta)
	conn, skip, diags := deletePrecheck(ctx, api, d)
	if skip || diags != nil {
		return diags
	}
	if err := dropClusterRole(ctx, api, conn, d); err != nil {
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
