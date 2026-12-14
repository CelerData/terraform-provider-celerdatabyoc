package celerdatabyoc

import (
	"context"
	"fmt"

	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/validation"

	"terraform-provider-celerdatabyoc/celerdata-sdk/service/cluster"
)

const clusterRoleGrantIDFormat = "<cluster_id>/<role>/<user|role>/<grantee>"

func resourceClusterRoleGrant() *schema.Resource {
	return &schema.Resource{
		Description:   "Grants a role to a user or to another role in the StarRocks database of a cluster.",
		CreateContext: createClusterRoleGrant,
		ReadContext:   readClusterRoleGrant,
		UpdateContext: updateClusterRoleGrant,
		DeleteContext: deleteClusterRoleGrant,
		Schema: map[string]*schema.Schema{
			"db_connection":   connectionSchema(true),
			deletionPolicyKey: deletionPolicySchema(),
			"role": {
				Description:  "The role being granted.",
				Type:         schema.TypeString,
				Required:     true,
				ForceNew:     true,
				ValidateFunc: validation.StringIsNotEmpty,
			},
			"user": {
				Description:  "User (host '%') that receives the role. Exactly one of user and parent_role is set.",
				Type:         schema.TypeString,
				Optional:     true,
				ForceNew:     true,
				ValidateFunc: validation.StringIsNotEmpty,
				ExactlyOneOf: []string{"user", "parent_role"},
			},
			"parent_role": {
				Description:  "Role that receives the role. Exactly one of user and parent_role is set.",
				Type:         schema.TypeString,
				Optional:     true,
				ForceNew:     true,
				ValidateFunc: validation.StringIsNotEmpty,
				ExactlyOneOf: []string{"user", "parent_role"},
			},
		},
		Importer: &schema.ResourceImporter{
			StateContext: importClusterRoleGrant,
		},
	}
}

func roleGrantee(d *schema.ResourceData) cluster.DatabaseGrantee {
	return cluster.DatabaseGrantee{Role: d.Get("parent_role").(string), User: d.Get("user").(string)}
}

func roleGrantReq(conn *dbConnection, d *schema.ResourceData) *cluster.DatabaseRoleGrantReq {
	return &cluster.DatabaseRoleGrantReq{
		ClusterId:     conn.ClusterID,
		LoginUserInfo: conn.loginInfo(),
		RoleName:      d.Get("role").(string),
		Grantee:       roleGrantee(d),
	}
}

func roleGrantID(clusterID, role string, g cluster.DatabaseGrantee) string {
	if g.User != "" {
		return encodeID(clusterID, role, "user", g.User)
	}
	return encodeID(clusterID, role, "role", g.Role)
}

func createClusterRoleGrant(ctx context.Context, d *schema.ResourceData, meta interface{}) diag.Diagnostics {
	api := databaseAPI(meta)
	conn, diags := writePrecheck(ctx, api, d)
	if diags != nil {
		return diags
	}
	if err := api.GrantDatabaseRole(ctx, roleGrantReq(conn, d)); err != nil {
		return diag.Errorf("failed to grant role %s: %s", d.Get("role").(string), err.Error())
	}
	d.SetId(roleGrantID(conn.ClusterID, d.Get("role").(string), roleGrantee(d)))
	return nil
}

func readClusterRoleGrant(ctx context.Context, d *schema.ResourceData, meta interface{}) diag.Diagnostics {
	api := databaseAPI(meta)
	conn, skip, diags := readPrecheck(ctx, api, d)
	if skip {
		return diags
	}
	resp, err := api.CheckDatabaseRoleGrant(ctx, roleGrantReq(conn, d))
	if err != nil {
		return readError(d, conn, err)
	}
	if !resp.Exist {
		d.SetId("")
	}
	return nil
}

// updateClusterRoleGrant moves the grant to a new cluster; a new login alone needs no call.
func updateClusterRoleGrant(ctx context.Context, d *schema.ResourceData, meta interface{}) diag.Diagnostics {
	api := databaseAPI(meta)
	moved, diags := moveCluster(ctx, api, d, false, clusterMove{
		what:   "grant of role " + d.Get("role").(string),
		create: func(conn *dbConnection) error { return api.GrantDatabaseRole(ctx, roleGrantReq(conn, d)) },
		remove: func(conn *dbConnection) error { return revokeClusterRoleGrant(ctx, api, conn, d) },
	})
	if moved && !diags.HasError() {
		d.SetId(roleGrantID(d.Get("db_connection.cluster_id").(string), d.Get("role").(string), roleGrantee(d)))
	}
	return diags
}

// revokeClusterRoleGrant revokes the role unless the grant is already gone, e.g.
// because the role or the grantee was dropped outside Terraform.
func revokeClusterRoleGrant(ctx context.Context, api cluster.IClusterAPI, conn *dbConnection, d *schema.ResourceData) error {
	resp, err := api.CheckDatabaseRoleGrant(ctx, roleGrantReq(conn, d))
	if err != nil {
		return err
	}
	if !resp.Exist {
		return nil
	}
	return api.RevokeDatabaseRole(ctx, roleGrantReq(conn, d))
}

func deleteClusterRoleGrant(ctx context.Context, d *schema.ResourceData, meta interface{}) diag.Diagnostics {
	api := databaseAPI(meta)
	conn, skip, diags := deletePrecheck(ctx, api, d)
	if skip || diags != nil {
		return diags
	}
	if err := revokeClusterRoleGrant(ctx, api, conn, d); err != nil {
		return diag.Errorf("failed to revoke role %s: %s", d.Get("role").(string), err.Error())
	}
	return nil
}

func importClusterRoleGrant(_ context.Context, d *schema.ResourceData, _ interface{}) ([]*schema.ResourceData, error) {
	parts, err := decodeID(d.Id(), 4, clusterRoleGrantIDFormat)
	if err != nil {
		return nil, err
	}
	granteeKey := map[string]string{"user": "user", "role": "parent_role"}[parts[2]]
	if granteeKey == "" {
		return nil, fmt.Errorf("invalid import id %q: grantee type must be user or role, got %q", d.Id(), parts[2])
	}
	if err := d.Set("role", parts[1]); err != nil {
		return nil, err
	}
	if err := d.Set(granteeKey, parts[3]); err != nil {
		return nil, err
	}
	return []*schema.ResourceData{d}, nil
}
