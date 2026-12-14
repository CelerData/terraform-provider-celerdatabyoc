package celerdatabyoc

import (
	"context"
	"fmt"

	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/validation"

	"terraform-provider-celerdatabyoc/celerdata-sdk/service/cluster"
)

const clusterUserDefaultRolesIDFormat = "<cluster_id>/<user_name>"

// resourceClusterUserDefaultRoles manages the roles a user activates at login. It is
// separate from cluster_user because a default role must already be granted to the
// user: it depends on both the user and its cluster_role_grant resources.
func resourceClusterUserDefaultRoles() *schema.Resource {
	return &schema.Resource{
		Description:   "The default roles of a user in the StarRocks database of a cluster: the roles activated when the user logs in.",
		CreateContext: setClusterUserDefaultRoles,
		ReadContext:   readClusterUserDefaultRoles,
		UpdateContext: updateClusterUserDefaultRoles,
		DeleteContext: deleteClusterUserDefaultRoles,
		Schema: map[string]*schema.Schema{
			"db_connection":   connectionSchema(true),
			deletionPolicyKey: deletionPolicySchema(),
			"user_name": {
				Description:  "The user whose default roles are set.",
				Type:         schema.TypeString,
				Required:     true,
				ForceNew:     true,
				ValidateFunc: validation.StringIsNotEmpty,
			},
			"roles": {
				Description: "Roles activated at login. Each must already be granted to the user, e.g. by celerdatabyoc_cluster_role_grant.",
				Type:        schema.TypeSet,
				Required:    true,
				MinItems:    1,
				Elem:        &schema.Schema{Type: schema.TypeString, ValidateFunc: validation.StringIsNotEmpty},
			},
		},
		Importer: &schema.ResourceImporter{
			StateContext: importClusterUserDefaultRoles,
		},
	}
}

func defaultRolesReq(conn *dbConnection, d *schema.ResourceData, roles []string) *cluster.SetDatabaseUserDefaultRolesReq {
	return &cluster.SetDatabaseUserDefaultRolesReq{
		ClusterId:     conn.ClusterID,
		LoginUserInfo: conn.loginInfo(),
		UserName:      d.Get("user_name").(string),
		Roles:         roles,
	}
}

func setClusterUserDefaultRoles(ctx context.Context, d *schema.ResourceData, meta interface{}) diag.Diagnostics {
	api := databaseAPI(meta)
	conn, diags := writePrecheck(ctx, api, d)
	if diags != nil {
		return diags
	}
	if err := api.SetDatabaseUserDefaultRoles(ctx, defaultRolesReq(conn, d, setToStrings(d.Get("roles")))); err != nil {
		return diag.Errorf("failed to set default roles of user %s: %s", d.Get("user_name").(string), err.Error())
	}
	d.SetId(encodeID(conn.ClusterID, d.Get("user_name").(string)))
	return nil
}

func readClusterUserDefaultRoles(ctx context.Context, d *schema.ResourceData, meta interface{}) diag.Diagnostics {
	api := databaseAPI(meta)
	conn, skip, diags := readPrecheck(ctx, api, d)
	if skip {
		return diags
	}
	resp, err := api.CheckDatabaseUser(ctx, &cluster.CheckDatabaseUserReq{
		ClusterId:     conn.ClusterID,
		UserInfo:      cluster.DatabaseUserInfo{UserName: d.Get("user_name").(string)},
		LoginUserInfo: conn.loginInfo(),
	})
	if err != nil {
		return readError(d, conn, err)
	}
	if !resp.Exist {
		d.SetId("")
		return nil
	}
	if !resp.DefaultRolesKnown {
		return skipRefresh("default roles not refreshed",
			fmt.Sprintf("could not read the default roles of user %s with login %s (it needs to run SHOW CREATE USER); keeping the current state",
				d.Get("user_name").(string), conn.LoginUser))
	}
	if err := d.Set("roles", resp.DefaultRoles); err != nil {
		return diag.FromErr(err)
	}
	return nil
}

func updateClusterUserDefaultRoles(ctx context.Context, d *schema.ResourceData, meta interface{}) diag.Diagnostics {
	api := databaseAPI(meta)
	userName := d.Get("user_name").(string)
	moved, diags := moveCluster(ctx, api, d, false, clusterMove{
		what: "default roles of user " + userName,
		create: func(conn *dbConnection) error {
			return api.SetDatabaseUserDefaultRoles(ctx, defaultRolesReq(conn, d, setToStrings(d.Get("roles"))))
		},
		remove: func(conn *dbConnection) error { return resetDefaultRoles(ctx, api, conn, d) },
	})
	if moved {
		if !diags.HasError() {
			d.SetId(encodeID(d.Get("db_connection.cluster_id").(string), userName))
		}
		return diags
	}
	// A new login alone needs no call.
	if !d.HasChange("roles") {
		return nil
	}
	// On failure keep the old roles in state so the next plan retries.
	d.Partial(true)
	if diags := setClusterUserDefaultRoles(ctx, d, meta); diags != nil {
		return diags
	}
	d.Partial(false)
	return nil
}

// resetDefaultRoles sets the default role back to NONE, unless the user is gone.
func resetDefaultRoles(ctx context.Context, api cluster.IClusterAPI, conn *dbConnection, d *schema.ResourceData) error {
	resp, err := api.CheckDatabaseUser(ctx, &cluster.CheckDatabaseUserReq{
		ClusterId:     conn.ClusterID,
		UserInfo:      cluster.DatabaseUserInfo{UserName: d.Get("user_name").(string)},
		LoginUserInfo: conn.loginInfo(),
	})
	if err != nil {
		return fmt.Errorf("failed to check the user: %w", err)
	}
	if !resp.Exist {
		return nil
	}
	return api.SetDatabaseUserDefaultRoles(ctx, defaultRolesReq(conn, d, []string{}))
}

func deleteClusterUserDefaultRoles(ctx context.Context, d *schema.ResourceData, meta interface{}) diag.Diagnostics {
	api := databaseAPI(meta)
	conn, skip, diags := deletePrecheck(ctx, api, d)
	if skip || diags != nil {
		return diags
	}
	if err := resetDefaultRoles(ctx, api, conn, d); err != nil {
		return diag.Errorf("failed to reset default roles of user %s: %s", d.Get("user_name").(string), err.Error())
	}
	return nil
}

func importClusterUserDefaultRoles(_ context.Context, d *schema.ResourceData, _ interface{}) ([]*schema.ResourceData, error) {
	parts, err := decodeID(d.Id(), 2, clusterUserDefaultRolesIDFormat)
	if err != nil {
		return nil, err
	}
	if err := d.Set("user_name", parts[1]); err != nil {
		return nil, err
	}
	return []*schema.ResourceData{d}, nil
}
