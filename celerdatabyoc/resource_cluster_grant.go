package celerdatabyoc

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/validation"

	"terraform-provider-celerdatabyoc/celerdata-sdk/service/cluster"
)

const clusterGrantIDFormat = "<cluster_id>/<role|user>/<grantee>/<object_type>/<catalog>/<database>/<object_name>/<with_grant_option>"

// resourceClusterGrant manages the privileges of one SHOW GRANTS record: one grantee,
// one object (or all objects of a type) and one grant option. It is non-authoritative:
// only the declared privileges are granted, read back and revoked. Object types and
// privilege names are validated by the backend.
func resourceClusterGrant() *schema.Resource {
	return &schema.Resource{
		Description:   "Privileges granted to a role or user on one object, or on all objects of a type, in the StarRocks database of a cluster.",
		CreateContext: createClusterGrant,
		ReadContext:   readClusterGrant,
		UpdateContext: updateClusterGrant,
		DeleteContext: deleteClusterGrant,
		Schema: map[string]*schema.Schema{
			"db_connection":   connectionSchema(true),
			deletionPolicyKey: deletionPolicySchema(),
			"role": {
				Description:  "Role that receives the privileges. Exactly one of role and user is set.",
				Type:         schema.TypeString,
				Optional:     true,
				ForceNew:     true,
				ValidateFunc: validation.StringIsNotEmpty,
				ExactlyOneOf: []string{"role", "user"},
			},
			"user": {
				Description:  "User (host '%') that receives the privileges. Exactly one of role and user is set.",
				Type:         schema.TypeString,
				Optional:     true,
				ForceNew:     true,
				ValidateFunc: validation.StringIsNotEmpty,
				ExactlyOneOf: []string{"role", "user"},
			},
			"object_type": {
				Description:  "One of system, catalog, database, table, view, materialized_view, function, global_function, warehouse.",
				Type:         schema.TypeString,
				Required:     true,
				ForceNew:     true,
				ValidateFunc: validation.StringIsNotEmpty,
			},
			"catalog": {
				Description: "Catalog of a database or table grant; empty means default_catalog. Views, materialized views and functions support default_catalog only.",
				Type:        schema.TypeString,
				Optional:    true,
				ForceNew:    true,
			},
			"database": {
				Description: "Database of a table, view, materialized view or function.",
				Type:        schema.TypeString,
				Optional:    true,
				ForceNew:    true,
			},
			"object_name": {
				Description: "Name of the object. Empty means all objects of the type, including ones created later. For object_type database it is the database name; for function and global_function it is the signature, e.g. fn(INT, VARCHAR).",
				Type:        schema.TypeString,
				Optional:    true,
				ForceNew:    true,
			},
			"privileges": {
				Description: "Privileges to grant, e.g. SELECT or CREATE TABLE (case-insensitive; CREATE_TABLE also works). ALL is not supported.",
				Type:        schema.TypeSet,
				Required:    true,
				MinItems:    1,
				Elem:        &schema.Schema{Type: schema.TypeString, ValidateFunc: validation.StringIsNotEmpty},
				Set:         privilegeHash,
			},
			"with_grant_option": {
				Description: "Grant the privileges WITH GRANT OPTION.",
				Type:        schema.TypeBool,
				Optional:    true,
				ForceNew:    true,
				Default:     false,
			},
		},
		Importer: &schema.ResourceImporter{
			StateContext: importClusterGrant,
		},
	}
}

// normalizePrivilege mirrors the backend's canonical form: upper case, single
// spaces, underscores as spaces.
func normalizePrivilege(p string) string {
	return strings.Join(strings.Fields(strings.ToUpper(strings.ReplaceAll(p, "_", " "))), " ")
}

func privilegeHash(v interface{}) int {
	return schema.HashString(normalizePrivilege(v.(string)))
}

func normalizedSet(privileges []string) map[string]bool {
	set := make(map[string]bool, len(privileges))
	for _, p := range privileges {
		set[normalizePrivilege(p)] = true
	}
	return set
}

// privilegeDiff returns the privileges of newList missing from oldList and those of
// oldList missing from newList, compared in normalized form.
func privilegeDiff(oldList, newList []string) (added, removed []string) {
	oldSet, newSet := normalizedSet(oldList), normalizedSet(newList)
	for _, p := range newList {
		if !oldSet[normalizePrivilege(p)] {
			added = append(added, p)
		}
	}
	for _, p := range oldList {
		if !newSet[normalizePrivilege(p)] {
			removed = append(removed, p)
		}
	}
	return added, removed
}

// intersectPrivileges returns the declared privileges that are actually granted,
// keeping the declared spelling so the state matches the configuration.
func intersectPrivileges(declared, actual []string) []string {
	actualSet := normalizedSet(actual)
	var result []string
	for _, p := range declared {
		if actualSet[normalizePrivilege(p)] {
			result = append(result, p)
		}
	}
	return result
}

type grantIdentity struct {
	ClusterID string
	Grantee   cluster.DatabaseGrantee
	Scope     cluster.DatabasePrivilegeScope
}

func (g grantIdentity) id() string {
	granteeType, grantee := "role", g.Grantee.Role
	if g.Grantee.User != "" {
		granteeType, grantee = "user", g.Grantee.User
	}
	return encodeID(g.ClusterID, granteeType, grantee, g.Scope.ObjectType, g.Scope.Catalog,
		g.Scope.Database, g.Scope.ObjectName, strconv.FormatBool(g.Scope.WithGrantOption))
}

// grantIdentityFromData reads the grant record from the resource data. The cluster
// comes from the connection, or from the ID while there is no connection yet.
func grantIdentityFromData(d *schema.ResourceData) (grantIdentity, error) {
	g := grantIdentity{
		Grantee: cluster.DatabaseGrantee{Role: d.Get("role").(string), User: d.Get("user").(string)},
		Scope: cluster.DatabasePrivilegeScope{
			ObjectType:      d.Get("object_type").(string),
			Catalog:         d.Get("catalog").(string),
			Database:        d.Get("database").(string),
			ObjectName:      d.Get("object_name").(string),
			WithGrantOption: d.Get("with_grant_option").(bool),
		},
	}
	conn, ok, err := resolveConnection(d)
	if err != nil {
		return g, err
	}
	if ok {
		g.ClusterID = conn.ClusterID
		return g, nil
	}
	parts, err := decodeID(d.Id(), 8, clusterGrantIDFormat)
	if err != nil {
		return g, err
	}
	g.ClusterID = parts[0]
	return g, nil
}

func grantReq(conn *dbConnection, g grantIdentity, privileges []string) *cluster.DatabasePrivilegesReq {
	return &cluster.DatabasePrivilegesReq{
		ClusterId:     conn.ClusterID,
		LoginUserInfo: conn.loginInfo(),
		Grantee:       g.Grantee,
		Scope:         g.Scope,
		Privileges:    privileges,
	}
}

func createClusterGrant(ctx context.Context, d *schema.ResourceData, meta interface{}) diag.Diagnostics {
	api := databaseAPI(meta)
	conn, diags := writePrecheck(ctx, api, d)
	if diags != nil {
		return diags
	}
	g, err := grantIdentityFromData(d)
	if err != nil {
		return diag.FromErr(err)
	}
	if err := api.GrantDatabasePrivileges(ctx, grantReq(conn, g, setToStrings(d.Get("privileges")))); err != nil {
		return diag.Errorf("failed to grant privileges: %s", err.Error())
	}
	d.SetId(g.id())
	return nil
}

func readClusterGrant(ctx context.Context, d *schema.ResourceData, meta interface{}) diag.Diagnostics {
	api := databaseAPI(meta)
	conn, skip, diags := readPrecheck(ctx, api, d)
	if skip {
		return diags
	}
	g, err := grantIdentityFromData(d)
	if err != nil {
		return diag.FromErr(err)
	}
	resp, err := api.GetDatabasePrivileges(ctx, grantReq(conn, g, nil))
	if err != nil {
		return readError(d, conn, err)
	}
	current := intersectPrivileges(setToStrings(d.Get("privileges")), resp.Privileges)
	if len(current) == 0 {
		d.SetId("")
		return nil
	}
	if err := d.Set("privileges", current); err != nil {
		return diag.FromErr(err)
	}
	return nil
}

func updateClusterGrant(ctx context.Context, d *schema.ResourceData, meta interface{}) diag.Diagnostics {
	api := databaseAPI(meta)
	g, err := grantIdentityFromData(d)
	if err != nil {
		return diag.FromErr(err)
	}
	oldRaw, newRaw := d.GetChange("privileges")
	moved, diags := moveCluster(ctx, api, d, false, clusterMove{
		what: "privileges of grant " + d.Id(),
		create: func(conn *dbConnection) error {
			return api.GrantDatabasePrivileges(ctx, grantReq(conn, g, setToStrings(newRaw)))
		},
		// Revokes only what is still granted, see deleteClusterGrant.
		remove: func(conn *dbConnection) error {
			return api.RevokeDatabasePrivileges(ctx, grantReq(conn, g, setToStrings(oldRaw)))
		},
	})
	if moved {
		if !diags.HasError() {
			d.SetId(g.id())
		}
		return diags
	}
	if !d.HasChange("privileges") {
		return nil
	}
	// On any failure, including the checks, keep the old privileges in state: a
	// revoke that failed must still be planned next time, and a re-grant is idempotent.
	d.Partial(true)
	conn, diags := writePrecheck(ctx, api, d)
	if diags != nil {
		return diags
	}
	added, removed := privilegeDiff(setToStrings(oldRaw), setToStrings(newRaw))
	if len(added) > 0 {
		if err := api.GrantDatabasePrivileges(ctx, grantReq(conn, g, added)); err != nil {
			return diag.Errorf("failed to grant %s: %s", strings.Join(added, ", "), err.Error())
		}
	}
	if len(removed) > 0 {
		if err := api.RevokeDatabasePrivileges(ctx, grantReq(conn, g, removed)); err != nil {
			return diag.Errorf("failed to revoke %s: %s", strings.Join(removed, ", "), err.Error())
		}
	}
	d.Partial(false)
	return nil
}

func deleteClusterGrant(ctx context.Context, d *schema.ResourceData, meta interface{}) diag.Diagnostics {
	api := databaseAPI(meta)
	conn, skip, diags := deletePrecheck(ctx, api, d)
	if skip || diags != nil {
		return diags
	}
	g, err := grantIdentityFromData(d)
	if err != nil {
		return diag.FromErr(err)
	}
	// The backend revokes only what is still granted, so privileges, grantees or
	// objects removed outside Terraform do not fail the delete.
	if err := api.RevokeDatabasePrivileges(ctx, grantReq(conn, g, setToStrings(d.Get("privileges")))); err != nil {
		return diag.Errorf("failed to revoke privileges: %s", err.Error())
	}
	return nil
}

func importClusterGrant(_ context.Context, d *schema.ResourceData, _ interface{}) ([]*schema.ResourceData, error) {
	parts, err := decodeID(d.Id(), 8, clusterGrantIDFormat)
	if err != nil {
		return nil, err
	}
	granteeType := parts[1]
	if granteeType != "role" && granteeType != "user" {
		return nil, fmt.Errorf("invalid import id %q: grantee type must be role or user, got %q", d.Id(), granteeType)
	}
	withGrantOption, err := strconv.ParseBool(parts[7])
	if err != nil {
		return nil, fmt.Errorf("invalid import id %q: with_grant_option must be true or false", d.Id())
	}
	values := map[string]interface{}{
		granteeType:         parts[2],
		"object_type":       parts[3],
		"catalog":           parts[4],
		"database":          parts[5],
		"object_name":       parts[6],
		"with_grant_option": withGrantOption,
	}
	for k, v := range values {
		if err := d.Set(k, v); err != nil {
			return nil, err
		}
	}
	return []*schema.ResourceData{d}, nil
}
