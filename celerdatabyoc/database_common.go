package celerdatabyoc

import (
	"context"
	"fmt"
	"log"
	"net/url"
	"strings"

	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/validation"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"terraform-provider-celerdatabyoc/celerdata-sdk/service/cluster"
)

// databaseAPI returns the cluster API from the provider meta. Unit tests pass a
// fake cluster.IClusterAPI as the meta directly.
func databaseAPI(meta interface{}) cluster.IClusterAPI {
	if api, ok := meta.(cluster.IClusterAPI); ok {
		return api
	}
	return getApiClient(meta)
}

const (
	deletionPolicyKey     = "deletion_policy"
	deletionPolicyDelete  = "DELETE"
	deletionPolicyAbandon = "ABANDON"
)

// ABANDON lets a destroy forget the object, e.g. when the cluster is stopped.
func deletionPolicySchema() *schema.Schema {
	return &schema.Schema{
		Description:  "What a destroy does to the database object: DELETE (default) removes it; ABANDON only removes the resource from the Terraform state and leaves the object in the database. ABANDON also leaves the object in the old cluster when cluster_id changes.",
		Type:         schema.TypeString,
		Optional:     true,
		Default:      deletionPolicyDelete,
		ValidateFunc: validation.StringInSlice([]string{deletionPolicyDelete, deletionPolicyAbandon}, false),
	}
}

// backfillDeletionPolicy sets the default in state from older versions, so the
// upgrade plans no diff after a refresh.
func backfillDeletionPolicy(d *schema.ResourceData) {
	if v, _ := d.Get(deletionPolicyKey).(string); v == "" {
		_ = d.Set(deletionPolicyKey, deletionPolicyDelete)
	}
}

func abandonsObject(d *schema.ResourceData) bool {
	return d.Get(deletionPolicyKey).(string) == deletionPolicyAbandon
}

// readPrecheck decides whether a Read can query the cluster. skip=true means keep
// the current state as is: there is no connection yet (after an import) or the
// cluster is not running. A missing or released cluster clears the ID.
func readPrecheck(ctx context.Context, api cluster.IClusterAPI, d *schema.ResourceData) (*dbConnection, bool, diag.Diagnostics) {
	backfillDeletionPolicy(d)
	conn, ok, err := resolveConnection(d)
	if err != nil {
		return nil, true, diag.FromErr(err)
	}
	if !ok {
		return nil, true, skipRefresh("not refreshed: no db_connection",
			fmt.Sprintf("%s has no db_connection in state yet (for example right after an import); add db_connection to the configuration and apply to refresh it", d.Id()))
	}
	c, gone, diags := lookupCluster(ctx, api, conn.ClusterID)
	if diags != nil {
		return nil, true, diags
	}
	if gone {
		d.SetId("")
		return nil, true, nil
	}
	if diags, notRunning := checkClusterIsRunning(c, nil, false); notRunning {
		return nil, true, diags
	}
	return conn, false, nil
}

// readError turns an error of the Read's API call into diagnostics: a login the
// cluster rejects (rotated password) keeps the state with a warning, so the new
// password in the configuration can still be applied.
func readError(d *schema.ResourceData, conn *dbConnection, err error) diag.Diagnostics {
	if isAuthError(err) {
		return skipRefresh("not refreshed: login rejected",
			fmt.Sprintf("could not verify %s with the stored login credentials of %s; keeping the current state. If login_password was rotated, apply the new db_connection. Error: %s",
				d.Id(), conn.LoginUser, err.Error()))
	}
	return diag.FromErr(err)
}

// writePrecheck resolves the connection and requires a running cluster.
func writePrecheck(ctx context.Context, api cluster.IClusterAPI, d *schema.ResourceData) (*dbConnection, diag.Diagnostics) {
	conn, diags := requireConnection(d)
	if diags != nil {
		return nil, diags
	}
	if diags := requireRunningCluster(ctx, api, conn.ClusterID); diags != nil {
		return nil, diags
	}
	return conn, nil
}

// deletePrecheck resolves the connection for a Delete. skip=true: ABANDON, or the
// cluster is gone. A cluster that exists but is not running fails the Delete.
func deletePrecheck(ctx context.Context, api cluster.IClusterAPI, d *schema.ResourceData) (*dbConnection, bool, diag.Diagnostics) {
	if abandonsObject(d) {
		log.Printf("[INFO] deletion_policy is ABANDON: leaving %s in the database", d.Id())
		return nil, true, nil
	}
	conn, diags := requireConnection(d)
	if diags != nil {
		return nil, false, diags
	}
	c, gone, diags := lookupCluster(ctx, api, conn.ClusterID)
	if diags != nil || gone {
		return nil, gone, diags
	}
	if c.ClusterState != cluster.ClusterStateRunning {
		return nil, false, diag.Diagnostics{{
			Severity: diag.Error,
			Summary:  "cluster not in \"running\" state",
			Detail: fmt.Sprintf("cannot delete %s: cluster %s is %s, and database objects can only be removed from a running cluster. "+
				"Resume the cluster and apply again; or, to stop managing the object without removing it, replace its resource block "+
				"with a `removed` block with `lifecycle { destroy = false }` (Terraform 1.7+) or run `terraform state rm`. "+
				"Setting deletion_policy = \"ABANDON\" in advance avoids this.",
				d.Id(), conn.ClusterID, c.ClusterState),
		}}
	}
	return conn, false, nil
}

// encodeID joins path-escaped parts with "/", so names containing "/" survive.
func encodeID(parts ...string) string {
	escaped := make([]string, len(parts))
	for i, p := range parts {
		escaped[i] = url.PathEscape(p)
	}
	return strings.Join(escaped, "/")
}

// decodeID splits an ID made by encodeID into exactly n parts.
func decodeID(id string, n int, format string) ([]string, error) {
	raw := strings.Split(id, "/")
	if len(raw) != n {
		return nil, fmt.Errorf("invalid import id %q, expected %s", id, format)
	}
	parts := make([]string, n)
	for i, p := range raw {
		v, err := url.PathUnescape(p)
		if err != nil {
			return nil, fmt.Errorf("invalid import id %q: %w", id, err)
		}
		parts[i] = v
	}
	return parts, nil
}

// lookupCluster fetches a cluster. gone=true means it was deleted (the API answers
// NotFound) or released.
func lookupCluster(ctx context.Context, api cluster.IClusterAPI, clusterID string) (*cluster.Cluster, bool, diag.Diagnostics) {
	resp, err := api.Get(ctx, &cluster.GetReq{ClusterID: clusterID})
	if status.Code(err) == codes.NotFound {
		return nil, true, nil
	}
	if err != nil {
		return nil, false, genErrorDiag(clusterID, err)
	}
	if resp.Cluster == nil || resp.Cluster.ClusterState == cluster.ClusterStateReleased {
		return nil, true, nil
	}
	return resp.Cluster, false, nil
}

// clusterMove is how a resource moves its object from one cluster to another.
type clusterMove struct {
	// what names the object in messages, e.g. "role analyst".
	what string
	// create makes the object in the new cluster with the resource's full
	// configuration.
	create func(conn *dbConnection) error
	// remove deletes the object from the old cluster, using the old login.
	remove func(conn *dbConnection) error
}

// moveCluster handles an Update whose connection points at another cluster: the
// object is created in the new cluster, then removed from the old one on a best-effort
// basis. A cluster id change never replaces the resource, because an id that is
// unknown at plan time (the cluster being replaced, or a value read during the
// apply) cannot be told from an unchanged one, and Terraform rejects a plan that
// turns an update into a replacement at apply time.
//
// moved=false means the cluster did not change (or the state had no connection yet,
// e.g. after an import) and the caller goes on with its own update. legacy reads the
// old connection from the legacy attributes of cluster_user as well.
func moveCluster(ctx context.Context, api cluster.IClusterAPI, d *schema.ResourceData, legacy bool, m clusterMove) (bool, diag.Diagnostics) {
	// Any failure, including the checks, must keep the old state so the next plan
	// tries the move again: SDKv2 otherwise saves the new configuration to state
	// even when the Update fails.
	d.Partial(true)
	oldConn := previousConnection(d, legacy)
	newConn, ok, err := resolveConnection(d)
	if err != nil {
		return true, diag.FromErr(err)
	}
	if oldConn == nil || !ok || oldConn.ClusterID == newConn.ClusterID {
		d.Partial(false)
		return false, nil
	}
	if diags := requireRunningCluster(ctx, api, newConn.ClusterID); diags != nil {
		return true, diags
	}
	if err := m.create(newConn); err != nil {
		return true, diag.Errorf("failed to create %s in cluster %s: %s", m.what, newConn.ClusterID, err.Error())
	}
	d.Partial(false)
	if abandonsObject(d) {
		return true, nil
	}
	return true, removeFromOldCluster(ctx, api, oldConn, m)
}

// removeFromOldCluster removes a moved object from the cluster it left. Failures are
// warnings: the object already exists in the new cluster, and the old cluster is
// usually gone anyway (it was replaced), in which case there is nothing to do.
func removeFromOldCluster(ctx context.Context, api cluster.IClusterAPI, oldConn *dbConnection, m clusterMove) diag.Diagnostics {
	leftBehind := func(reason string) diag.Diagnostics {
		return diag.Diagnostics{{
			Severity: diag.Warning,
			Summary:  "old object not removed",
			Detail:   fmt.Sprintf("%s was moved from cluster %s, but could not be removed from it: %s. Remove it manually if the cluster is still in use.", m.what, oldConn.ClusterID, reason),
		}}
	}
	c, gone, diags := lookupCluster(ctx, api, oldConn.ClusterID)
	if gone {
		return nil
	}
	if diags != nil {
		return leftBehind(diagSummary(diags))
	}
	if c.ClusterState != cluster.ClusterStateRunning {
		return leftBehind(fmt.Sprintf("the cluster is %s, not running", c.ClusterState))
	}
	if err := m.remove(oldConn); err != nil {
		return leftBehind(err.Error())
	}
	return nil
}

func diagSummary(diags diag.Diagnostics) string {
	parts := make([]string, 0, len(diags))
	for _, d := range diags {
		parts = append(parts, d.Summary)
	}
	return strings.Join(parts, "; ")
}
