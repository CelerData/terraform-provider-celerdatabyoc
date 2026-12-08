package celerdatabyoc

import (
	"context"
	"fmt"
	"net/url"
	"strings"

	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"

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

// readPrecheck decides whether a Read can query the cluster. skip=true means keep
// the current state as is: there is no connection yet (after an import) or the
// cluster is not running. A missing or released cluster clears the ID.
func readPrecheck(ctx context.Context, api cluster.IClusterAPI, d *schema.ResourceData) (*dbConnection, bool, diag.Diagnostics) {
	conn, ok, err := resolveConnection(d)
	if err != nil {
		return nil, true, diag.FromErr(err)
	}
	if !ok {
		return nil, true, skipRefresh("not refreshed: no database_connection",
			fmt.Sprintf("%s has no database_connection in state yet (for example right after an import); add database_connection to the configuration and apply to refresh it", d.Id()))
	}
	resp, err := api.Get(ctx, &cluster.GetReq{ClusterID: conn.ClusterID})
	if err != nil {
		return nil, true, genErrorDiag(conn.ClusterID, err)
	}
	if resp.Cluster == nil || resp.Cluster.ClusterState == cluster.ClusterStateReleased {
		d.SetId("")
		return nil, true, nil
	}
	if diags, notRunning := checkClusterIsRunning(resp.Cluster, nil, false); notRunning {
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
			fmt.Sprintf("could not verify %s with the stored login credentials of %s; keeping the current state. If login_password was rotated, apply the new database_connection. Error: %s",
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

// deletePrecheck resolves the connection for a Delete. gone=true means the cluster
// no longer exists, so there is nothing left to remove.
func deletePrecheck(ctx context.Context, api cluster.IClusterAPI, d *schema.ResourceData) (*dbConnection, bool, diag.Diagnostics) {
	conn, diags := requireConnection(d)
	if diags != nil {
		return nil, false, diags
	}
	resp, err := api.Get(ctx, &cluster.GetReq{ClusterID: conn.ClusterID})
	if err != nil {
		return nil, false, genErrorDiag(conn.ClusterID, err)
	}
	if resp.Cluster == nil || resp.Cluster.ClusterState == cluster.ClusterStateReleased {
		return nil, true, nil
	}
	if diags, notRunning := checkClusterIsRunning(resp.Cluster, nil, true); notRunning {
		return nil, false, diags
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

// updateConnectionOnly is the Update of resources whose only in-place change is a
// new login: the new connection is simply saved to state.
func updateConnectionOnly(_ context.Context, _ *schema.ResourceData, _ interface{}) diag.Diagnostics {
	return nil
}
