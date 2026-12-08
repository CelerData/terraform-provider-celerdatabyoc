package celerdatabyoc

import (
	"context"
	"fmt"
	"strings"

	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"

	"terraform-provider-celerdatabyoc/celerdata-sdk/service/cluster"
)

const (
	connectionKey              = "database_connection"
	connectionClusterIDKey     = "cluster_id"
	connectionLoginUserKey     = "login_user"
	connectionLoginPasswordKey = "login_password"
)

var connectionKeys = []string{connectionClusterIDKey, connectionLoginUserKey, connectionLoginPasswordKey}

// connectionSchema is the database connection shared by the database resources:
// a map with cluster_id, login_user and login_password, usually built once in a
// local and passed to every resource.
func connectionSchema(required bool) *schema.Schema {
	return &schema.Schema{
		Type:        schema.TypeMap,
		Required:    required,
		Optional:    !required,
		Sensitive:   true,
		Elem:        &schema.Schema{Type: schema.TypeString},
		Description: "Database connection: a map with cluster_id, login_user and login_password. Changing cluster_id forces a new resource; changing the login updates in place.",
	}
}

type dbConnection struct {
	ClusterID     string
	LoginUser     string
	LoginPassword string
}

func (c *dbConnection) loginInfo() cluster.DatabaseUserInfo {
	return cluster.DatabaseUserInfo{UserName: c.LoginUser, Password: c.LoginPassword}
}

// resolveConnection reads the connection map, falling back to the legacy
// cluster_id / login_user / login_password attributes of cluster_user. It returns
// ok=false when neither is present, e.g. right after an import.
func resolveConnection(d *schema.ResourceData) (*dbConnection, bool, error) {
	if raw, ok := d.GetOk(connectionKey); ok {
		m, _ := raw.(map[string]interface{})
		var missing []string
		values := make(map[string]string, len(connectionKeys))
		for _, k := range connectionKeys {
			v, _ := m[k].(string)
			if v == "" {
				missing = append(missing, k)
			}
			values[k] = v
		}
		if len(missing) > 0 {
			return nil, false, fmt.Errorf("database_connection is missing %s", strings.Join(missing, ", "))
		}
		return &dbConnection{
			ClusterID:     values[connectionClusterIDKey],
			LoginUser:     values[connectionLoginUserKey],
			LoginPassword: values[connectionLoginPasswordKey],
		}, true, nil
	}
	user, _ := d.Get(connectionLoginUserKey).(string)
	if user == "" {
		return nil, false, nil
	}
	clusterID, _ := d.Get(connectionClusterIDKey).(string)
	password, _ := d.Get(connectionLoginPasswordKey).(string)
	return &dbConnection{ClusterID: clusterID, LoginUser: user, LoginPassword: password}, true, nil
}

func connectionClusterID(v interface{}) string {
	m, _ := v.(map[string]interface{})
	id, _ := m[connectionClusterIDKey].(string)
	return id
}

// forceNewOnConnectionCluster replaces the resource only when the cluster it lives
// in changes; a new login (password rotation) is an in-place update. legacyKey names
// a top-level cluster_id attribute that may hold the cluster instead of connection,
// so moving between the two on the same cluster does not replace the resource.
func forceNewOnConnectionCluster(legacyKey ...string) schema.CustomizeDiffFunc {
	return func(_ context.Context, d *schema.ResourceDiff, _ interface{}) error {
		if d.Id() == "" {
			return nil
		}
		oldConn, newConn := d.GetChange(connectionKey)
		oldID, newID := connectionClusterID(oldConn), connectionClusterID(newConn)
		newUnknown := !d.NewValueKnown(connectionKey)
		for _, k := range legacyKey {
			oldLegacy, newLegacy := d.GetChange(k)
			if oldID == "" {
				oldID, _ = oldLegacy.(string)
			}
			if newID == "" {
				newID, _ = newLegacy.(string)
			}
			newUnknown = newUnknown || !d.NewValueKnown(k)
		}
		if oldID == "" {
			// Nothing to compare against, e.g. right after an import.
			return nil
		}
		// A map with any unknown element is unknown as a whole, so a cluster being
		// replaced (its id unknown at plan time) shows up as no new cluster id at
		// all. Replace in that case too; an unknown login password is replaced as well,
		// since the two cannot be told apart.
		if !newUnknown && newID != "" && oldID == newID {
			return nil
		}
		if d.HasChange(connectionKey) {
			return d.ForceNew(connectionKey)
		}
		for _, k := range legacyKey {
			if d.HasChange(k) {
				return d.ForceNew(k)
			}
		}
		return nil
	}
}

// isAuthError reports a StarRocks login failure (MySQL error 1045), e.g. after the
// login password was rotated outside Terraform. A missing privilege ("Access
// denied; you need ...") is not a login failure and must surface as an error.
func isAuthError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "Error 1045") || strings.Contains(msg, "Access denied for user")
}
