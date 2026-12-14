package celerdatabyoc

import (
	"fmt"
	"strings"

	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"

	"terraform-provider-celerdatabyoc/celerdata-sdk/service/cluster"
)

const (
	connectionKey              = "db_connection"
	connectionClusterIDKey     = "cluster_id"
	connectionLoginUserKey     = "login_user"
	connectionLoginPasswordKey = "login_password"
)

var connectionKeys = []string{connectionClusterIDKey, connectionLoginUserKey, connectionLoginPasswordKey}

// connectionSchema is the db_connection map shared by the database resources.
func connectionSchema(required bool) *schema.Schema {
	return &schema.Schema{
		Type:        schema.TypeMap,
		Required:    required,
		Optional:    !required,
		Sensitive:   true,
		Elem:        &schema.Schema{Type: schema.TypeString},
		Description: "Database connection: a map with cluster_id, login_user and login_password. Every change updates in place; a new cluster_id moves the object to that cluster.",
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

// resolveConnection reads db_connection, or cluster_user's legacy attributes.
// ok=false when neither is set (e.g. after an import).
func resolveConnection(d *schema.ResourceData) (*dbConnection, bool, error) {
	if raw, ok := d.GetOk(connectionKey); ok {
		m, _ := raw.(map[string]any)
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
			return nil, false, fmt.Errorf("db_connection is missing %s", strings.Join(missing, ", "))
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

// previousConnection returns the connection before this update (legacy: also
// cluster_user's old attributes), or nil if there was none.
func previousConnection(d *schema.ResourceData, legacy bool) *dbConnection {
	oldRaw, _ := d.GetChange(connectionKey)
	m, _ := oldRaw.(map[string]any)
	value := func(k string) string {
		if v, _ := m[k].(string); v != "" || !legacy {
			return v
		}
		old, _ := d.GetChange(k)
		v, _ := old.(string)
		return v
	}
	conn := &dbConnection{
		ClusterID:     value(connectionClusterIDKey),
		LoginUser:     value(connectionLoginUserKey),
		LoginPassword: value(connectionLoginPasswordKey),
	}
	if conn.ClusterID == "" {
		return nil
	}
	return conn
}

// isAuthError reports a login failure (MySQL 1045), not a missing privilege.
func isAuthError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "Error 1045") || strings.Contains(msg, "Access denied for user")
}
