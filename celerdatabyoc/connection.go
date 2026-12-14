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

// previousConnection returns the connection the state held before this update:
// the old db_connection, or with legacy=true the old cluster_id / login_user /
// login_password attributes of cluster_user. It returns nil when the state had no
// connection, e.g. right after an import.
func previousConnection(d *schema.ResourceData, legacy bool) *dbConnection {
	oldRaw, _ := d.GetChange(connectionKey)
	m, _ := oldRaw.(map[string]interface{})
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
