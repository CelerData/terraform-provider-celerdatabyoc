package cluster

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"terraform-provider-celerdatabyoc/celerdata-sdk/client"
	"terraform-provider-celerdatabyoc/celerdata-sdk/config"
)

// databaseTestServer answers the OAuth token request and records the database call,
// replying with data (or with a plain 404 when notFound is set, like an older backend).
type databaseTestServer struct {
	method, path string
	body         map[string]interface{}
	data         interface{}
	notFound     bool
}

func newDatabaseTestAPI(t *testing.T, s *databaseTestServer) IClusterAPI {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/1.0/token" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"access_token":"t","token_type":"Bearer","expires_in":3600}`))
			return
		}
		s.method, s.path = r.Method, r.URL.Path
		s.body = map[string]interface{}{}
		_ = json.NewDecoder(r.Body).Decode(&s.body)
		if s.notFound {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"code": 20000, "data": s.data})
	}))
	t.Cleanup(srv.Close)
	cli, err := client.New(&config.Config{Host: srv.URL, ClientID: "id", ClientSecret: "secret", RetryTimeoutSeconds: 1})
	if err != nil {
		t.Fatal(err)
	}
	return NewClustersAPI(cli)
}

func TestDatabaseAPIs(t *testing.T) {
	ctx := context.Background()
	login := DatabaseUserInfo{UserName: "admin", Password: "pw"}
	roleReq := &DatabaseRoleReq{ClusterId: "c1", LoginUserInfo: login, RoleName: "etl"}
	privReq := &DatabasePrivilegesReq{ClusterId: "c1", LoginUserInfo: login, Grantee: DatabaseGrantee{Role: "etl"},
		Scope: DatabasePrivilegeScope{ObjectType: "database", ObjectName: "sales"}, Privileges: []string{"SELECT"}}
	roleGrantReq := &DatabaseRoleGrantReq{ClusterId: "c1", LoginUserInfo: login, RoleName: "etl", Grantee: DatabaseGrantee{User: "alice"}}
	defaultRolesReq := &SetDatabaseUserDefaultRolesReq{ClusterId: "c1", LoginUserInfo: login, UserName: "alice", Roles: []string{"etl"}}

	cases := []struct {
		name, method, path string
		data               interface{}
		call               func(IClusterAPI) (interface{}, error)
		want               interface{}
	}{
		{"create role", http.MethodPost, "/api/1.0/database/roles", nil,
			func(a IClusterAPI) (interface{}, error) { return nil, a.CreateDatabaseRole(ctx, roleReq) }, nil},
		{"drop role", http.MethodPost, "/api/1.0/database/roles/drop", nil,
			func(a IClusterAPI) (interface{}, error) { return nil, a.DropDatabaseRole(ctx, roleReq) }, nil},
		{"check role", http.MethodPost, "/api/1.0/database/roles/info", map[string]interface{}{"exist": true},
			func(a IClusterAPI) (interface{}, error) { return a.CheckDatabaseRole(ctx, roleReq) }, &DatabaseExistResp{Exist: true}},
		{"grant privileges", http.MethodPost, "/api/1.0/database/grants", nil,
			func(a IClusterAPI) (interface{}, error) { return nil, a.GrantDatabasePrivileges(ctx, privReq) }, nil},
		{"revoke privileges", http.MethodPost, "/api/1.0/database/grants/revoke", nil,
			func(a IClusterAPI) (interface{}, error) { return nil, a.RevokeDatabasePrivileges(ctx, privReq) }, nil},
		{"get privileges", http.MethodPost, "/api/1.0/database/grants/info", map[string]interface{}{"privileges": []string{"SELECT"}},
			func(a IClusterAPI) (interface{}, error) { return a.GetDatabasePrivileges(ctx, privReq) },
			&GetDatabasePrivilegesResp{Privileges: []string{"SELECT"}}},
		{"grant role", http.MethodPost, "/api/1.0/database/role-grants", nil,
			func(a IClusterAPI) (interface{}, error) { return nil, a.GrantDatabaseRole(ctx, roleGrantReq) }, nil},
		{"revoke role", http.MethodPost, "/api/1.0/database/role-grants/revoke", nil,
			func(a IClusterAPI) (interface{}, error) { return nil, a.RevokeDatabaseRole(ctx, roleGrantReq) }, nil},
		{"check role grant", http.MethodPost, "/api/1.0/database/role-grants/info", map[string]interface{}{"exist": true},
			func(a IClusterAPI) (interface{}, error) { return a.CheckDatabaseRoleGrant(ctx, roleGrantReq) }, &DatabaseExistResp{Exist: true}},
		{"set default roles", http.MethodPut, "/api/1.0/database/users/default-roles", nil,
			func(a IClusterAPI) (interface{}, error) {
				return nil, a.SetDatabaseUserDefaultRoles(ctx, defaultRolesReq)
			}, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := &databaseTestServer{data: tc.data}
			got, err := tc.call(newDatabaseTestAPI(t, srv))
			if err != nil {
				t.Fatalf("call failed: %v", err)
			}
			if srv.method != tc.method || srv.path != tc.path {
				t.Fatalf("request = %s %s, want %s %s", srv.method, srv.path, tc.method, tc.path)
			}
			if srv.body["cluster_id"] != "c1" {
				t.Fatalf("request body cluster_id = %v", srv.body["cluster_id"])
			}
			if tc.want != nil && !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("response = %+v, want %+v", got, tc.want)
			}
		})
		t.Run(tc.name+"/old backend", func(t *testing.T) {
			_, err := tc.call(newDatabaseTestAPI(t, &databaseTestServer{notFound: true}))
			if err == nil || !strings.Contains(err.Error(), "backend needs to be upgraded") {
				t.Fatalf("a 404 must say the backend needs an upgrade, got %v", err)
			}
		})
	}
}
