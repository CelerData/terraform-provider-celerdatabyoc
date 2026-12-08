---
page_title: "celerdatabyoc_cluster_grant Resource - terraform-provider-celerdatabyoc"
subcategory: ""
description: |-
  Grants privileges on a database object to a role or user.
---

# celerdatabyoc_cluster_grant

Grants privileges to a role or a user on one object, or on all objects of a type, in the database of a CelerData cluster. The cluster must be in the **Running** state.

One resource manages one grant record: one grantee, one object (or all objects of the type) and one `with_grant_option` value. Use `for_each` for several objects.

The resource is **non-authoritative**: it grants, reads back and revokes only the privileges it declares. Privileges granted by other means are left alone. If a declared privilege is revoked outside Terraform, the next plan grants it again.

## Example Usage

```terraform
locals {
  db_conn = {
    cluster_id     = celerdatabyoc_elastic_cluster_v2.this.id
    login_user     = "admin"
    login_password = var.admin_password
  }
}

# GRANT SELECT, INSERT ON ALL TABLES IN DATABASE sales TO ROLE etl_role
resource "celerdatabyoc_cluster_grant" "etl_sales" {
  database_connection = local.db_conn
  role                = celerdatabyoc_cluster_role.etl.role_name
  object_type         = "table"
  database            = "sales"
  # No object_name: all tables in the database, including tables created later.
  privileges = ["SELECT", "INSERT"]
}

# GRANT USAGE ON WAREHOUSE default_warehouse TO ROLE etl_role
resource "celerdatabyoc_cluster_grant" "etl_wh" {
  database_connection = local.db_conn
  role                = celerdatabyoc_cluster_role.etl.role_name
  object_type         = "warehouse"
  object_name         = "default_warehouse"
  privileges          = ["USAGE"]
}

# GRANT CREATE TABLE ON DATABASE sales TO USER etl_user
resource "celerdatabyoc_cluster_grant" "etl_user_sales" {
  database_connection = local.db_conn
  user                = celerdatabyoc_cluster_user.etl.user_name
  object_type         = "database"
  object_name         = "sales"
  privileges          = ["CREATE TABLE"]
}

# GRANT SELECT ON ALL TABLES IN DATABASE <db> TO ROLE analyst_role, for several databases
resource "celerdatabyoc_cluster_grant" "analyst" {
  for_each = toset(["sales", "marketing"])

  database_connection = local.db_conn
  role                = celerdatabyoc_cluster_role.analyst.role_name
  object_type         = "table"
  database            = each.key
  privileges          = ["SELECT"]
}
```

## Argument Reference

- `database_connection`: (Map of String, Sensitive) `cluster_id`, `login_user` and `login_password`; see [celerdatabyoc_cluster_role](./cluster_role.md). Changing `cluster_id` forces a new resource; changing the login updates in place.
- `role`: (String, Forces new resource) The role that receives the privileges. Exactly one of `role` and `user` is set.
- `user`: (String, Forces new resource) The user that receives the privileges (host `%`). Exactly one of `role` and `user` is set.
- `object_type`: (String, Forces new resource) One of the object types below.
- `database`: (String, Forces new resource) The database of a `table`, `view` or `materialized_view`. Required for those types, empty for the others.
- `object_name`: (String, Forces new resource) The object. Leave it empty to grant on all objects of the type, including objects created later (`ON ALL TABLES IN DATABASE <database>`, `ON ALL DATABASES`, ...). For `object_type = "database"` it is the database name. Must be empty for `system`.
- `catalog`: (String, Forces new resource) Reserved. Databases, tables, views and materialized views are supported in `default_catalog` only; leave it empty.
- `privileges`: (Set of String) The privileges to grant. Case-insensitive, and an underscore may replace a space (`CREATE_TABLE` is `CREATE TABLE`). `ALL` is not supported; list the privileges.
- `with_grant_option`: (Boolean, Forces new resource) Grant `WITH GRANT OPTION`. Defaults to `false`.

### Object types and privileges

| `object_type` | `object_name` | Privileges |
|---|---|---|
| `system` | empty | `CREATE RESOURCE GROUP`, `CREATE RESOURCE`, `CREATE EXTERNAL CATALOG`, `PLUGIN`, `REPOSITORY`, `BLACKLIST`, `FILE`, `OPERATE`, `CREATE GLOBAL FUNCTION`, `CREATE STORAGE VOLUME`, `SECURITY` |
| `catalog` | catalog name, or empty for all catalogs | `USAGE`, `CREATE DATABASE`, `DROP`, `ALTER` |
| `database` | database name, or empty for all databases | `ALTER`, `DROP`, `CREATE TABLE`, `CREATE VIEW`, `CREATE FUNCTION`, `CREATE MATERIALIZED VIEW`, `CREATE PIPE`, `CREATE MASKING POLICY`, `CREATE ROW ACCESS POLICY` |
| `table` | table name, or empty for all tables in `database` | `ALTER`, `DROP`, `SELECT`, `INSERT`, `UPDATE`, `EXPORT`, `DELETE`, `REFRESH` |
| `view` | view name, or empty for all views in `database` | `SELECT`, `EXPORT`, `ALTER`, `DROP` |
| `materialized_view` | materialized view name, or empty for all in `database` | `SELECT`, `EXPORT`, `ALTER`, `REFRESH`, `DROP` |
| `warehouse` | warehouse name, or empty for all warehouses | `USAGE` |

The backend validates the object type and privileges; an unsupported combination fails the apply with the list of supported values.

## Attribute Reference

- `id`: The ID of this resource, `<cluster_id>/<role|user>/<grantee>/<object_type>/<catalog>/<database>/<object_name>/<with_grant_option>`.

## Import

```shell
# GRANT ... ON ALL TABLES IN DATABASE sales TO ROLE etl_role
terraform import celerdatabyoc_cluster_grant.etl_sales <cluster_id>/role/etl_role/table//sales//false
```

Names are URL path-escaped in the ID; empty fields stay empty. The import records which grant the resource manages, not its privileges: add `database_connection` and `privileges` to the configuration, and the next apply grants the declared privileges (granting one that is already granted changes nothing). Privileges granted on that record but not declared are left alone.

## Notes

- **Grant on all objects where you can.** A grant on a single table is lost when the table is dropped and recreated; the next apply grants it again. A grant on all tables in a database survives that.
- **The object must exist.** Granting on a missing database or table fails. Reference the resource that creates it, or use `depends_on`.
- **One record, one resource.** Do not manage the same privilege on the same object with two resources that differ only in `with_grant_option`: revoking one revokes both.
- **No exclusions.** StarRocks cannot exclude one table from a grant on all tables.
- If the grantee is dropped outside Terraform, the grant leaves the state; the next apply grants it again, which fails while the grantee does not exist. Destroying it in that state does nothing.
- The login credentials are stored in the Terraform state as sensitive values. After `login_password` is rotated outside Terraform, the next plan shows a warning instead of failing, and the apply stores the new credentials.

## See Also

- [celerdatabyoc_cluster_role](./cluster_role.md)
- [celerdatabyoc_cluster_role_grant](./cluster_role_grant.md)
- [celerdatabyoc_cluster_user](./cluster_user.md)
