---
page_title: "celerdatabyoc_cluster_role_grant Resource - terraform-provider-celerdatabyoc"
subcategory: ""
description: |-
  Grants a role to a database user or to another role.
---

# celerdatabyoc_cluster_role_grant

Grants a role to a database user (`GRANT role TO USER`) or to another role (`GRANT role TO ROLE`) in a CelerData cluster. The cluster must be in the **Running** state. Creating, updating or deleting it needs the **Edit cluster** privilege on the cluster; see [Database users, roles and grants](../index.md#database-users-roles-and-grants).

## Example Usage

```terraform
locals {
  db_conn = {
    cluster_id     = celerdatabyoc_elastic_cluster_v2.this.id
    login_user     = "admin"
    login_password = var.admin_password
  }
}

# GRANT etl_role TO USER etl_user
resource "celerdatabyoc_cluster_role_grant" "etl_user" {
  db_connection = local.db_conn
  role_name     = celerdatabyoc_cluster_role.etl.role_name
  to_user       = celerdatabyoc_cluster_user.etl.user_name
}

# GRANT etl_role TO ROLE platform_role
resource "celerdatabyoc_cluster_role_grant" "etl_platform" {
  db_connection = local.db_conn
  role_name     = celerdatabyoc_cluster_role.etl.role_name
  to_role       = celerdatabyoc_cluster_role.platform.role_name
}
```

## Argument Reference

- `db_connection`: (Map of String, Sensitive) `cluster_id`, `login_user` and `login_password`; see [celerdatabyoc_cluster_role](./cluster_role.md). Every change updates in place; a new `cluster_id` moves the grant to that cluster. See [Changing the cluster](./cluster_role.md#changing-the-cluster) and [Deleting](./cluster_role.md#deleting).
- `role_name`: (String, Forces new resource) The role being granted.
- `to_user`: (String, Forces new resource) The user that receives the role (`TO USER`, host `%`). Exactly one of `to_user` and `to_role` is set.
- `to_role`: (String, Forces new resource) The role that receives the role (`TO ROLE`); it inherits the privileges of `role_name`. Exactly one of `to_user` and `to_role` is set.
- `deletion_policy`: (String) What a destroy does to the role grant: `DELETE` (default) revokes it; `ABANDON` only removes the resource from the Terraform state. See [Deleting](./cluster_role.md#deleting).

## Attribute Reference

- `id`: The ID of this resource, `<cluster_id>/<role_name>/user/<to_user>` or `<cluster_id>/<role_name>/role/<to_role>`.

## Import

```shell
terraform import celerdatabyoc_cluster_role_grant.etl_user <cluster_id>/etl_role/user/etl_user
```

Names are URL path-escaped in the ID. Add `db_connection` to the configuration after the import.

## Notes

- A granted role is not active at login unless it is one of the user's default roles (see [celerdatabyoc_cluster_user_default_roles](./cluster_user_default_roles.md)) or the user runs `SET ROLE`.
- If the role or the grantee is dropped outside Terraform, the next plan recreates the grant (and fails if the role or grantee no longer exists).

## See Also

- [celerdatabyoc_cluster_role](./cluster_role.md)
- [celerdatabyoc_cluster_user](./cluster_user.md)
