---
page_title: "celerdatabyoc_cluster_user_default_roles Resource - terraform-provider-celerdatabyoc"
subcategory: ""
description: |-
  Sets the roles a database user activates at login.
---

# celerdatabyoc_cluster_user_default_roles

Sets the default roles of a database user in a CelerData cluster (`SET DEFAULT ROLE`): the roles activated when the user logs in. The cluster must be in the **Running** state. Creating, updating or deleting it needs the **Edit cluster** privilege on the cluster; see [Database users, roles and grants](../index.md#database-users-roles-and-grants).

A default role must already be granted to the user. Reference the [celerdatabyoc_cluster_role_grant](./cluster_role_grant.md) resources that grant the roles, so Terraform creates the grants first.

## Example Usage

```terraform
locals {
  db_conn = {
    cluster_id     = celerdatabyoc_elastic_cluster_v2.this.id
    login_user     = "admin"
    login_password = var.admin_password
  }
}

resource "celerdatabyoc_cluster_user" "etl" {
  db_connection = local.db_conn
  user_name     = "etl_user"
  user_password = var.etl_password
}

resource "celerdatabyoc_cluster_role" "etl" {
  db_connection = local.db_conn
  role_name     = "etl_role"
}

resource "celerdatabyoc_cluster_role_grant" "etl_user" {
  db_connection = local.db_conn
  role_name     = celerdatabyoc_cluster_role.etl.role_name
  to_user       = celerdatabyoc_cluster_user.etl.user_name
}

# SET DEFAULT ROLE etl_role TO etl_user
resource "celerdatabyoc_cluster_user_default_roles" "etl" {
  db_connection = local.db_conn
  user_name     = celerdatabyoc_cluster_role_grant.etl_user.to_user
  roles         = [celerdatabyoc_cluster_role_grant.etl_user.role_name]
}
```

## Argument Reference

- `db_connection`: (Map of String, Sensitive) `cluster_id`, `login_user` and `login_password`; see [celerdatabyoc_cluster_role](./cluster_role.md). Every change updates in place; a new `cluster_id` moves the default roles to that cluster. See [Changing the cluster](./cluster_role.md#changing-the-cluster) and [Deleting](./cluster_role.md#deleting).
- `user_name`: (String, Forces new resource) The user.
- `roles`: (Set of String) The roles activated at login. At least one; each must be granted to the user.
- `deletion_policy`: (String) What a destroy does to the default roles: `DELETE` (default) resets them to none; `ABANDON` only removes the resource from the Terraform state. See [Deleting](./cluster_role.md#deleting).

## Attribute Reference

- `id`: The ID of this resource, `<cluster_id>/<user_name>`.

## Import

```shell
terraform import celerdatabyoc_cluster_user_default_roles.etl <cluster_id>/etl_user
```

Names are URL path-escaped in the ID. Add `db_connection` and `roles` to the configuration after the import.

## Notes

- The resource is authoritative for the user's default roles: a default role set outside Terraform shows up as a change, and the next apply sets the declared roles again.
- Reading the default roles runs `SHOW CREATE USER`. If the login in `db_connection` is not allowed to, the plan shows a warning and keeps the current state instead of refreshing it.
- Destroying the resource sets the user's default role to `NONE`. Nothing is done if the user no longer exists.

## See Also

- [celerdatabyoc_cluster_user](./cluster_user.md)
- [celerdatabyoc_cluster_role_grant](./cluster_role_grant.md)
