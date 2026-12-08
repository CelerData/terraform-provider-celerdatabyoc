---
page_title: "celerdatabyoc_cluster_role Resource - terraform-provider-celerdatabyoc"
subcategory: ""
description: |-
  Creates a role in the database of a CelerData cluster.
---

# celerdatabyoc_cluster_role

Creates a role in the database of a CelerData cluster. Grant privileges to the role with [celerdatabyoc_cluster_grant](./cluster_grant.md) and grant the role to users or other roles with [celerdatabyoc_cluster_role_grant](./cluster_role_grant.md).

The cluster must be in the **Running** state when the role is created or destroyed. If the cluster is not running, you can resume it by following the instructions provided in [Resume or suspend a cluster](../guides/resume_suspend_cluster.md).

## Example Usage

Every database resource takes the same `database_connection`, so define it once in a local:

```terraform
locals {
  db_conn = {
    cluster_id     = celerdatabyoc_elastic_cluster_v2.this.id
    login_user     = "admin"
    login_password = var.admin_password
  }
}

resource "celerdatabyoc_cluster_role" "etl" {
  database_connection = local.db_conn
  role_name           = "etl_role"
}
```

Several roles with `for_each`:

```terraform
resource "celerdatabyoc_cluster_role" "this" {
  for_each = toset(["etl_role", "analyst_role"])

  database_connection = local.db_conn
  role_name           = each.key
}
```

## Argument Reference

- `database_connection`: (Map of String, Sensitive) How to reach the database: `cluster_id` (the ID of the cluster resource), `login_user` and `login_password` (a database user that can manage roles, for example `admin`). All three keys are required. Changing `cluster_id` forces a new resource; changing the login updates in place.
  If any value of the map is unknown at plan time (for example the cluster is being replaced), the resource is replaced, because Terraform cannot tell which value changed. Keep `login_password` a known value (for example a variable) to avoid replacements.
- `role_name`: (String, Forces new resource) The name of the role.

## Attribute Reference

- `id`: The ID of this resource, `<cluster_id>/<role_name>`.

## Import

```shell
terraform import celerdatabyoc_cluster_role.etl <cluster_id>/etl_role
```

Names are URL path-escaped in the ID (for example `/` is `%2F`). After the import, add `database_connection` to the configuration; until it is applied the resource is not refreshed.

## Notes

- The login credentials are stored in the Terraform state as sensitive values.
- When `login_password` is rotated outside Terraform, the next plan shows a warning ("login rejected") instead of failing, and the apply stores the new credentials.
- Destroying a role that is still granted to users also removes it from those users.

## See Also

- [celerdatabyoc_cluster_grant](./cluster_grant.md)
- [celerdatabyoc_cluster_role_grant](./cluster_role_grant.md)
- [celerdatabyoc_cluster_user](./cluster_user.md)
