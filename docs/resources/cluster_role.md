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

Every database resource takes the same `db_connection`, so define it once in a local:

```terraform
locals {
  db_conn = {
    cluster_id     = celerdatabyoc_elastic_cluster_v2.this.id
    login_user     = "admin"
    login_password = var.admin_password
  }
}

resource "celerdatabyoc_cluster_role" "etl" {
  db_connection = local.db_conn
  role_name     = "etl_role"
}
```

Several roles with `for_each`:

```terraform
resource "celerdatabyoc_cluster_role" "this" {
  for_each = toset(["etl_role", "analyst_role"])

  db_connection = local.db_conn
  role_name     = each.key
}
```

## Argument Reference

- `db_connection`: (Map of String, Sensitive) How to reach the database: `cluster_id` (the ID of the cluster resource), `login_user` and `login_password` (a database user that can manage roles, for example `admin`). All three keys are required. Every change updates in place: a new login is simply stored, and a new `cluster_id` moves the role to that cluster (see [Changing the cluster](#changing-the-cluster)).
- `role_name`: (String, Forces new resource) The name of the role.

## Attribute Reference

- `id`: The ID of this resource, `<cluster_id>/<role_name>`.

## Import

```shell
terraform import celerdatabyoc_cluster_role.etl <cluster_id>/etl_role
```

Names are URL path-escaped in the ID (for example `/` is `%2F`). After the import, add `db_connection` to the configuration; until it is applied the resource is not refreshed.

## Changing the cluster

A change of `cluster_id` never replaces the resource; the plan shows an in-place update. This also covers a `cluster_id` that is unknown at plan time, for example because the cluster is being replaced or the ID comes from a data source: if it turns out to be the same cluster, nothing is changed. When the cluster did change, the apply:

1. creates the object in the new cluster, which must be **Running** (if this fails, the state keeps the old cluster and the next apply tries again);
2. removes it from the old cluster with the old login, if the old cluster still exists and is running. If that is not possible, the apply succeeds with a warning and the old object is left in place. An old cluster that was deleted or released needs nothing.

The same applies to `celerdatabyoc_cluster_grant`, `celerdatabyoc_cluster_role_grant`, `celerdatabyoc_cluster_user_default_roles` and `celerdatabyoc_cluster_user`.

## Deleting

On destroy:

- If the cluster no longer exists (deleted or released), there is nothing to remove and the resource is simply dropped from the state.
- If the cluster exists but is not **Running**, the destroy fails. Resume the cluster first, or remove the resource from the state with `terraform state rm` if it should be left alone.
- If the role was already dropped outside Terraform, the destroy succeeds.

The same applies to the other database resources listed above.

## Notes

- The login credentials are stored in the Terraform state as sensitive values.
- When `login_password` is rotated outside Terraform, the next plan shows a warning ("login rejected") instead of failing, and the apply stores the new credentials.
- Destroying a role that is still granted to users also removes it from those users.

## See Also

- [celerdatabyoc_cluster_grant](./cluster_grant.md)
- [celerdatabyoc_cluster_role_grant](./cluster_role_grant.md)
- [celerdatabyoc_cluster_user](./cluster_user.md)
