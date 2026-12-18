---
page_title: "celerdatabyoc_cluster_role Resource - terraform-provider-celerdatabyoc"
subcategory: ""
description: |-
  Creates a role in the database of a CelerData cluster.
---

# celerdatabyoc_cluster_role

Creates a role in the database of a CelerData cluster. Grant privileges to the role with [celerdatabyoc_cluster_grant](./cluster_grant.md) and grant the role to users or other roles with [celerdatabyoc_cluster_role_grant](./cluster_role_grant.md).

The cluster must be in the **Running** state when the role is created or destroyed. If the cluster is not running, you can resume it by following the instructions provided in [Resume or suspend a cluster](../guides/resume_suspend_cluster.md).

Creating, updating or deleting it needs the **Edit cluster** privilege on the cluster; see [Database users, roles and grants](../index.md#database-users-roles-and-grants).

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

## Sharing db_connection

`celerdatabyoc_cluster_role`, `celerdatabyoc_cluster_grant`, `celerdatabyoc_cluster_role_grant`, `celerdatabyoc_cluster_user_default_roles` and `celerdatabyoc_cluster_user` all take the same `db_connection`. Define it once in a local and pass it to each resource, as in the examples above. Changing the login, for example after rotating the password, is then a one-line change, applied in place to every resource.

With several clusters, define one connection per cluster. To manage the same objects in every cluster, key the connections by a name and use `for_each`:

```terraform
locals {
  db_conns = {
    analytics = {
      cluster_id     = celerdatabyoc_elastic_cluster_v2.analytics.id
      login_user     = "admin"
      login_password = var.analytics_admin_password
    }
    reporting = {
      cluster_id     = celerdatabyoc_elastic_cluster_v2.reporting.id
      login_user     = "admin"
      login_password = var.reporting_admin_password
    }
  }
}

resource "celerdatabyoc_cluster_role" "etl" {
  for_each = local.db_conns

  db_connection = each.value
  role_name     = "etl_role"
}

resource "celerdatabyoc_cluster_role_grant" "etl_user" {
  for_each = local.db_conns

  db_connection = each.value
  role_name     = celerdatabyoc_cluster_role.etl[each.key].role_name
  to_user       = "etl_user"
}
```

Use names you choose as the keys, not cluster IDs: the keys of `for_each` must be known at plan time, while a cluster ID is not known until the cluster is created. The password variables can be marked `sensitive`.

`db_connection` is a sensitive value: it is hidden in plan output, but it is saved in the Terraform state of every resource that uses it. Keep the state in a remote backend with encryption and restricted access.

## Argument Reference

- `db_connection`: (Map of String, Sensitive) How to reach the database: `cluster_id` (the ID of the cluster resource), `login_user` and `login_password` (a database user that can manage roles, for example `admin`). All three keys are required. Every change updates in place: a new login is simply stored, and a new `cluster_id` moves the role to that cluster (see [Changing the cluster](#changing-the-cluster)).
- `role_name`: (String, Forces new resource) The name of the role.
- `deletion_policy`: (String) What a destroy does to the role: `DELETE` (default) drops it; `ABANDON` only removes the resource from the Terraform state and leaves the role in the database. See [Deleting](#deleting).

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
2. removes it from the old cluster with the old login, if the old cluster still exists and is running. If that is not possible, the apply succeeds with a warning and the old object is left in place. An old cluster that was deleted or released needs nothing. With `deletion_policy = "ABANDON"` this step is skipped and the old object is left in place.

The same applies to `celerdatabyoc_cluster_grant`, `celerdatabyoc_cluster_role_grant`, `celerdatabyoc_cluster_user_default_roles` and `celerdatabyoc_cluster_user`.

## Deleting

On destroy, with the default `deletion_policy = "DELETE"`:

- If the cluster no longer exists (deleted or released), there is nothing to remove and the resource is simply dropped from the state.
- If the cluster exists but is not **Running**, the destroy fails, because database objects can only be removed from a running cluster. See below for the ways around it.
- If the role was already dropped outside Terraform, the destroy succeeds.

With `deletion_policy = "ABANDON"` the destroy runs nothing on the cluster: the resource is only removed from the state, and the object stays in the database. (The refresh before a destroy still reads the cluster status.) Use it for objects that should outlive this configuration, or to destroy a stopped cluster together with its database objects in one `terraform destroy`. The setting is read from the state, so it must be applied before the destroy; applying it needs no access to the cluster and works while the cluster is stopped. `ABANDON` also applies when a change replaces the resource (for example a new `role_name`): the old object is left in the database.

To stop managing objects of a stopped cluster without changing their `deletion_policy`, replace their resource blocks with `removed` blocks (Terraform 1.7 or later) and apply:

```terraform
# The resource "celerdatabyoc_cluster_role" "etl" block is deleted; this takes its place.
removed {
  from = celerdatabyoc_cluster_role.etl

  lifecycle {
    destroy = false
  }
}
```

The plan shows the role as no longer managed by Terraform, and the apply removes it from the state without touching the cluster. The cluster resource can be deleted in the same apply, or destroyed afterwards. A `removed` block cannot sit next to a resource block with the same address, and for a resource with `for_each` or `count` it covers every instance. With older Terraform versions use `terraform state rm`.

Alternatively, resume the cluster and destroy again.

The same applies to the other database resources listed above.

## Notes

- The login credentials are stored in the Terraform state as sensitive values.
- When `login_password` is rotated outside Terraform, the next plan shows a warning ("login rejected") instead of failing, and the apply stores the new credentials.
- Destroying a role that is still granted to users also removes it from those users.

## See Also

- [celerdatabyoc_cluster_grant](./cluster_grant.md)
- [celerdatabyoc_cluster_role_grant](./cluster_role_grant.md)
- [celerdatabyoc_cluster_user](./cluster_user.md)
