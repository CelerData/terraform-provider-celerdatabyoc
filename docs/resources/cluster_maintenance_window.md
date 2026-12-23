---
page_title: "celerdatabyoc_cluster_maintenance_window Resource - terraform-provider-celerdatabyoc"
subcategory: ""
description: |-
  Manages a recurring maintenance window in which CelerData applies pending AMI patches, StarRocks patches, or both to a cluster.
---

# celerdatabyoc_cluster_maintenance_window

Manages a recurring maintenance window in which CelerData applies pending
patches to a cluster. A cluster can receive two kinds of patch:

- **AMI patches** replace the cluster's machine image (operating system and
  packages). The StarRocks version does not change.
- **StarRocks patches** upgrade StarRocks to the latest patch version on the
  cluster's current major.minor line (for example `3.3.x` to the newest
  `3.3.y`). A patch version can include fixes and behavior changes beyond the
  security fix that prompted it.

`patch_scope` sets which of these a window runs. It defaults to `AMI_ONLY`, so
a window never upgrades StarRocks unless you allow it. When a window allows
both kinds and both are due, the AMI patch runs first, then the StarRocks
patch, as two separate operations. A pending patch that no enabled window of
the cluster allows is not applied automatically; it waits until you apply or
schedule it in the CelerData Cloud console.

~> **Note:** Test a StarRocks patch version on a non-production cluster before
setting `patch_scope` to `STARROCKS_ONLY` or `AMI_AND_STARROCKS` on a
production cluster.

A window is scoped to one cluster. A cluster can have several windows, each
managed as its own resource; for each pending patch the scheduler uses the
earliest enabled window whose `patch_scope` allows it. All windows of a
cluster must share one `window_type`: once the first window is `WEEKLY`, every
further window on that cluster must be `WEEKLY` too (likewise for `MONTHLY`).
A mismatch is reported at plan time when the cluster already exists, otherwise
on apply. Deleting the resource deletes the window; pending patches then wait
for another enabled window that allows them, or for a manual apply.

Windows created before `patch_scope` existed now run AMI patches only, so they
no longer upgrade StarRocks. Configurations that do not set `patch_scope` show
no plan change after upgrading the provider, even though the window's behavior
did change. To keep a window applying StarRocks patches as it did before, set
`patch_scope = "AMI_AND_STARROCKS"`.

Terraform owns `patch_scope` for the windows it manages. A configuration that
omits it enforces `AMI_ONLY`, so a scope changed in the CelerData Cloud console
is set back on the next `terraform apply` unless the configuration sets the
same value.

If CelerData does not report `patch_scope` for a window, the provider records
`AMI_ONLY` and shows a warning, because that backend does not enforce the
setting.

## Example Usage

```terraform
# AMI patches only (the default): StarRocks is never upgraded by this window.
resource "celerdatabyoc_cluster_maintenance_window" "weekly" {
  cluster_id  = celerdatabyoc_elastic_cluster_v2.prod.id
  window_type = "WEEKLY"
  day_of_week = "SUNDAY"
  start_time  = "02:00"
  end_time    = "05:00"
  timezone    = "America/Los_Angeles"
}

# A window on a staging cluster that also allows StarRocks patches, so new
# StarRocks patch versions reach staging before production.
resource "celerdatabyoc_cluster_maintenance_window" "staging" {
  cluster_id  = celerdatabyoc_elastic_cluster_v2.staging.id
  window_type = "WEEKLY"
  day_of_week = "WEDNESDAY"
  start_time  = "01:00"
  end_time    = "04:00"
  timezone    = "America/Los_Angeles"
  enabled     = true
  patch_scope = "AMI_AND_STARROCKS"
}
```

## Argument Reference

**Required**

- `cluster_id`: (String, ForceNew) ID of the cluster the window applies to.
  Changing it recreates the window.
- `window_type`: (String) Recurrence of the window. One of `WEEKLY`, `MONTHLY`.
  Must match the type of every other window on the cluster. A cluster's only
  window can be changed to the other type in place; to switch a cluster with
  several windows, remove the others first.
- `start_time`: (String) Window start as `HH:mm` (zero-padded, 24-hour) in `timezone`.
- `end_time`: (String) Window end as `HH:mm` in `timezone`. Must be at least
  120 minutes after `start_time` on the same day.

**Optional**

- `day_of_week`: (String) Weekday the window recurs on, one of `MONDAY`,
  `TUESDAY`, `WEDNESDAY`, `THURSDAY`, `FRIDAY`, `SATURDAY`, `SUNDAY`.
  Required when `window_type` is `WEEKLY`; must not be set otherwise.
- `day_of_month`: (Integer) Day of the month, `1` through `31`. Required when
  `window_type` is `MONTHLY`; must not be set otherwise. In months shorter
  than that day (e.g. `31` in February), the window falls on the last day of
  the month instead of being skipped.
- `timezone`: (String) IANA time zone name the times are interpreted in.
  Defaults to `UTC`.
- `enabled`: (Boolean) Whether the scheduler may run patches in this window.
  Defaults to `true`. A disabled window is kept but never used.
- `patch_scope`: (String) Which pending patches this window may run. Defaults
  to `AMI_ONLY`. Can be changed in place.
  - `AMI_ONLY`: AMI patches only, which replace the cluster's machine image
    (operating system and packages).
  - `STARROCKS_ONLY`: StarRocks patches only, which upgrade StarRocks to the
    latest patch version on the cluster's current major.minor line and can
    include fixes and behavior changes beyond the security fix.
  - `AMI_AND_STARROCKS`: both. When both are due, the AMI patch runs first,
    then the StarRocks patch, as two separate operations.

  Patches that no enabled window allows wait for a manual apply in the
  console. Test a StarRocks patch version on a non-production cluster before
  allowing StarRocks patches on production.

## Attribute Reference

In addition to the arguments above, this resource exports:

- `id`: (String) `<cluster_id>:<window_id>`.
- `window_id`: (String) The window ID assigned by CelerData.

## Import

Maintenance windows can be imported with `<cluster_id>:<window_id>`. Window IDs
can be listed with `GET /api/1.0/clusters/<cluster_id>/maintenance-windows`.

```shell
terraform import celerdatabyoc_cluster_maintenance_window.weekly <cluster_id>:<window_id>
```
