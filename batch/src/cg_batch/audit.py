"""Write-Audit-Publish gate of silver.trades (BAT-16). Pure: the job measures the branch, this decides."""

from collections.abc import Iterable, Mapping


def merge_metrics(report: Iterable[Mapping], branch: Mapping) -> dict:
    """quality_report entries of the run + one row measured on the audit branch → metrics of `failures`."""
    rows = list(report)
    return {
        "rows_in": sum(r["records_in"] for r in rows),
        "rows_rejected": sum(sum(r["rejected"].values()) for r in rows),
        "rows_valid": sum(r["records_valid"] for r in rows),
        "usd_missing": sum(r["usd_missing"] for r in rows),
    } | {k: int(v or 0) for k, v in branch.items()}


def failures(m: Mapping, limits: Mapping) -> list[str]:
    """Why the branch must not be published; empty = publish."""
    out = []
    if m["duplicate_ids"]:
        out.append(f"{m['duplicate_ids']} duplicate event_id")
    if m["bad_values"]:
        out.append(f"{m['bad_values']} rows with a non-positive, infinite or NaN price/qty")
    if m["branch_rows"] < m["main_rows"]:
        out.append(f"rows lost: {m['main_rows']} published, {m['branch_rows']} after the merge")
    for name, part, whole, limit in (
        ("rejected", m["rows_rejected"], m["rows_in"], limits["max_reject_ratio"]),
        ("without USD price", m["usd_missing"], m["rows_valid"], limits["max_usd_missing_ratio"]),
    ):
        if whole and part / whole > float(limit):
            out.append(f"{part}/{whole} rows {name} (limit {float(limit):.1%})")
    return out
