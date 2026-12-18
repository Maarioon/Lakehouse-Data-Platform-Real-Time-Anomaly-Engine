"""Bronze -> Silver: dedupe and coerce."""
from __future__ import annotations

SCHEMA = {"event_id": str, "device": str, "value": float, "event_time": int}


def coerce(rec: dict):
    out = dict(rec)
    for k, t in SCHEMA.items():
        if k not in rec:
            return None, f"missing field {k}"
        try:
            out[k] = t(rec[k])
        except (TypeError, ValueError):
            return None, f"bad type for {k}"
    return out, None


def to_silver(bronze: list[dict]):
    best, rejects = {}, []
    for rec in bronze:
        row, why = coerce(rec)
        if row is None:
            rejects.append({"record": rec, "reason": why})
            continue
        cur = best.get(row["event_id"])
        if cur is None or row["event_time"] > cur["event_time"]:
            best[row["event_id"]] = row
    return sorted(best.values(), key=lambda r: r["event_time"]), rejects
