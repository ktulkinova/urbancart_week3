"""T7: the daily report that operations reads every morning."""
from __future__ import annotations

import datetime as dt



def build_report(conn, business_date: dt.date, expected: list[str], files: dict) -> dict:
    """T7. The report dict of DATASET.md §5."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT store_id, rows_loaded, rows_rejected, duplicates FROM urbancart.load_audit"
            " WHERE business_date = %s ORDER BY store_id",
            (business_date,),
        )
        audit = cur.fetchall()

        cur.execute(
            "SELECT reason, COUNT(*) FROM urbancart.rejects"
            " WHERE business_date = %s GROUP BY reason",
            (business_date,),
        )
        reasons = dict(cur.fetchall())

        cur.execute(
            "SELECT COALESCE(SUM(net_amount), 0) FROM urbancart.daily_store_sales"
            " WHERE business_date = %s",
            (business_date,),
        )
        net_amount = cur.fetchone()[0]
    conn.commit()

    loaded = [row[0] for row in audit]
    missing = [store_id for store_id in expected if store_id not in loaded]
    ignored = [path.name for store_id, path in files.items() if store_id not in expected]

    return {
        "business_date": business_date.isoformat(),
        "expected_stores": sorted(expected),
        "loaded_stores": sorted(loaded),
        "missing_stores": sorted(missing),
        "ignored_files": sorted(ignored),
        "rows_loaded": sum(row[1] for row in audit),
        "rows_rejected": sum(row[2] for row in audit),
        "duplicates": sum(row[3] for row in audit),
        "rejects_by_reason": {reason: reasons[reason] for reason in sorted(reasons)},
        "net_amount": f"{net_amount:.2f}",
    }