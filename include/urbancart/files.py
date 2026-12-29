"""T1-T2: find the POS files of a business day and decide whether enough stores have arrived."""
from __future__ import annotations

import datetime as dt
from pathlib import Path
import re
import csv

file_name = re.compile(r"([a-z]+\d+)(?:_v(\d+))?\.csv", re.IGNORECASE)

def list_sales_files(landing_dir, business_date: dt.date) -> dict[str, Path]:
    """T1. {store_id: path} of the files that count for this business day (DATASET.md §2)."""
    folder = Path(landing_dir) / "sales" / business_date.isoformat()
    if not folder.is_dir():
        return {}
    files = {}
    num_versions = {}
    for path in sorted(folder.iterdir()):
        if path.stat().st_size == 0:
            continue

        match = file_name.fullmatch(path.name)
        if not match:
            continue
        store_id = match.group(1).upper()
        version = int(match.group(2) or 1)
        if store_id not in files or version > num_versions[store_id]:
            files[store_id] = path
            num_versions[store_id] = version
    return files


def expected_stores(landing_dir, business_date: dt.date) -> list[str]:
    day = business_date.isoformat()
    store = []
    with open(Path(landing_dir) / "stores.csv", encoding="utf-8") as file:
        for row in csv.DictReader(file):
            is_opened = row["opened_on"] <= day
            not_closed = row["closed_on"] == "" or day < row["closed_on"]
            if is_opened and not_closed:
                store.append(row["store_id"])
    return sorted(store)

def sales_ready(landing_dir, business_date: dt.date, min_share: float) -> bool:
    """T2. True when files from at least `min_share` of the expected stores have arrived."""
    expected = expected_stores(landing_dir, business_date)
    if not expected:
        return True
    arrived = list_sales_files(landing_dir, business_date)
    count = 0
    for store_id in expected:
        if store_id in arrived:
            count = count + 1
    return count / len(expected) >= min_share