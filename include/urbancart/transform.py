"""T4: read one POS file into valid rows and rejects."""
from __future__ import annotations

import csv
import datetime as dt
from dataclasses import dataclass, field
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

from . import parsing


@dataclass
class Batch:
    """The result of reading one POS file (given: don't change it)."""
    file_name: str
    rows: list[dict] = field(default_factory=list)       # valid, de-duplicated lines
    rejects: list[tuple[int, str]] = field(default_factory=list)   # (line_number, reason)
    rows_read: int = 0
    duplicates: int = 0


def load_catalog(landing_dir) -> dict[str, str]:
    """sku -> unit ('pcs' or 'kg'). Given."""
    with open(Path(landing_dir) / "catalog" / "products.csv", newline="", encoding="utf-8") as f:
        return {r["sku"].strip().upper(): r["unit"].strip() for r in csv.DictReader(f)}


def read_sales_file(path, business_date: dt.date, catalog: dict[str, str]) -> Batch:
    path = Path(path)
    batch = Batch(file_name=path.name)
    seen = set()
    with open(path, newline="", encoding="utf-8") as file:
        header = file.readline()
        delimiter = ";" if ";" in header else ","
        file.seek(0)
        reader = csv.DictReader(file, delimiter=delimiter)
        for row in reader:
            batch.rows_read += 1
            line = reader.line_num
            try:
                sold = parsing.parse_sold_at(row["sold_at"])
            except ValueError:
                batch.rejects.append((line, "BAD_TIMESTAMP"))
                continue
            if parsing.business_date_of(sold) != business_date:
                batch.rejects.append((line, "WRONG_DATE"))
                continue 
            sku = row["sku"].replace(" ", "").upper()
            if sku not in catalog:
                batch.rejects.append((line, "UNKNOWN_SKU"))
                continue
            try:
                qty = parsing.parse_qty(row["qty"], catalog[sku])
            except ValueError:
                batch.rejects.append((line, "BAD_QTY"))
                continue
            try:
                price = parsing.parse_price(row["unit_price"])
            except ValueError:
                batch.rejects.append((line, "BAD_PRICE"))
                continue
            try:
                discount = parsing.parse_discount(row["discount"])
            except ValueError:
                batch.rejects.append((line, "BAD_DISCOUNT"))
                continue
            key = (row["receipt_id"], int(row["line_no"]))
            if key in seen:
                batch.duplicates += 1
                continue
            seen.add(key)

            amount = qty * price * (1 - discount)
            batch.rows.append({
                "receipt_id": row["receipt_id"],
                "line_no": int(row["line_no"]),
                "sold_at": sold,
                "sku": sku,
                "qty": qty,
                "unit_price": price,
                "discount": discount,
                "amount": amount.quantize(Decimal("0.01"), ROUND_HALF_UP),
                "payment": row["payment"].upper(),
            })   
    return batch
