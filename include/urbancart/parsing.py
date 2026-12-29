"""T3: parse the POS values. Every function raises ValueError for a value it can't accept."""
from __future__ import annotations

import datetime as dt
from decimal import Decimal
from zoneinfo import ZoneInfo
import re

TZ = ZoneInfo("Asia/Tashkent")
num = re.compile(r"-?[0-9]+([.,][0-9]+)?")

def parse_sold_at(text: str) -> dt.datetime:
    if len(text) < 19:
        raise ValueError
    if "T" in text:
        return dt.datetime.strptime(text, "%Y-%m-%dT%H:%M:%S%z").astimezone(TZ)
    if "." in text:
        return dt.datetime.strptime(text, "%d.%m.%Y %H:%M:%S").replace(tzinfo=TZ)
    return dt.datetime.strptime(text, "%Y-%m-%d %H:%M:%S").replace(tzinfo=TZ)



def business_date_of(ts: dt.datetime) -> dt.date:
    local = ts.astimezone(TZ)
    return (local - dt.timedelta(hours=4)).date()


def parse_decimal(text: str) -> Decimal:
    if not num.fullmatch(text):
        raise ValueError
    return Decimal(text.replace(",", "."))



def parse_qty(text: str, unit: str) -> Decimal:
   qty = parse_decimal(text)
   if qty == 0:
        raise ValueError
   if unit == "pcs" and qty % 1 != 0:
        raise ValueError
   return qty



def parse_price(text: str) -> Decimal:
    price = parse_decimal(text)
    if price <= 0:
        raise ValueError
    return price

def parse_discount(text: str) -> Decimal:
    if text == "":
        return Decimal("0")
    if text.endswith("%"):
        discount = parse_decimal(text[:-1]) / 100
    else:
        discount = parse_decimal(text)
    if discount < 0 or discount >= 1:
        raise ValueError
    return discount