# fetch_grid_prices.py
import asyncio
import csv
import io
import zipfile
import datetime as dt
from typing import List, Dict, Optional, Tuple, Iterable

import ssl
import certifi
import aiohttp
import argparse
import random
import re
from sqlalchemy import and_, delete
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict

from database import init_db, get_async_session
from models import GridPrice

# SCE load aggregation point
NODES_TO_TRY = ["DLAP_SCE"]

# CAISO OASIS PRC_LMP requires version=12
OASIS_URL = (
    "https://oasis.caiso.com/oasisapi/SingleZip?"
    "queryname=PRC_LMP&version=12&market_run_id=DAM&node={node}&"
    "startdatetime={start}&enddatetime={end}&resultformat=6"
)

# TLS trust (Windows-friendly)
SSL_CTX = ssl.create_default_context(cafile=certifi.where())

# -------------------- time helpers --------------------

def utc_midnight(d: dt.date) -> dt.datetime:
    return dt.datetime(d.year, d.month, d.day, tzinfo=dt.timezone.utc)

def utc_naive(x: dt.datetime) -> dt.datetime:
    return x.astimezone(dt.timezone.utc).replace(tzinfo=None)

def fmt_for_oasis(x: dt.datetime) -> str:
    return x.strftime("%Y%m%dT%H:%M-0000")

def caiso_trade_window(day: dt.date) -> Tuple[dt.datetime, dt.datetime]:
    # Trade day = 07:00Z → 07:00Z next day
    start = utc_midnight(day) + dt.timedelta(hours=7)
    end = start + dt.timedelta(days=1)
    return start, end

# -------------------- HTTP with retry --------------------

async def http_get(session: aiohttp.ClientSession, url: str, *, max_retries: int = 8) -> bytes:
    delay = 6
    for attempt in range(1, max_retries + 1):
        resp = await session.get(url)
        try:
            if resp.status == 200:
                return await resp.read()
            if resp.status in (429, 500, 502, 503, 504):
                msg = await resp.text()
                jitter = random.uniform(0.0, 1.5)
                print(f"⚠️ HTTP {resp.status} (attempt {attempt}/{max_retries}). Backing off ~{delay + jitter:.1f}s. Details: {msg[:200]}")
                await asyncio.sleep(delay + jitter)
                delay = min(delay * 2, 60)
                continue
            body = await resp.text()
            raise RuntimeError(f"CAISO HTTP {resp.status}; body starts: {body[:200]}")
        finally:
            await resp.release()
    raise RuntimeError(f"Failed after {max_retries} retries (last code {resp.status}).")

def parse_invalid_request(data: bytes) -> str:
    try:
        return data.decode("utf-8", errors="ignore")[:600]
    except:
        return "<unreadable INVALID_REQUEST.xml>"

# -------------------- XML parsing (robust) --------------------

def _ln(tag: str) -> str:
    """namespace-agnostic localname"""
    return tag.split('}', 1)[-1] if '}' in tag else tag

def _walk(elem: ET.Element) -> Iterable[ET.Element]:
    yield elem
    for ch in elem:
        yield from _walk(ch)

TS_KEYS = [
    "INTERVALSTARTTIME_GMT",
    "INTERVAL_START_GMT",
    "STARTTIME_GMT",
    "INTERVALSTARTTIME",
]

def _build_ts_from_opr(row: Dict[str, str]) -> Optional[str]:
    # Fallback if explicit GMT start not present
    date = row.get("OPR_DATE") or row.get("TRADE_DATE") or row.get("OPR_DT")
    hour = row.get("OPR_HOUR") or row.get("OPR_HR")
    if not date or not hour:
        return None
    try:
        hr = int(hour)
        # Hour-ending → convert to hour-start
        hour_start = (hr - 1) % 24
        return f"{date}T{hour_start:02d}:00:00Z"
    except:
        return None

def _collect_fields(block: ET.Element) -> Dict[str, str]:
    """
    Flatten a block: gather text of all direct children (no matter ns), keyed by UPPER localname.
    """
    d: Dict[str, str] = {}
    for ch in block:
        key = _ln(ch.tag).upper()
        txt = (ch.text or "").strip()
        if txt:
            d[key] = txt
    return d

def _is_report_data(elem: ET.Element) -> bool:
    return _ln(elem.tag).upper() == "REPORT_DATA"

def parse_oasis_xml_rows(xml_bytes: bytes) -> List[Dict[str, str]]:
    """
    Deep, schema-tolerant parser:
      - find all REPORT_DATA blocks (any namespace)
      - keep only those with DATA_ITEM == LMP_PRC
      - timestamp = first present among TS_KEYS; else fallback from OPR_DATE/OPR_HOUR
      - value from VALUE (or LMP_PRC if VALUE missing)
    """
    rows: List[Dict[str, str]] = []
    root = ET.fromstring(xml_bytes)

    seen_report_data = 0
    key_counter = Counter()

    for rd in _walk(root):
        if not _is_report_data(rd):
            continue
        seen_report_data += 1
        d = _collect_fields(rd)
        for k in d.keys():
            key_counter[k] += 1

        if (d.get("DATA_ITEM", "") or "").upper() != "LMP_PRC":
            continue

        # timestamp
        ts = None
        for k in TS_KEYS:
            if k in d and d[k]:
                ts = d[k]
                break
        if not ts:
            ts = _build_ts_from_opr(d)

        # value in $/MWh
        val = d.get("VALUE") or d.get("LMP_PRC")

        if ts and val:
            if not ts.endswith("Z") and "+00:00" not in ts:
                ts += "Z"
            rows.append({"INTERVALSTARTTIME_GMT": ts, "LMP_PRC": val})

    if not rows:
        try:
            with open("oasis_failed.xml", "wb") as f:
                f.write(xml_bytes)
        except Exception:
            pass

        top_keys = ", ".join([f"{k}:{c}" for k, c in key_counter.most_common(12)]) or "<no REPORT_DATA found>"
        raise RuntimeError(
            "XML parsed no usable LMP rows.\n"
            f"REPORT_DATA blocks seen: {seen_report_data}\n"
            f"Top keys: {top_keys}\n"
            "Raw XML written to oasis_failed.xml"
        )

    return rows

# -------------------- ZIP / content handlers --------------------

async def _parse_csv_bytes(b: bytes) -> List[Dict[str, str]]:
    text = io.TextIOWrapper(io.BytesIO(b), encoding="utf-8", newline="")
    reader = csv.DictReader(text)
    return list(reader)

async def _parse_zip_bytes(b: bytes) -> Tuple[str, List[Dict[str, str]]]:
    """Return ('csv'|'xml', rows) from a ZIP payload, raising on INVALID_REQUEST."""
    try:
        z = zipfile.ZipFile(io.BytesIO(b))
    except zipfile.BadZipFile:
        sample = b[:1200].decode("utf-8", errors="ignore")
        raise RuntimeError(f"Non-zip response from CAISO. First bytes:\n{sample}")

    names = z.namelist()

    # INVALID_REQUEST details
    if names == ["INVALID_REQUEST.xml"] or any("INVALID_REQUEST" in n for n in names):
        with z.open(names[0]) as f:
            err = parse_invalid_request(f.read())
        raise RuntimeError(f"CAISO INVALID_REQUEST:\n{err}")

    # Prefer CSV if offered
    csv_names = [n for n in names if n.lower().endswith(".csv")]
    if csv_names:
        with z.open(csv_names[0]) as f:
            rows = await _parse_csv_bytes(f.read())
            if not rows:
                raise RuntimeError("CSV present but empty.")
            return "csv", rows

    # Fall back to XML
    xml_names = [n for n in names if n.lower().endswith(".xml")]
    if not xml_names:
        raise RuntimeError(f"ZIP had neither CSV nor XML. Names: {names}")

    with z.open(xml_names[0]) as f:
        xml_bytes = f.read()
    rows = parse_oasis_xml_rows(xml_bytes)
    return "xml", rows

# -------------------- Follow links fallback --------------------

URL_RE = re.compile(rb"https?://[^\s<>\"]+", re.IGNORECASE)

async def _follow_links_and_parse(session: aiohttp.ClientSession, xml_bytes: bytes) -> List[Dict[str, str]]:
    """
    Some OASIS XML files are wrappers that include one or more URLs to the real data.
    Extract URLs and try to fetch & parse each until one yields rows.
    """
    urls = set(m.group(0).decode("utf-8", errors="ignore") for m in URL_RE.finditer(xml_bytes))
    if not urls:
        return []

    print(f"🔗 Found {len(urls)} URL(s) in wrapper XML. Following...")
    for url in urls:
        try:
            blob = await http_get(session, url)
            # Try as ZIP first
            try:
                kind, rows = await _parse_zip_bytes(blob)
                print(f"ℹ️ Fetched linked ZIP ({kind})")
                if rows:
                    return rows
            except Exception:
                # Not a ZIP — try as CSV
                try:
                    rows = await _parse_csv_bytes(blob)
                    if rows:
                        print("ℹ️ Fetched linked CSV")
                        return rows
                except Exception:
                    # Not CSV — try as XML
                    try:
                        rows = parse_oasis_xml_rows(blob)
                        if rows:
                            print("ℹ️ Fetched linked XML")
                            return rows
                    except Exception as e_xml:
                        print(f"Link parse failed as XML: {e_xml}")
        except Exception as e:
            print(f"Link fetch failed: {url} -> {e}")
    return []

# -------------------- Main fetch --------------------

async def fetch_oasis_zip(start: dt.datetime, end: dt.datetime, node: str) -> List[Dict[str, str]]:
    url = OASIS_URL.format(node=node, start=fmt_for_oasis(start), end=fmt_for_oasis(end))
    timeout = aiohttp.ClientTimeout(total=120)
    conn = aiohttp.TCPConnector(ssl=SSL_CTX)
    headers = {"User-Agent": "ev-ocpp-backend/1.0 (+python aiohttp)"}

    async with aiohttp.ClientSession(timeout=timeout, connector=conn, trust_env=True, headers=headers) as s:
        data = await http_get(s, url)

        # Try to parse the initial ZIP
        try:
            kind, rows = await _parse_zip_bytes(data)
            print(f"ℹ️ Parsed {kind.upper()} from initial ZIP")
            return rows
        except RuntimeError as e:
            # If the ZIP contained XML but no rows, try link-follow fallback
            msg = str(e)
            if "XML parsed no usable LMP rows" in msg or "ZIP had neither CSV nor XML" in msg or "Non-zip response" in msg:
                # try scanning for URLs inside the bytes
                alt_rows = await _follow_links_and_parse(s, data if isinstance(data, bytes) else b"")
                if alt_rows:
                    return alt_rows
            # otherwise propagate the original error
            raise

async def fetch_oasis_rows(start: dt.datetime, end: dt.datetime) -> List[Dict[str, str]]:
    last_err = None
    for node in NODES_TO_TRY:
        try:
            print(f"→ Trying node {node}")
            rows = await fetch_oasis_zip(start, end, node)
            print(f"✓ Got {len(rows)} rows")
            return rows
        except Exception as e:
            last_err = e
            print(f"✗ Failed: {e}")
    raise RuntimeError(f"All nodes failed; last error: {last_err}")

# -------------------- DB write --------------------

def parse_interval_start(row: Dict[str, str]) -> Optional[dt.datetime]:
    ts = row.get("INTERVALSTARTTIME_GMT")
    if not ts:
        return None
    if ts.endswith("Z"):
        ts = ts.replace("Z", "+00:00")
    return dt.datetime.fromisoformat(ts)

def to_kwh_price(row: Dict[str, str]) -> Optional[float]:
    val = row.get("LMP_PRC")
    if not val:
        return None
    try:
        return float(val) / 1000.0
    except:
        return None

async def upsert_rows(rows: List[Dict[str, str]]):
    if not rows:
        return
    by_date: Dict[dt.date, List[Dict[str, str]]] = defaultdict(list)
    for r in rows:
        st = parse_interval_start(r)
        if st:
            by_date[st.date()].append(r)

    async with get_async_session() as s:
        for day, rlist in sorted(by_date.items()):
            ds = utc_naive(utc_midnight(day))
            de = utc_naive(utc_midnight(day + dt.timedelta(days=1)) - dt.timedelta(seconds=1))
            await s.execute(delete(GridPrice).where(and_(GridPrice.start_time >= ds, GridPrice.start_time <= de)))
            ins = 0
            for row in sorted(rlist, key=parse_interval_start):
                st = parse_interval_start(row)
                price = to_kwh_price(row)
                if st is None or price is None:
                    continue
                en = st + dt.timedelta(hours=1)
                s.add(GridPrice(start_time=utc_naive(st), end_time=utc_naive(en), price_per_kwh=price, active=True))
                ins += 1
            print(f"✅ Upserted {ins} rows for {day.isoformat()}")

# -------------------- CLI orchestration --------------------

async def run_for_day(day: dt.date):
    st, en = caiso_trade_window(day)
    print(f"⏬ Fetching day {day.isoformat()} window {st} → {en}")
    rows = await fetch_oasis_rows(st, en)
    await upsert_rows(rows)

async def main():
    parser = argparse.ArgumentParser(description="Fetch CAISO DAM (DLAP_SCE) prices into grid_prices.")
    parser.add_argument("--day", help="UTC trade day anchor (YYYY-MM-DD). Trade day is 07Z→07Z.")
    args = parser.parse_args()

    await init_db()

    if args.day:
        try:
            d = dt.date.fromisoformat(args.day)
        except ValueError:
            raise SystemExit("Invalid --day format. Use YYYY-MM-DD.")
        await run_for_day(d)
    else:
        now = dt.datetime.now(dt.timezone.utc)
        await run_for_day(now.date())
        try:
            await run_for_day((now + dt.timedelta(days=1)).date())
        except Exception as e:
            print(f"ℹ️ Tomorrow not ready: {e}")

    print("🎉 Done.")

if __name__ == "__main__":
    asyncio.run(main())
