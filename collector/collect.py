#!/usr/bin/env python3
"""AURUM FLOW cloud collector. Heavy downloads and parsing run on GitHub's hosted runner."""
from __future__ import annotations
import argparse, base64, csv, datetime as dt, gzip, hashlib, heapq, io, json, math, os, statistics, sys, time, zipfile
from collections import defaultdict
from pathlib import Path
from typing import Any
import requests
try:
    import orjson
except ImportError:
    orjson = None

SYMBOL = "XAUUSDT"
BYBIT_TRADES = "https://public.bybit.com/trading/{symbol}/{symbol}{date}.csv.gz"
BYBIT_BOOK = "https://quote-saver.bycsi.com/orderbook/linear/{symbol}/{date}_{symbol}_ob200.data.zip"
BYBIT_API = "https://api.bybit.com"
CFTC_URL = "https://publicreporting.cftc.gov/resource/72hh-3qpy.json"
FOOTPRINT_STEP = 0.10
CHUNK_SIZE = 4 * 1024 * 1024
TIMEOUT = (20, 180)
SESSION = requests.Session()
SESSION.headers.update({"User-Agent": "AURUM-FLOW/1.1 (personal market research; public data)"})


def utc_day(d: dt.date) -> tuple[int, int]:
    start = int(dt.datetime.combine(d, dt.time(), tzinfo=dt.timezone.utc).timestamp() * 1000)
    return start, start + 86_400_000 - 1


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for b in iter(lambda: f.read(1024 * 1024), b""):
            h.update(b)
    return h.hexdigest()


def safe_json(resp: requests.Response) -> dict[str, Any]:
    resp.raise_for_status()
    obj = resp.json()
    if not isinstance(obj, dict):
        raise RuntimeError("Respuesta JSON con estructura inesperada")
    return obj


def api_call(action: str, **payload: Any) -> dict[str, Any]:
    url = os.environ.get("AFLOW_WEBAPP_URL", "").strip()
    token = os.environ.get("AFLOW_UPLOAD_TOKEN", "").strip()
    if not url or not token:
        raise RuntimeError("Faltan AFLOW_WEBAPP_URL y/o AFLOW_UPLOAD_TOKEN en GitHub Secrets")
    data = {"action": action, **payload}
    r = SESSION.post(url, params={"token": token}, json=data, timeout=TIMEOUT)
    r.raise_for_status()
    try:
        out = r.json()
    except Exception as exc:
        raise RuntimeError(f"Apps Script no devolvió JSON: {r.text[:400]}") from exc
    if not out.get("ok"):
        raise RuntimeError(out.get("error", "Error desconocido en Apps Script"))
    return out


def download_if_available(url: str, dest: Path) -> tuple[bool, str]:
    """Stream file to the cloud runner. 404/403 is recorded as not currently available."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    for attempt in range(3):
        try:
            with SESSION.get(url, stream=True, timeout=TIMEOUT) as r:
                if r.status_code in (403, 404):
                    return False, f"HTTP {r.status_code}: archivo todavía no disponible o acceso restringido"
                r.raise_for_status()
                with tmp.open("wb") as f:
                    for chunk in r.iter_content(1024 * 1024):
                        if chunk:
                            f.write(chunk)
            if tmp.stat().st_size == 0:
                tmp.unlink(missing_ok=True)
                return False, "Archivo vacío"
            tmp.replace(dest)
            return True, f"descargado ({dest.stat().st_size:,} bytes)"
        except requests.RequestException as exc:
            tmp.unlink(missing_ok=True)
            if attempt == 2:
                return False, str(exc)[:300]
            time.sleep(2 ** attempt)
    return False, "fallo de descarga"


def upload_file(path: Path, date_s: str, kind: str) -> dict[str, Any]:
    size = path.stat().st_size
    digest = sha256_file(path)
    part_count = max(1, math.ceil(size / CHUNK_SIZE))
    parts = []
    with path.open("rb") as f:
        for idx in range(1, part_count + 1):
            raw = f.read(CHUNK_SIZE)
            encoded = base64.b64encode(raw).decode("ascii")
            name = f"{kind}__part{idx:04d}of{part_count:04d}.bin"
            res = api_call("upload_part", date=date_s, kind=kind, filename=name,
                           part_index=idx, part_count=part_count,
                           original_filename=path.name, sha256=digest,
                           size=size, data_b64=encoded)
            parts.append({"name": name, "file_id": res.get("file_id"), "size": len(raw)})
            print(f"  Drive {kind}: parte {idx}/{part_count} ({len(raw):,} bytes)")
    return {"kind": kind, "original_filename": path.name, "size": size,
            "sha256": digest, "parts": parts}


def safe_float(v: Any, default: float = 0.0) -> float:
    try:
        n = float(v)
        return n if math.isfinite(n) else default
    except (TypeError, ValueError):
        return default


def process_trades(path: Path, outdir: Path) -> tuple[dict[str, Any], list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    minutes: dict[int, dict[str, Any]] = {}
    profile: dict[float, dict[str, float]] = defaultdict(lambda: {"buy": 0.0, "sell": 0.0, "count": 0})
    footprint: dict[int, dict[float, dict[str, float]]] = defaultdict(
        lambda: defaultdict(lambda: {"buy_volume": 0.0, "sell_volume": 0.0, "trades": 0})
    )
    sizes: list[float] = []
    total = buy = sell = rpi_vol = notional = 0.0
    rpi_count = 0
    first_ts = last_ts = None
    with gzip.open(path, "rt", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        required = {"timestamp", "side", "size", "price"}
        if not required.issubset(set(reader.fieldnames or [])):
            raise RuntimeError(f"CSV Time & Sales sin columnas requeridas. Cabecera: {reader.fieldnames}")
        for row in reader:
            ts = safe_float(row.get("timestamp"), -1)
            size = safe_float(row.get("size"), -1)
            price = safe_float(row.get("price"), -1)
            if ts < 0 or size < 0 or price <= 0:
                continue
            side = (row.get("side") or "").strip().lower()
            minute = int(ts // 60) * 60
            total += size
            notional += size * price
            sizes.append(size)
            first_ts = ts if first_ts is None else min(first_ts, ts)
            last_ts = ts if last_ts is None else max(last_ts, ts)
            is_rpi = str(row.get("RPI", "0")).strip().lower() in ("1", "true", "yes")
            if is_rpi:
                rpi_vol += size
                rpi_count += 1
            if side == "buy":
                buy += size
            elif side == "sell":
                sell += size
            m = minutes.get(minute)
            if m is None:
                m = {"time": minute, "open": price, "high": price, "low": price, "close": price,
                     "volume": 0.0, "buy_volume": 0.0, "sell_volume": 0.0,
                     "delta": 0.0, "trades": 0, "rpi_volume": 0.0, "notional": 0.0}
                minutes[minute] = m
            m["high"] = max(m["high"], price); m["low"] = min(m["low"], price); m["close"] = price
            m["volume"] += size; m["notional"] += size * price; m["trades"] += 1
            if side == "buy":
                m["buy_volume"] += size; m["delta"] += size
            elif side == "sell":
                m["sell_volume"] += size; m["delta"] -= size
            if is_rpi:
                m["rpi_volume"] += size
            px = round(price, 2)
            if side == "buy": profile[px]["buy"] += size
            elif side == "sell": profile[px]["sell"] += size
            profile[px]["count"] += 1
            # Footprint ladder bins trades into $0.10 price rows to reduce display noise.
            fpx = round(round(price / FOOTPRINT_STEP) * FOOTPRINT_STEP, 2)
            if side == "buy": footprint[minute][fpx]["buy_volume"] += size
            elif side == "sell": footprint[minute][fpx]["sell_volume"] += size
            footprint[minute][fpx]["trades"] += 1
    if not total:
        raise RuntimeError("El archivo de operaciones no contiene ejecuciones válidas")
    sizes.sort()
    q99 = sizes[min(len(sizes)-1, int(0.99 * len(sizes)))]
    large_path = outdir / "large_trades.csv.gz"
    large_count = large_vol = 0
    with gzip.open(path, "rt", encoding="utf-8-sig", newline="") as src, gzip.open(large_path, "wt", encoding="utf-8", newline="") as dst:
        reader = csv.DictReader(src)
        fields = ["timestamp", "side", "price", "size", "RPI", "trdMatchID"]
        writer = csv.DictWriter(dst, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        for row in reader:
            size = safe_float(row.get("size"), -1)
            if size >= q99 and size >= 0:
                writer.writerow(row); large_count += 1; large_vol += size
    minute_rows = [minutes[k] for k in sorted(minutes)]
    for m in minute_rows:
        m["vwap"] = m["notional"] / m["volume"] if m["volume"] else None
    profile_rows = []
    for price, v in sorted(profile.items()):
        profile_rows.append({"price": price, "buy_volume": v["buy"], "sell_volume": v["sell"],
                             "delta": v["buy"] - v["sell"], "trades": int(v["count"])})
    footprint_rows = []
    for ts_minute in sorted(footprint):
        for price_level, v in sorted(footprint[ts_minute].items()):
            footprint_rows.append({"time": ts_minute, "price": price_level,
                                   "buy_volume": v["buy_volume"], "sell_volume": v["sell_volume"],
                                   "delta": v["buy_volume"] - v["sell_volume"], "trades": int(v["trades"])})
    write_gzip_csv(outdir / "trades_1m.csv.gz", minute_rows)
    write_gzip_csv(outdir / "price_profile.csv.gz", profile_rows)
    write_gzip_csv(outdir / "footprint_1m.csv.gz", footprint_rows)
    summary = {"trade_count": sum(int(x["trades"]) for x in minute_rows), "buy_volume": buy,
               "sell_volume": sell, "total_volume": total, "delta": buy-sell,
               "delta_pct": (buy-sell)/total if total else 0, "rpi_volume": rpi_vol,
               "rpi_count": rpi_count, "vwap": notional/total if total else None,
               "large_trade_threshold_size_p99": q99, "large_trade_count_p99": large_count,
               "large_trade_volume_p99": large_vol, "first_trade_ts": first_ts,
               "last_trade_ts": last_ts, "active_minutes": len(minute_rows),
               "footprint_price_step": FOOTPRINT_STEP, "footprint_levels": len(footprint_rows)}
    return summary, minute_rows, profile_rows, footprint_rows


def write_gzip_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    fields = list(rows[0].keys())
    with gzip.open(path, "wt", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader(); w.writerows(rows)


def process_orderbook(path: Path, outdir: Path) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    bids: dict[float, float] = {}
    asks: dict[float, float] = {}
    last_bid_decrease: dict[float, int] = {}
    last_ask_decrease: dict[float, int] = {}
    minute: int | None = None
    second: int | None = None
    acc: dict[str, Any] | None = None
    rows: list[dict[str, Any]] = []
    snapshot_count = delta_count = 0

    def new_acc(m: int) -> dict[str, Any]:
        return {"time": m*60, "samples": 0, "mid_sum": 0.0, "spread_sum": 0.0,
                "imbalance_sum": 0.0, "bid10_sum": 0.0, "ask10_sum": 0.0,
                "bid_add": 0.0, "bid_decrease": 0.0, "ask_add": 0.0, "ask_decrease": 0.0,
                "bid_replenishments": 0, "ask_replenishments": 0,
                "bid_replenishment_qty": 0.0, "ask_replenishment_qty": 0.0,
                "updates": 0, "bid_wall_price": None, "bid_wall_qty": 0.0,
                "ask_wall_price": None, "ask_wall_qty": 0.0}

    def sample() -> None:
        nonlocal acc
        if acc is None or not bids or not asks:
            return
        top_b = heapq.nlargest(10, bids.items(), key=lambda z: z[0])
        top_a = heapq.nsmallest(10, asks.items(), key=lambda z: z[0])
        if not top_b or not top_a:
            return
        bid_depth = sum(x[1] for x in top_b); ask_depth = sum(x[1] for x in top_a)
        best_bid = top_b[0][0]; best_ask = top_a[0][0]
        mid = (best_bid + best_ask) / 2
        spread = best_ask - best_bid
        denom = bid_depth + ask_depth
        imbalance = (bid_depth - ask_depth) / denom if denom else 0.0
        bw = max(bids.items(), key=lambda z: z[1]); aw = max(asks.items(), key=lambda z: z[1])
        acc["samples"] += 1; acc["mid_sum"] += mid; acc["spread_sum"] += spread
        acc["imbalance_sum"] += imbalance; acc["bid10_sum"] += bid_depth; acc["ask10_sum"] += ask_depth
        if bw[1] > acc["bid_wall_qty"]: acc["bid_wall_price"], acc["bid_wall_qty"] = bw
        if aw[1] > acc["ask_wall_qty"]: acc["ask_wall_price"], acc["ask_wall_qty"] = aw

    def finish() -> None:
        if acc is None:
            return
        n = acc["samples"]
        if not n:
            return
        rows.append({"time": acc["time"], "samples": n,
            "mid": acc["mid_sum"]/n, "spread": acc["spread_sum"]/n,
            "imbalance": acc["imbalance_sum"]/n, "bid_depth10": acc["bid10_sum"]/n,
            "ask_depth10": acc["ask10_sum"]/n, "bid_add": acc["bid_add"],
            "bid_decrease": acc["bid_decrease"], "ask_add": acc["ask_add"],
            "ask_decrease": acc["ask_decrease"], "bid_replenishments": acc["bid_replenishments"],
            "ask_replenishments": acc["ask_replenishments"],
            "bid_replenishment_qty": acc["bid_replenishment_qty"],
            "ask_replenishment_qty": acc["ask_replenishment_qty"], "updates": acc["updates"],
            "bid_wall_price": acc["bid_wall_price"], "bid_wall_qty": acc["bid_wall_qty"],
            "ask_wall_price": acc["ask_wall_price"], "ask_wall_qty": acc["ask_wall_qty"]})

    with zipfile.ZipFile(path) as zf:
        members = [n for n in zf.namelist() if not n.endswith("/")]
        if not members:
            raise RuntimeError("ZIP del orderbook vacío")
        with zf.open(members[0], "r") as raw:
            # Parse bytes directly with orjson when available: this avoids decoding
            # nearly 400 MB of JSONL text before parsing it.
            for line_no, line in enumerate(raw, 1):
                if not line.strip(): continue
                if line_no % 100000 == 0:
                    print(f"  Orderbook: {line_no:,} mensajes procesados…", flush=True)
                try: msg = (orjson.loads(line) if orjson is not None else json.loads(line))
                except (json.JSONDecodeError, ValueError) as exc:
                    raise RuntimeError(f"JSONL Orderbook inválido en línea {line_no}: {exc}")
                ts = int(msg.get("ts") or msg.get("cts") or 0)
                sec = ts // 1000; m = sec // 60
                if minute is None:
                    minute = m; second = sec; acc = new_acc(m)
                else:
                    if sec != second:
                        if sec // 5 != second // 5:
                            sample()
                        second = sec
                    if m != minute:
                        finish(); minute = m; acc = new_acc(m)
                typ = msg.get("type")
                data = msg.get("data") or {}
                if typ == "snapshot":
                    bids = {float(p): float(q) for p, q in data.get("b", []) if float(q) > 0}
                    asks = {float(p): float(q) for p, q in data.get("a", []) if float(q) > 0}
                    snapshot_count += 1
                elif typ == "delta":
                    delta_count += 1
                    for ps, qs in data.get("b", []):
                        p = float(ps); q = float(qs); old = bids.get(p, 0.0)
                        if q > old:
                            increase = q-old; acc["bid_add"] += increase
                            prior = last_bid_decrease.get(p)
                            if prior is not None and 0 <= ts-prior <= 5000:
                                acc["bid_replenishments"] += 1; acc["bid_replenishment_qty"] += increase
                                last_bid_decrease.pop(p, None)
                        elif q < old:
                            decrease = old-q; acc["bid_decrease"] += decrease
                            if decrease > 0: last_bid_decrease[p] = ts
                        acc["updates"] += 1
                        if q <= 0: bids.pop(p, None)
                        else: bids[p] = q
                    for ps, qs in data.get("a", []):
                        p = float(ps); q = float(qs); old = asks.get(p, 0.0)
                        if q > old:
                            increase = q-old; acc["ask_add"] += increase
                            prior = last_ask_decrease.get(p)
                            if prior is not None and 0 <= ts-prior <= 5000:
                                acc["ask_replenishments"] += 1; acc["ask_replenishment_qty"] += increase
                                last_ask_decrease.pop(p, None)
                        elif q < old:
                            decrease = old-q; acc["ask_decrease"] += decrease
                            if decrease > 0: last_ask_decrease[p] = ts
                        acc["updates"] += 1
                        if q <= 0: asks.pop(p, None)
                        else: asks[p] = q
    sample(); finish()
    if not rows:
        raise RuntimeError("No se pudieron reconstruir snapshots del libro")
    # The final archive message can fall exactly on the next UTC midnight. Exclude
    # that boundary sample so a daily file produces at most 1,440 minute buckets.
    first_day = (rows[0]["time"] // 86400) * 86400
    rows = [r for r in rows if first_day <= r["time"] < first_day + 86400]
    for i, row in enumerate(rows):
        prev = rows[i-1]["mid"] if i else row["mid"]
        row["mid_change_pct"] = ((row["mid"]-prev)/prev*100) if prev else 0.0
    imbalances = [r["imbalance"] for r in rows]
    write_gzip_csv(outdir / "orderbook_1m.csv.gz", rows)
    summary = {"snapshots": snapshot_count, "deltas": delta_count, "sampled_minutes": len(rows),
               "avg_imbalance": statistics.fmean(imbalances),
               "avg_spread": statistics.fmean(r["spread"] for r in rows),
               "avg_bid_depth10": statistics.fmean(r["bid_depth10"] for r in rows),
               "avg_ask_depth10": statistics.fmean(r["ask_depth10"] for r in rows),
               "bid_added_qty": sum(r["bid_add"] for r in rows),
               "bid_decreased_qty": sum(r["bid_decrease"] for r in rows),
               "ask_added_qty": sum(r["ask_add"] for r in rows),
               "ask_decreased_qty": sum(r["ask_decrease"] for r in rows),
               "bid_replenishment_events": sum(r["bid_replenishments"] for r in rows),
               "ask_replenishment_events": sum(r["ask_replenishments"] for r in rows),
               "bid_replenishment_qty": sum(r["bid_replenishment_qty"] for r in rows),
               "ask_replenishment_qty": sum(r["ask_replenishment_qty"] for r in rows),
               "sample_interval_seconds": 5, "note": "Profundidad muestreada cada 5 segundos y agregada por minuto; todas las actualizaciones delta se procesan. Las reducciones pueden ser ejecuciones o cancelaciones. Una reposición es un patrón temporal en el mismo precio, no prueba de que sea la misma cuenta."}
    return summary, rows


def fetch_inventory(date_s: str) -> dict[str, Any]:
    d = dt.date.fromisoformat(date_s); start_ms, end_ms = utc_day(d)
    result: dict[str, Any] = {"symbol": SYMBOL, "date": date_s, "funding": [], "open_interest_5m": [], "status": "ok"}
    # Funding history: Bybit requires the two bounds together when startTime is supplied.
    try:
        p = {"category": "linear", "symbol": SYMBOL, "startTime": start_ms, "endTime": end_ms, "limit": 200}
        j = safe_json(SESSION.get(f"{BYBIT_API}/v5/market/funding/history", params=p, timeout=TIMEOUT))
        if j.get("retCode") != 0: raise RuntimeError(j.get("retMsg", "Funding API error"))
        result["funding"] = j.get("result", {}).get("list", [])
    except Exception as exc:
        result["funding_error"] = str(exc)[:250]
    # Open interest: use 5-minute data, with cursor paging if Bybit returns one.
    try:
        cursor = ""
        for _ in range(10):
            p = {"category": "linear", "symbol": SYMBOL, "intervalTime": "5min",
                 "startTime": start_ms, "endTime": end_ms, "limit": 200}
            if cursor: p["cursor"] = cursor
            j = safe_json(SESSION.get(f"{BYBIT_API}/v5/market/open-interest", params=p, timeout=TIMEOUT))
            if j.get("retCode") != 0: raise RuntimeError(j.get("retMsg", "Open Interest API error"))
            res = j.get("result", {})
            result["open_interest_5m"].extend(res.get("list", []))
            cursor = res.get("nextPageCursor") or ""
            if not cursor: break
    except Exception as exc:
        result["open_interest_error"] = str(exc)[:250]
    result["open_interest_5m"].sort(key=lambda x: int(x.get("timestamp", 0)))
    result["funding"].sort(key=lambda x: int(x.get("fundingRateTimestamp", 0)))
    return result


def fetch_cot_gold(as_of_date: str | None = None) -> dict[str, Any]:
    # Disaggregated Futures Only: richer COMEX gold participant classifications.
    params = {
        "$where": "cftc_contract_market_code='088691'",
        "$order": "report_date_as_yyyy_mm_dd DESC", "$limit": "100"
    }
    r = SESSION.get(CFTC_URL, params=params, timeout=TIMEOUT)
    r.raise_for_status()
    data = r.json()
    if not isinstance(data, list):
        raise RuntimeError("CFTC respondió con un formato inesperado")
    if as_of_date:
        data = [x for x in data if str(x.get("report_date_as_yyyy_mm_dd", ""))[:10] <= as_of_date]
    data.sort(key=lambda x: str(x.get("report_date_as_yyyy_mm_dd", "")), reverse=True)
    return {"source": "CFTC Disaggregated Futures Only", "dataset": "72hh-3qpy",
            "retrieved_at": dt.datetime.now(dt.timezone.utc).isoformat(),
            "as_of_date": as_of_date or dt.datetime.now(dt.timezone.utc).date().isoformat(),
            "date_semantics": "Fecha de posición reportada; no es una fecha/hora de entrada individual.",
            "rows": data[:100]}


def cot_num(row: dict[str, Any], *keys: str) -> float:
    for key in keys:
        if key in row and row.get(key) not in (None, ""):
            return safe_float(row.get(key))
    return 0.0


def cot_categories(row: dict[str, Any]) -> dict[str, dict[str, float]]:
    specs = {
        "productores": (("prod_merc_positions_long", "prod_merc_positions_long_all"), ("prod_merc_positions_short", "prod_merc_positions_short_all")),
        "swap_dealers": (("swap_positions_long_all",), ("swap__positions_short_all", "swap_positions_short_all")),
        "managed_money": (("m_money_positions_long", "m_money_positions_long_all"), ("m_money_positions_short", "m_money_positions_short_all")),
        "otros_reportables": (("other_rept_positions_long", "other_rept_positions_long_all"), ("other_rept_positions_short", "other_rept_positions_short_all")),
    }
    out = {}
    for name, (lk, sk) in specs.items():
        long_v = cot_num(row, *lk); short_v = cot_num(row, *sk)
        out[name] = {"long": long_v, "short": short_v, "net": long_v-short_v}
    return out


def explain_cot(cot: dict[str, Any] | None) -> dict[str, Any]:
    rows = (cot or {}).get("rows") or []
    if not rows:
        return {"available": False, "message": "No hay un informe COT COMEX disponible para esta fecha."}
    rows = sorted(rows, key=lambda x: str(x.get("report_date_as_yyyy_mm_dd", "")), reverse=True)
    latest = rows[0]; previous = rows[1] if len(rows) > 1 else None
    latest_cats = cot_categories(latest)
    prev_cats = cot_categories(previous) if previous else {}
    changes = {}
    for name, vals in latest_cats.items():
        old = prev_cats.get(name, {}).get("net") if previous else None
        changes[name] = {"net_change": (vals["net"]-old) if old is not None else None,
                         "net": vals["net"], "long": vals["long"], "short": vals["short"]}
    oi = cot_num(latest, "open_interest_all")
    mm_net = latest_cats["managed_money"]["net"]
    mm_change = changes["managed_money"]["net_change"]
    summary = []
    if previous:
        summary.append("Comparación de posiciones entre los dos últimos informes disponibles; los cambios son variaciones netas agregadas, no entradas identificadas por vela.")
        for name, vals in changes.items():
            if vals["net_change"] is None: continue
            direction = "aumentó" if vals["net_change"] > 0 else "disminuyó" if vals["net_change"] < 0 else "se mantuvo estable"
            label = {"productores":"Productores/comerciantes", "swap_dealers":"Swap dealers", "managed_money":"Managed Money", "otros_reportables":"Otros reportables"}[name]
            summary.append(f"{label}: la posición neta {direction} en {abs(vals['net_change']):,.0f} contratos.")
    else:
        summary.append("Solo hay un informe disponible; aún no se puede medir el cambio frente al anterior.")
    if mm_net > 0: summary.append("Managed Money mantiene una posición neta larga agregada.")
    elif mm_net < 0: summary.append("Managed Money mantiene una posición neta corta agregada.")
    else: summary.append("Managed Money está aproximadamente neutral en posición neta.")
    return {"available": True, "report_date": str(latest.get("report_date_as_yyyy_mm_dd", ""))[:10],
            "previous_report_date": str(previous.get("report_date_as_yyyy_mm_dd", ""))[:10] if previous else None,
            "open_interest": oi, "categories": latest_cats, "changes": changes,
            "managed_money_net": mm_net, "managed_money_net_change": mm_change,
            "market": latest.get("market_and_exchange_names"), "contract": latest.get("contract_market_name"),
            "explanation": summary,
            "warning": "El COT es una fotografía agregada del posicionamiento en la fecha de referencia. No revela identidad, precio de entrada ni vela de cada participante."}


def percentile(values: list[float], q: float) -> float:
    if not values: return 0.0
    vals = sorted(values); return vals[min(len(vals)-1, max(0, int(q*(len(vals)-1))))]


def clamp(x: float, lo: float = -100.0, hi: float = 100.0) -> float:
    return max(lo, min(hi, x))


def cluster_price_levels(levels: list[dict[str, Any]], tolerance: float = 0.20) -> list[dict[str, Any]]:
    levels = sorted(levels, key=lambda x: safe_float(x.get("price")))
    clusters: list[list[dict[str, Any]]] = []
    for item in levels:
        price = safe_float(item.get("price"))
        if not clusters or abs(price - safe_float(clusters[-1][-1].get("price"))) > tolerance:
            clusters.append([item])
        else:
            clusters[-1].append(item)
    out = []
    for cluster in clusters:
        weights = [max(1.0, safe_float(x.get("weight"), 1.0)) for x in cluster]
        total = sum(weights)
        center = sum(safe_float(x.get("price"))*w for x,w in zip(cluster,weights))/total
        out.append({"center": round(center, 2), "weight": total,
                    "evidence": sorted(set(e for x in cluster for e in x.get("evidence", []))),
                    "observations": sum(int(x.get("observations", 1)) for x in cluster)})
    return out


def build_zones(trade_rows: list[dict[str, Any]], book_rows: list[dict[str, Any]],
                profile_rows: list[dict[str, Any]], combined: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if not trade_rows:
        return []
    current = safe_float(trade_rows[-1].get("close"))
    if not current:
        return []
    total_vol = [safe_float(x.get("buy_volume"))+safe_float(x.get("sell_volume")) for x in profile_rows]
    vol95 = percentile(total_vol, .95) or 1.0
    vol_by_price = {round(safe_float(x.get("price")), 1): safe_float(x.get("buy_volume"))+safe_float(x.get("sell_volume")) for x in profile_rows}
    buyers, sellers = [], []
    # Repeated book walls: repeated visibility is a clue, not proof of intent.
    for row in book_rows:
        bp = safe_float(row.get("bid_wall_price")); bq = safe_float(row.get("bid_wall_qty"))
        ap = safe_float(row.get("ask_wall_price")); aq = safe_float(row.get("ask_wall_qty"))
        if bp > 0 and bq > 0: buyers.append({"price":bp,"weight":min(5,bq),"evidence":["muro_bid"],"observations":1})
        if ap > 0 and aq > 0: sellers.append({"price":ap,"weight":min(5,aq),"evidence":["muro_ask"],"observations":1})
    # Local swing points (3 bars on each side) are candidate reaction areas.
    for i in range(3, len(trade_rows)-3):
        x = trade_rows[i]; h = safe_float(x.get("high")); l = safe_float(x.get("low"))
        left = trade_rows[i-3:i]; right = trade_rows[i+1:i+4]
        if h and all(h >= safe_float(z.get("high")) for z in left+right):
            sellers.append({"price":h,"weight":2.5,"evidence":["swing_high"],"observations":1})
        if l and all(l <= safe_float(z.get("low")) for z in left+right):
            buyers.append({"price":l,"weight":2.5,"evidence":["swing_low"],"observations":1})
    # Absorption hypotheses add a second, independent evidence family.
    for row in combined:
        label = row.get("absorption_hypothesis", "")
        price = safe_float(row.get("close"))
        if price and "compradora" in label:
            buyers.append({"price":price,"weight":2.0,"evidence":["absorcion_compradora"],"observations":1})
        elif price and "vendedora" in label:
            sellers.append({"price":price,"weight":2.0,"evidence":["absorcion_vendedora"],"observations":1})
    def score_groups(items: list[dict[str, Any]], side: str) -> list[dict[str, Any]]:
        result = []
        for group in cluster_price_levels(items):
            price = group["center"]
            pvol = vol_by_price.get(round(price,1), 0.0)
            profile_score = min(25.0, 25.0*pvol/vol95)
            obs_score = min(30.0, 4.0*group["observations"])
            evidence_score = min(25.0, 10.0*len(group["evidence"]))
            weight_score = min(20.0, group["weight"]*1.5)
            score = round(min(100.0, profile_score+obs_score+evidence_score+weight_score), 1)
            if score < 42 or len(group["evidence"]) < 2:
                continue
            if side == "demand" and price >= current: continue
            if side == "supply" and price <= current: continue
            result.append({"kind":side,"low":round(price-.10,2),"high":round(price+.10,2),
                           "center":price,"score":score,"evidence":group["evidence"],
                           "observations":group["observations"],"status":"candidata"})
        result.sort(key=lambda z:z["score"], reverse=True)
        chosen=[]
        for z in result:
            if all(abs(z["center"]-q["center"]) >= .35 for q in chosen):
                chosen.append(z)
            if len(chosen)==3: break
        return chosen
    zones = score_groups(buyers,"demand") + score_groups(sellers,"supply")
    zones.sort(key=lambda z:z["score"], reverse=True)
    return zones


def build_market_readout(trade_rows: list[dict[str, Any]], book_rows: list[dict[str, Any]],
                         inventory: dict[str, Any] | None, cot_analysis: dict[str, Any]) -> dict[str, Any]:
    recent_t = trade_rows[-60:]
    recent_b = book_rows[-60:]
    volume = sum(safe_float(x.get("volume")) for x in recent_t)
    delta = sum(safe_float(x.get("delta")) for x in recent_t)
    flow_pct = delta/volume if volume else 0.0
    first = next((safe_float(x.get("close")) for x in recent_t if safe_float(x.get("close"))>0),0.0)
    last = safe_float(recent_t[-1].get("close")) if recent_t else 0.0
    price_pct = ((last-first)/first*100) if first and last else 0.0
    imb = statistics.fmean(safe_float(x.get("imbalance")) for x in recent_b) if recent_b else 0.0
    oi_rows = (inventory or {}).get("open_interest_5m", [])
    oi_first = safe_float(oi_rows[0].get("openInterest")) if oi_rows else 0.0
    oi_last = safe_float(oi_rows[-1].get("openInterest")) if oi_rows else 0.0
    oi_change = ((oi_last-oi_first)/oi_first*100) if oi_first else 0.0
    cot_score = 0.0
    if cot_analysis.get("available"):
        oi_cot = safe_float(cot_analysis.get("open_interest"))
        mm_net = safe_float(cot_analysis.get("managed_money_net"))
        cot_score = clamp((mm_net/oi_cot)*100 if oi_cot else 0.0, -100, 100)
    score_flow = clamp(flow_pct*200)
    score_price = clamp(price_pct/0.12*100)
    score_book = clamp(imb*100)
    if oi_change > .05: score_oi = 55 if price_pct > 0 else -35 if price_pct < 0 else 0
    elif oi_change < -.05: score_oi = -25 if price_pct > 0 else 25 if price_pct < 0 else 0
    else: score_oi = 0
    score = round(.35*score_flow + .25*score_price + .20*score_book + .10*score_oi + .10*cot_score, 1)
    bias = "alcista" if score >= 22 else "bajista" if score <= -22 else "neutral / sin ventaja clara"
    confidence = "alta" if abs(score) >= 55 else "media" if abs(score) >= 30 else "baja"
    evidence = [f"Últimos {len(recent_t)} minutos: delta {delta:,.2f} ({flow_pct*100:.1f}% del volumen).",
                f"Cambio de precio en la ventana: {price_pct:+.3f}%.",
                f"Imbalance medio top 10: {imb*100:+.1f}%."]
    if oi_rows: evidence.append(f"Open Interest: variación intradía {oi_change:+.3f}% (lectura contextual, no identifica compradores/vendedores).")
    else: evidence.append("Open Interest reciente no disponible; no se usa en el puntaje.")
    if cot_analysis.get("available"):
        evidence.append(f"COT Managed Money neto: {mm_net:,.0f} contratos; reporte {cot_analysis.get('report_date')}.")
    else: evidence.append("COT sin dato válido para esta fecha; no se usa en el puntaje.")
    funding_rows = (inventory or {}).get("funding", [])
    if funding_rows:
        latest_funding = funding_rows[-1]
        funding_rate = safe_float(latest_funding.get("fundingRate"), float("nan"))
        if math.isfinite(funding_rate):
            funding_ts = latest_funding.get("fundingRateTimestamp")
            funding_when = str(funding_ts or "")
            evidence.append(f"Funding más reciente: {funding_rate*100:.5f}% por intervalo (marca {funding_when}). Se usa como contexto de coste/posicionamiento, no como voto direccional independiente.")
    else:
        evidence.append("Funding histórico no disponible para esta fecha; no se usa en la lectura.")
    conflicts=[]
    if score_flow*score_price < 0: conflicts.append("El delta agresor y el movimiento del precio discrepan.")
    if score_book*score_price < 0: conflicts.append("El imbalance visible del libro contradice el desplazamiento reciente.")
    if cot_score*score_flow < 0 and cot_score: conflicts.append("El posicionamiento COT de Managed Money no coincide con el flujo intradía de Bybit.")
    return {"engine":"AURUM Explainable Confluence 1.3", "updated_at":dt.datetime.now(dt.timezone.utc).isoformat(),
            "bias":bias,"score":score,"confidence":confidence,"window_minutes":len(recent_t),
            "components":{"flow":round(score_flow,1),"price":round(score_price,1),"book":round(score_book,1),"open_interest":round(score_oi,1),"cot_context":round(cot_score,1)},
            "evidence":evidence,"conflicts":conflicts,
            "caution":"Motor cuantitativo basado en reglas transparentes; no es un LLM ni conoce la identidad de participantes. La lectura es una hipótesis, no una predicción garantizada."}


def combine_dashboard(trade_summary: dict[str, Any] | None, trade_rows: list[dict[str, Any]],
                      book_summary: dict[str, Any] | None, book_rows: list[dict[str, Any]],
                      inventory: dict[str, Any] | None, cot: dict[str, Any] | None,
                      profile_rows: list[dict[str, Any]] | None = None,
                      footprint_rows: list[dict[str, Any]] | None = None,
                      footprint_available: bool = False) -> dict[str, Any]:
    trades = {int(x["time"]): x for x in trade_rows}
    books = {int(x["time"]): x for x in book_rows}
    times = sorted(set(trades) | set(books))
    combined = []
    abs_deltas = [abs(safe_float(x.get("delta"))) for x in trade_rows]
    d_threshold = percentile(abs_deltas, 0.90)
    prev_close = None
    for t in times:
        tr = trades.get(t, {}); bk = books.get(t, {})
        close = safe_float(tr.get("close"), safe_float(bk.get("mid"), 0))
        move = ((close-prev_close)/prev_close*100) if prev_close else 0.0
        delta = safe_float(tr.get("delta"))
        absorption = "—"
        if t in trades and t in books and abs(delta) >= d_threshold and d_threshold > 0 and abs(move) <= 0.015:
            if delta > 0: absorption = "Posible absorción vendedora"
            elif delta < 0: absorption = "Posible absorción compradora"
        combined.append({"time": t, "close": tr.get("close"), "delta": tr.get("delta"),
                         "volume": tr.get("volume"), "imbalance": bk.get("imbalance"),
                         "spread": bk.get("spread"), "bid_depth10": bk.get("bid_depth10"),
                         "ask_depth10": bk.get("ask_depth10"), "absorption_hypothesis": absorption,
                         "price_change_pct": move})
        if tr.get("close") is not None: prev_close = close
    cot_rows = sorted((cot or {}).get("rows") or [], key=lambda x:str(x.get("report_date_as_yyyy_mm_dd","")), reverse=True)
    cot_analysis = explain_cot(cot)
    zones = build_zones(trade_rows, book_rows, profile_rows or [], combined)
    readout = build_market_readout(trade_rows, book_rows, inventory, cot_analysis)
    return {"trade_1m": trade_rows, "book_1m": book_rows, "combined_1m": combined,
            "zones": zones, "cot_markers": [{"report_date":str(x.get("report_date_as_yyyy_mm_dd",""))[:10],
             "managed_money_net":cot_categories(x)["managed_money"]["net"],
             "producer_net":cot_categories(x)["productores"]["net"]} for x in cot_rows[:100]],
            "cot_analysis":cot_analysis, "market_readout":readout,
            "footprint_available":bool(footprint_rows) or footprint_available,"footprint_step":FOOTPRINT_STEP,
            "inventory": inventory or {}, "cot": cot or {}, "notes": [
                "Bybit XAUUSDT representa actividad de una plataforma concreta, no todo el mercado global del oro.",
                "El COT es posicionamiento agregado por categoría y fecha de referencia; no revela entradas exactas por vela.",
                "Las reducciones visibles del libro pueden ser ejecuciones o cancelaciones.",
                "Zonas y absorciones son hipótesis de confluencia que deben validarse con reacción posterior del precio.",
                "El motor de lectura utiliza reglas explicables sin modelo de IA externo ni coste por llamada."
            ]}


def process_date(date_s: str, work: Path, existing: dict[str, Any] | None, keep_raw: bool = True) -> dict[str, Any]:
    day = dt.date.fromisoformat(date_s)
    ddir = work / date_s; ddir.mkdir(parents=True, exist_ok=True)
    current = existing or {"date": date_s, "sources": {}, "files": [], "summary": {}}
    files: list[dict[str, Any]] = current.get("files", [])
    file_kinds = {x.get("kind") for x in files}
    sources = current.get("sources", {})
    trade_summary = current.get("summary", {}).get("trades")
    book_summary = current.get("summary", {}).get("orderbook")
    trade_rows: list[dict[str, Any]] = []
    book_rows: list[dict[str, Any]] = []
    profile_rows: list[dict[str, Any]] = []
    footprint_rows: list[dict[str, Any]] = []

    old_dashboard = None
    if existing and "dashboard" in file_kinds:
        try:
            old_dashboard = api_call("get_dashboard", date=date_s).get("dashboard")
        except Exception as exc:
            print(f"  No se pudo leer el panel anterior desde Drive: {exc}")
    if old_dashboard:
        trade_rows = old_dashboard.get("trade_1m", [])
        book_rows = old_dashboard.get("book_1m", [])

    trade_stored = sources.get("trades", {}).get("status") == "stored"
    book_stored = sources.get("orderbook", {}).get("status") == "stored"
    # Rebuild when the new footprint, zone engine, or analyst result is missing.
    needs_rebuild = (not trade_stored or not book_stored or not old_dashboard or
                     not old_dashboard.get("zones") or not old_dashboard.get("market_readout") or
                     "footprint_1m" not in file_kinds)

    if needs_rebuild:
        trade_raw = ddir / f"{SYMBOL}{date_s}.csv.gz"
        trade_ok, trade_msg = download_if_available(
            BYBIT_TRADES.format(symbol=SYMBOL, date=day.strftime('%Y-%m-%d')), trade_raw)
        if trade_ok:
            trade_summary, trade_rows, profile_rows, footprint_rows = process_trades(trade_raw, ddir)
            old_trade_source = sources.get("trades", {})
            sources["trades"] = {"status":"stored", "message":trade_msg +
                ("; original conservado en Drive" if (keep_raw and not trade_stored) else "; procesado en runner temporal"),
                "raw_retained": bool(old_trade_source.get("raw_retained", False) or (keep_raw and not trade_stored)),
                "url": BYBIT_TRADES.format(symbol=SYMBOL, date=day.strftime('%Y-%m-%d'))}
            trade_outputs = [("trades_1m", ddir/"trades_1m.csv.gz"),
                             ("large_trades", ddir/"large_trades.csv.gz"),
                             ("price_profile", ddir/"price_profile.csv.gz"),
                             ("footprint_1m", ddir/"footprint_1m.csv.gz")]
            if keep_raw and not trade_stored:
                trade_outputs.insert(0, ("trades_raw", trade_raw))
            for kind, path in trade_outputs:
                if kind not in file_kinds:
                    files.append(upload_file(path, date_s, kind)); file_kinds.add(kind)
        elif not trade_stored:
            sources["trades"] = {"status":"pending", "message":trade_msg}
            trade_rows = []
        elif not trade_rows:
            sources["trades"] = {"status":"stored", "message":"Original histórico guardado; serie procesada no disponible para reconstrucción."}

        book_raw = ddir / f"{date_s}_{SYMBOL}_ob200.data.zip"
        book_ok, book_msg = download_if_available(
            BYBIT_BOOK.format(symbol=SYMBOL, date=day.strftime('%Y-%m-%d')), book_raw)
        if book_ok:
            book_summary, book_rows = process_orderbook(book_raw, ddir)
            old_book_source = sources.get("orderbook", {})
            sources["orderbook"] = {"status":"stored", "message":book_msg +
                ("; original conservado en Drive" if (keep_raw and not book_stored) else "; procesado en runner temporal"),
                "raw_retained": bool(old_book_source.get("raw_retained", False) or (keep_raw and not book_stored)),
                "url": BYBIT_BOOK.format(symbol=SYMBOL, date=day.strftime('%Y-%m-%d'))}
            book_outputs = [("orderbook_1m", ddir/"orderbook_1m.csv.gz")]
            if keep_raw and not book_stored:
                book_outputs.insert(0, ("orderbook_raw", book_raw))
            for kind, path in book_outputs:
                if kind not in file_kinds:
                    files.append(upload_file(path, date_s, kind)); file_kinds.add(kind)
        elif not book_stored:
            sources["orderbook"] = {"status":"pending", "message":book_msg}
            book_rows = []
        elif not book_rows:
            sources["orderbook"] = {"status":"stored", "message":"Original histórico guardado; serie procesada no disponible para reconstrucción."}

    # Refresh slower inputs independently from immutable historical market files.
    inventory = fetch_inventory(date_s)
    try:
        cot = fetch_cot_gold(date_s)
        sources["cot_gold"] = {"status":"stored", "message":f"{len(cot.get('rows', []))} informes CFTC Disaggregated disponibles"}
    except Exception as exc:
        cot = (old_dashboard or {}).get("cot", {})
        sources["cot_gold"] = {"status":"pending", "message":str(exc)[:250]}

    inv_path = ddir / "inventory.json"; inv_path.write_text(json.dumps(inventory, ensure_ascii=False), encoding="utf-8")
    if "inventory" in file_kinds:
        files = [x for x in files if x.get("kind") != "inventory"]
    files.append(upload_file(inv_path, date_s, "inventory")); file_kinds.add("inventory")

    if cot:
        cot_path = ddir / "cot_gold.json"; cot_path.write_text(json.dumps(cot, ensure_ascii=False), encoding="utf-8")
        if "cot_gold" in file_kinds:
            files = [x for x in files if x.get("kind") != "cot_gold"]
        files.append(upload_file(cot_path, date_s, "cot_gold")); file_kinds.add("cot_gold")

    dashboard = combine_dashboard(trade_summary, trade_rows, book_summary, book_rows, inventory, cot,
                                   profile_rows=profile_rows, footprint_rows=footprint_rows,
                                   footprint_available=("footprint_1m" in file_kinds))
    # If refreshing only slow context (COT/OI), retain the previously calculated
    # zones: the temporary runner may not have loaded the raw price profile.
    if old_dashboard and not profile_rows and old_dashboard.get("zones"):
        dashboard["zones"] = old_dashboard["zones"]
    dash_path = ddir / "dashboard.json"
    dash_path.write_text(json.dumps(dashboard, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    if "dashboard" in file_kinds:
        files = [x for x in files if x.get("kind") != "dashboard"]
    files.append(upload_file(dash_path, date_s, "dashboard"))

    current.update({"date": date_s, "symbol": SYMBOL, "timezone": "UTC", "sources": sources,
                    "files": files, "summary": {"trades": trade_summary, "orderbook": book_summary,
                    "inventory": {"funding_records": len(inventory.get("funding", [])),
                                  "open_interest_5m_records": len(inventory.get("open_interest_5m", []))},
                    "cot_rows": len((cot or {}).get("rows", []))},
                    "updated_at": dt.datetime.now(dt.timezone.utc).isoformat(),
                    "storage_note": ("Originales de los primeros días y derivados analíticos conservados en Drive." if keep_raw else
                                     "Modo histórico compacto: originales procesados en el runner temporal; Drive conserva derivados analíticos y footprint comprimido.")})
    api_call("commit_day", date=date_s, manifest=current)
    return current


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", help="Procesa un día UTC concreto")
    ap.add_argument("--start-date", help="Inicio inclusivo UTC")
    ap.add_argument("--end-date", help="Fin inclusivo UTC")
    ap.add_argument("--lookback-days", type=int, default=3)
    ap.add_argument("--compact-history", action="store_true",
                    help="Procesa los archivos originales pero guarda solo resultados analíticos en Drive.")
    args = ap.parse_args()
    if args.date:
        dates = [dt.date.fromisoformat(args.date)]
    elif args.start_date or args.end_date:
        if not (args.start_date and args.end_date): ap.error("Use --start-date y --end-date juntos")
        a = dt.date.fromisoformat(args.start_date); b = dt.date.fromisoformat(args.end_date)
        if b < a: ap.error("end-date debe ser igual o posterior a start-date")
        dates = [a + dt.timedelta(days=i) for i in range((b-a).days+1)]
    else:
        today = dt.datetime.now(dt.timezone.utc).date()
        dates = [today - dt.timedelta(days=i) for i in range(max(1, min(args.lookback_days, 30)), 0, -1)]
    work = Path("/tmp/aurumflow"); work.mkdir(parents=True, exist_ok=True)
    had_errors = False
    for d in dates:
        date_s = d.isoformat()
        try:
            existing_res = api_call("get_manifest", date=date_s)
            existing = existing_res.get("manifest")
            print(f"\n=== AURUM FLOW {SYMBOL} {date_s} UTC ===")
            manifest = process_date(date_s, work, existing, keep_raw=not args.compact_history)
            print(json.dumps({"date": date_s, "sources": manifest["sources"],
                              "trade_count": (manifest.get("summary", {}).get("trades") or {}).get("trade_count"),
                              "orderbook_samples": (manifest.get("summary", {}).get("orderbook") or {}).get("sampled_minutes")}, ensure_ascii=False))
        except Exception as exc:
            had_errors = True
            print(f"ERROR {date_s}: {exc}", file=sys.stderr)
    return 1 if had_errors else 0

if __name__ == "__main__":
    raise SystemExit(main())
