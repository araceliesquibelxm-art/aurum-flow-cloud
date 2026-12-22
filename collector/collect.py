#!/usr/bin/env python3
"""AURUM FLOW cloud collector. Heavy downloads and parsing run on GitHub's hosted runner."""
from __future__ import annotations
import argparse, base64, csv, datetime as dt, gzip, hashlib, io, json, math, os, statistics, sys, time, zipfile
from collections import defaultdict
from pathlib import Path
from typing import Any
import requests

SYMBOL = "XAUUSDT"
BYBIT_TRADES = "https://public.bybit.com/trading/{symbol}/{symbol}{date}.csv.gz"
BYBIT_BOOK = "https://quote-saver.bycsi.com/orderbook/linear/{symbol}/{date}_{symbol}_ob200.data.zip"
BYBIT_API = "https://api.bybit.com"
CFTC_URL = "https://publicreporting.cftc.gov/resource/6dca-aqww.json"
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


def process_trades(path: Path, outdir: Path) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    minutes: dict[int, dict[str, Any]] = {}
    profile: dict[float, dict[str, float]] = defaultdict(lambda: {"buy": 0.0, "sell": 0.0, "count": 0})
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
    write_gzip_csv(outdir / "trades_1m.csv.gz", minute_rows)
    write_gzip_csv(outdir / "price_profile.csv.gz", profile_rows)
    summary = {"trade_count": sum(int(x["trades"]) for x in minute_rows), "buy_volume": buy,
               "sell_volume": sell, "total_volume": total, "delta": buy-sell,
               "delta_pct": (buy-sell)/total if total else 0, "rpi_volume": rpi_vol,
               "rpi_count": rpi_count, "vwap": notional/total if total else None,
               "large_trade_threshold_size_p99": q99, "large_trade_count_p99": large_count,
               "large_trade_volume_p99": large_vol, "first_trade_ts": first_ts,
               "last_trade_ts": last_ts, "active_minutes": len(minute_rows)}
    return summary, minute_rows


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
        top_b = sorted(bids.items(), key=lambda z: z[0], reverse=True)[:10]
        top_a = sorted(asks.items(), key=lambda z: z[0])[:10]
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
            text = io.TextIOWrapper(raw, encoding="utf-8")
            for line_no, line in enumerate(text, 1):
                if not line.strip(): continue
                try: msg = json.loads(line)
                except json.JSONDecodeError as exc:
                    raise RuntimeError(f"JSONL Orderbook inválido en línea {line_no}: {exc}")
                ts = int(msg.get("ts") or msg.get("cts") or 0)
                sec = ts // 1000; m = sec // 60
                if minute is None:
                    minute = m; second = sec; acc = new_acc(m)
                else:
                    if sec != second:
                        sample(); second = sec
                    if m != minute:
                        finish(); minute = m; acc = new_acc(m)
                typ = msg.get("type")
                data = msg.get("data") or {}
                if typ == "snapshot":
                    bids = {safe_float(p): safe_float(q) for p, q in data.get("b", []) if safe_float(q) > 0}
                    asks = {safe_float(p): safe_float(q) for p, q in data.get("a", []) if safe_float(q) > 0}
                    snapshot_count += 1
                elif typ == "delta":
                    delta_count += 1
                    for side, book, add_key, dec_key, rep_key, rep_qty_key, last_down in (
                        ("b", bids, "bid_add", "bid_decrease", "bid_replenishments", "bid_replenishment_qty", last_bid_decrease),
                        ("a", asks, "ask_add", "ask_decrease", "ask_replenishments", "ask_replenishment_qty", last_ask_decrease)):
                        for ps, qs in data.get(side, []):
                            p = safe_float(ps); q = safe_float(qs); old = book.get(p, 0.0)
                            if q > old:
                                increase = q-old; acc[add_key] += increase
                                prior = last_down.get(p)
                                if prior is not None and 0 <= ts-prior <= 5000:
                                    acc[rep_key] += 1; acc[rep_qty_key] += increase
                                    last_down.pop(p, None)
                            elif q < old:
                                acc[dec_key] += old-q
                                if old-q > 0: last_down[p] = ts
                            acc["updates"] += 1
                            if q <= 0: book.pop(p, None)
                            else: book[p] = q
                if acc is not None:
                    pass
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
               "note": "Las reducciones pueden ser ejecuciones o cancelaciones. Una reposición es un patrón temporal en el mismo precio, no prueba de que sea la misma cuenta."}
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


def fetch_cot_gold() -> dict[str, Any]:
    params = {
        "$select": "report_date_as_yyyy_mm_dd,market_and_exchange_names,contract_market_name,cftc_contract_market_code,open_interest_all,noncomm_positions_long_all,noncomm_positions_short_all,noncomm_postions_spread_all,comm_positions_long_all,comm_positions_short_all,nonrept_positions_long_all,nonrept_positions_short_all",
        "$where": "contract_market_name like '%GOLD%' AND market_and_exchange_names like '%COMMODITY EXCHANGE INC%'",
        "$order": "report_date_as_yyyy_mm_dd DESC", "$limit": "100"
    }
    r = SESSION.get(CFTC_URL, params=params, timeout=TIMEOUT)
    r.raise_for_status()
    data = r.json()
    return {"source": "CFTC Legacy Futures Only", "dataset": "6dca-aqww", "retrieved_at": dt.datetime.now(dt.timezone.utc).isoformat(), "rows": data}


def percentile(values: list[float], q: float) -> float:
    if not values: return 0.0
    vals = sorted(values); return vals[min(len(vals)-1, max(0, int(q*(len(vals)-1))))]


def combine_dashboard(trade_summary: dict[str, Any] | None, trade_rows: list[dict[str, Any]],
                      book_summary: dict[str, Any] | None, book_rows: list[dict[str, Any]],
                      inventory: dict[str, Any] | None, cot: dict[str, Any] | None) -> dict[str, Any]:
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
    return {"trade_1m": trade_rows, "book_1m": book_rows, "combined_1m": combined,
            "inventory": inventory or {}, "cot": cot or {}, "notes": [
                "Las ejecuciones de Bybit representan el flujo de esa plataforma, no todo el mercado del oro.",
                "Las operaciones grandes se marcan por percentil diario; no se atribuyen a instituciones.",
                "La disminución de una orden visible no permite distinguir por sí sola entre ejecución y cancelación.",
                "Las hipótesis de absorción requieren confirmación y no son señales garantizadas."
            ]}


def process_date(date_s: str, work: Path, existing: dict[str, Any] | None) -> dict[str, Any]:
    day = dt.date.fromisoformat(date_s)
    ddir = work / date_s; ddir.mkdir(parents=True, exist_ok=True)
    current = existing or {"date": date_s, "sources": {}, "files": [], "summary": {}}
    files: list[dict[str, Any]] = current.get("files", [])
    file_kinds = {x.get("kind") for x in files}
    sources = current.get("sources", {})
    trade_summary = current.get("summary", {}).get("trades")
    book_summary = current.get("summary", {}).get("orderbook")

    # Fully ingested dates are immutable in the free tier. The scheduled job checks
    # the manifest first and does not repeatedly download 70+ MB archives.
    if sources.get("trades", {}).get("status") == "stored" and \
       sources.get("orderbook", {}).get("status") == "stored" and "dashboard" in file_kinds:
        print("  Ambas fuentes ya están guardadas; se omite descarga repetida.")
        return current

    trade_rows: list[dict[str, Any]] = []
    book_rows: list[dict[str, Any]] = []

    # Rebuild both minute series whenever either main source is still pending or
    # the combined dashboard is missing. Files already stored are re-downloaded
    # only into the temporary GitHub runner for the cross-source rebuild; they are
    # not uploaded a second time.
    trade_raw = ddir / f"{SYMBOL}{date_s}.csv.gz"
    trade_stored = sources.get("trades", {}).get("status") == "stored"
    book_stored = sources.get("orderbook", {}).get("status") == "stored"
    needs_rebuild = not (trade_stored and book_stored and "dashboard" in file_kinds)
    old_dashboard = None
    if needs_rebuild and existing and "dashboard" in file_kinds:
        try:
            old_dashboard = api_call("get_dashboard", date=date_s).get("dashboard")
        except Exception as exc:
            print(f"  No se pudo leer el panel anterior desde Drive: {exc}")

    if needs_rebuild:
        trade_ok, trade_msg = download_if_available(
            BYBIT_TRADES.format(symbol=SYMBOL, date=day.strftime('%Y-%m-%d')), trade_raw)
        if trade_ok:
            trade_summary, trade_rows = process_trades(trade_raw, ddir)
            if not trade_stored:
                sources["trades"] = {"status": "stored", "message": trade_msg,
                                     "url": BYBIT_TRADES.format(symbol=SYMBOL, date=day.strftime('%Y-%m-%d'))}
                for kind, path in (("trades_raw", trade_raw), ("trades_1m", ddir/"trades_1m.csv.gz"),
                                   ("large_trades", ddir/"large_trades.csv.gz"),
                                   ("price_profile", ddir/"price_profile.csv.gz")):
                    if kind not in file_kinds:
                        files.append(upload_file(path, date_s, kind)); file_kinds.add(kind)
        elif not trade_stored:
            sources["trades"] = {"status": "pending", "message": trade_msg}
        elif old_dashboard:
            trade_rows = old_dashboard.get("trade_1m", [])
            print(f"  Time & Sales recuperado del panel guardado en Drive ({len(trade_rows)} minutos).")

        book_raw = ddir / f"{date_s}_{SYMBOL}_ob200.data.zip"
        book_ok, book_msg = download_if_available(
            BYBIT_BOOK.format(symbol=SYMBOL, date=day.strftime('%Y-%m-%d')), book_raw)
        if book_ok:
            book_summary, book_rows = process_orderbook(book_raw, ddir)
            if not book_stored:
                sources["orderbook"] = {"status": "stored", "message": book_msg,
                                        "url": BYBIT_BOOK.format(symbol=SYMBOL, date=day.strftime('%Y-%m-%d'))}
                for kind, path in (("orderbook_raw", book_raw), ("orderbook_1m", ddir/"orderbook_1m.csv.gz")):
                    if kind not in file_kinds:
                        files.append(upload_file(path, date_s, kind)); file_kinds.add(kind)
        elif not book_stored:
            sources["orderbook"] = {"status": "pending", "message": book_msg}
        elif old_dashboard:
            book_rows = old_dashboard.get("book_1m", [])
            print(f"  Orderbook recuperado del panel guardado en Drive ({len(book_rows)} minutos).")

    # Public inventory endpoints; funding and open interest are stored as raw JSON.
    inventory = fetch_inventory(date_s)
    if old_dashboard and (inventory.get("funding_error") or inventory.get("open_interest_error")):
        prev_inv = old_dashboard.get("inventory", {})
        if prev_inv:
            if not inventory.get("funding"): inventory["funding"] = prev_inv.get("funding", [])
            if not inventory.get("open_interest_5m"): inventory["open_interest_5m"] = prev_inv.get("open_interest_5m", [])
    if "inventory" not in file_kinds:
        inv_path = ddir / "inventory.json"; inv_path.write_text(json.dumps(inventory, ensure_ascii=False), encoding="utf-8")
        files.append(upload_file(inv_path, date_s, "inventory")); file_kinds.add("inventory")

    cot = None
    if "cot_gold" not in file_kinds or (not sources.get("cot_gold", {}).get("status")):
        try:
            cot = fetch_cot_gold()
            cot_path = ddir / "cot_gold.json"; cot_path.write_text(json.dumps(cot, ensure_ascii=False), encoding="utf-8")
            if "cot_gold" not in file_kinds:
                files.append(upload_file(cot_path, date_s, "cot_gold")); file_kinds.add("cot_gold")
            sources["cot_gold"] = {"status": "stored", "message": f"{len(cot.get('rows', []))} registros del CFTC"}
        except Exception as exc:
            sources["cot_gold"] = {"status": "pending", "message": str(exc)[:250]}
            if old_dashboard: cot = old_dashboard.get("cot")
    else:
        try:
            cot = fetch_cot_gold()
        except Exception as exc:
            print(f"  CFTC Gold COT: {exc}")
            if old_dashboard: cot = old_dashboard.get("cot")

    dashboard = combine_dashboard(trade_summary, trade_rows, book_summary, book_rows, inventory, cot)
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
                    "storage_note": "Archivos originales divididos en partes para Drive; reconstruibles por orden de parte."})
    api_call("commit_day", date=date_s, manifest=current)
    return current


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", help="Procesa un día UTC concreto")
    ap.add_argument("--start-date", help="Inicio inclusivo UTC")
    ap.add_argument("--end-date", help="Fin inclusivo UTC")
    ap.add_argument("--lookback-days", type=int, default=3)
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
    for d in dates:
        date_s = d.isoformat()
        try:
            existing_res = api_call("get_manifest", date=date_s)
            existing = existing_res.get("manifest")
            print(f"\n=== AURUM FLOW {SYMBOL} {date_s} UTC ===")
            manifest = process_date(date_s, work, existing)
            print(json.dumps({"date": date_s, "sources": manifest["sources"],
                              "trade_count": (manifest.get("summary", {}).get("trades") or {}).get("trade_count"),
                              "orderbook_samples": (manifest.get("summary", {}).get("orderbook") or {}).get("sampled_minutes")}, ensure_ascii=False))
        except Exception as exc:
            print(f"ERROR {date_s}: {exc}", file=sys.stderr)
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
