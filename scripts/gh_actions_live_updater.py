#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
纯 Python 标准库免密钥云端实时快照更新器 (gh_actions_live_updater.py)

用途：
1. 在 GitHub Actions Ubuntu 服务器上每 20 分钟自动运行（也支持本机调用），完全不依赖第三方库与任何私钥；
2. 直接请求 Polymarket 公开持仓接口与 Polygon 公共 RPC 稳定币合约余额，原地更新仓库根目录下的 pm_live_bundle.json 与 pm_live_bundle.js；
3. 直接请求 Yahoo Finance 与 TradingView 公开行情接口及实时汇率，原地更新仓库根目录下的 live_bundle.json 与 stock_live_bundle.js。
"""

import concurrent.futures
import datetime
import json
import os
import socket
import ssl
import sys
import urllib.error
import urllib.parse
import urllib.request

WALLET_ADDR = "0xD51f75Ac13283579b11046bE9577BdF6d191912c"
TZ_BJ = datetime.timezone(datetime.timedelta(hours=8))
BROWSER_UA = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

# 构造免证书强校验的 SSL 上下文，兼容本机代理与海外云端容器直连
SSL_CTX = ssl.create_default_context()
SSL_CTX.check_hostname = False
SSL_CTX.verify_mode = ssl.CERT_NONE


# =====================================================================
# 第一块：构建网络请求通道（本机自动走代理，GitHub Actions 云端自动直连）
# =====================================================================
def build_openers():
    """若检测到本机开启了 7897/7890 代理端口则优先走代理，否则直接直连外网。"""
    openers = []
    for port in (7897, 7890):
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.25):
                openers.append(
                    urllib.request.build_opener(
                        urllib.request.ProxyHandler(
                            {"http": f"http://127.0.0.1:{port}", "https": f"http://127.0.0.1:{port}"}
                        ),
                        urllib.request.HTTPSHandler(context=SSL_CTX),
                    )
                )
        except OSError:
            continue
    openers.append(
        urllib.request.build_opener(
            urllib.request.ProxyHandler({}),
            urllib.request.HTTPSHandler(context=SSL_CTX),
        )
    )
    return openers


def http_json(url, openers, data_bytes=None, headers=None, timeout=10):
    """发送 GET 或 POST 请求并解析 JSON，遇到单通道抖动自动尝试备用通道。"""
    req_headers = {"User-Agent": BROWSER_UA, "Accept": "application/json"}
    if headers:
        req_headers.update(headers)
    last_err = None
    for op in openers:
        try:
            req = urllib.request.Request(url, data=data_bytes, headers=req_headers)
            with op.open(req, timeout=timeout) as resp:
                return json.load(resp)
        except Exception as exc:
            last_err = exc
    raise RuntimeError(f"HTTP request failed for {url}: {last_err}")


def write_text_atomic(path, content):
    """先写临时文件再原子替换目标文件，防止写半截文件破坏线上数据包。"""
    tmp_path = f"{path}.tmp.{os.getpid()}"
    with open(tmp_path, "w", encoding="utf-8") as f:
        f.write(content)
    os.replace(tmp_path, path)


# =====================================================================
# 第二块：拉取实时外汇汇率（USD/CNY、EUR/USD、EUR/CNY 双源互备）
# =====================================================================
def fetch_live_fx(openers):
    """从 Coinbase 与 open.er-api 公开接口获取最新美元兑人民币、欧元兑美元与欧元兑人民币汇率。"""
    fx = {"usdcny": None, "eurusd": None, "eurcny": None}
    for url in (
        "https://api.coinbase.com/v2/exchange-rates?currency=USD",
        "https://open.er-api.com/v6/latest/USD",
    ):
        try:
            d = http_json(url, openers, timeout=8)
            rates = (d.get("data") or {}).get("rates") or d.get("rates") or {}
            cny = float(rates.get("CNY") or 0)
            eur = float(rates.get("EUR") or 0)
            if 3.0 < cny < 15.0:
                fx["usdcny"] = round(cny, 4)
            if 0.3 < eur < 2.0:
                fx["eurusd"] = round(1.0 / eur, 5)
            if fx["usdcny"] and fx["eurusd"]:
                fx["eurcny"] = round(fx["usdcny"] * fx["eurusd"], 4)
                break
        except Exception:
            continue

    # 再用 EUR 基准接口校准一次 EUR/USD 与 EUR/CNY
    for url in (
        "https://api.coinbase.com/v2/exchange-rates?currency=EUR",
        "https://open.er-api.com/v6/latest/EUR",
    ):
        try:
            d = http_json(url, openers, timeout=8)
            rates = (d.get("data") or {}).get("rates") or d.get("rates") or {}
            usd = float(rates.get("USD") or 0)
            cny = float(rates.get("CNY") or 0)
            if 0.5 < usd < 2.5:
                fx["eurusd"] = round(usd, 5)
            if 4.0 < cny < 18.0:
                fx["eurcny"] = round(cny, 4)
            if fx["eurusd"] and fx["eurcny"] and not fx["usdcny"]:
                fx["usdcny"] = round(fx["eurcny"] / fx["eurusd"], 4)
            if fx["eurusd"] and fx["eurcny"]:
                break
        except Exception:
            continue
    return fx


# =====================================================================
# 第三块：拉取 Polymarket 链上公开持仓与 Polygon 钱包稳定币可用现金，原地更新 pm_live_bundle
# =====================================================================
def fetch_polygon_wallet_cash(wallet, openers):
    """通过 Polygon 公共 RPC 查询钱包中 pUSD + USDC.e + Native USDC 三种美元合约余额之和。"""
    pad_addr = wallet[2:].lower().rjust(64, "0")
    call_data = "0x70a08231" + pad_addr
    contracts = (
        "0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB",  # Polymarket pUSD Collateral
        "0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174",  # Bridged USDC.e
        "0x3c499c542cEF5E3811e1192ce70d8cC03d5c3359",  # Native USDC
    )
    rpcs = (
        "https://polygon-bor-rpc.publicnode.com",
        "https://1rpc.io/matic",
        "https://polygon-rpc.com",
    )
    for rpc_url in rpcs:
        try:
            total_usdc = 0.0
            for idx, contract in enumerate(contracts, start=1):
                payload = json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": idx,
                        "method": "eth_call",
                        "params": [{"to": contract, "data": call_data}, "latest"],
                    }
                ).encode("utf-8")
                res = http_json(
                    rpc_url,
                    openers,
                    data_bytes=payload,
                    headers={"Content-Type": "application/json"},
                    timeout=8,
                )
                hex_val = res.get("result")
                if not hex_val or hex_val == "0x":
                    raise ValueError(f"empty rpc result from {rpc_url}")
                total_usdc += int(hex_val, 16) / 1e6
            return round(total_usdc, 2)
        except Exception:
            continue
    return None


def update_pm_bundle(repo_dir, openers, fx_info, now_bj):
    """读取仓库根目录 pm_live_bundle.json，用链上实时持仓、现金与汇率原地更新并同步输出 pm_live_bundle.js。"""
    json_path = os.path.join(repo_dir, "pm_live_bundle.json")
    js_path = os.path.join(repo_dir, "pm_live_bundle.js")
    if not os.path.isfile(json_path):
        print("[PM-SKIP] pm_live_bundle.json not found in", repo_dir)
        return False

    with open(json_path, "r", encoding="utf-8") as f:
        bundle = json.load(f)
    ds = bundle.get("datasets") or {}
    hist_rows = ds.get("pm_history") or []
    if not isinstance(hist_rows, list) or not hist_rows:
        print("[PM-SKIP] pm_history empty")
        return False

    pos_url = f"https://data-api.polymarket.com/positions?user={WALLET_ADDR}&sizeThreshold=0.01&limit=100"
    pos_list = None
    try:
        raw_pos = http_json(pos_url, openers, timeout=12)
        if isinstance(raw_pos, list):
            pos_list = raw_pos
        elif isinstance(raw_pos, dict) and isinstance(raw_pos.get("data"), list):
            pos_list = raw_pos["data"]
    except Exception as exc:
        print(f"[PM-WARN] positions fetch error: {exc}")

    cash_usdc = fetch_polygon_wallet_cash(WALLET_ADDR, openers)
    usdcny_live = fx_info.get("usdcny")

    if pos_list is None and cash_usdc is None and not usdcny_live:
        print("[PM-SKIP] no live data fetched")
        return False

    today_str = now_bj.strftime("%Y-%m-%d")
    hm_slash = now_bj.strftime("%m/%d %H:%M")
    utc_iso = now_bj.astimezone(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    latest_date = max(str(r.get("date") or "") for r in hist_rows)

    if usdcny_live:
        fx_map = ds.setdefault("fx_usdcny", {})
        if isinstance(fx_map, dict):
            target_fx = fx_map["rates"] if isinstance(fx_map.get("rates"), dict) else fx_map
            target_fx[today_str] = usdcny_live
            target_fx[latest_date] = usdcny_live

    prev_open_unrl = sum(
        float(r.get("unrealized_pnl") or 0.0)
        for r in hist_rows
        if r.get("date") == latest_date and r.get("kind") == "open"
    )

    if isinstance(pos_list, list):
        by_asset = {}
        by_slug_out = {}
        for p in pos_list:
            if not isinstance(p, dict):
                continue
            tk = str(p.get("asset") or p.get("token_id") or "").strip()
            if tk:
                by_asset[tk] = p
            if p.get("slug"):
                by_slug_out[f"{p.get('slug')}||{p.get('outcome') or ''}"] = p

        matched_tokens = set()
        sample_cash = cash_usdc
        for r in hist_rows:
            if r.get("date") != latest_date:
                continue
            if sample_cash is None and r.get("cash_usdc") is not None:
                sample_cash = r.get("cash_usdc")
            if cash_usdc is not None:
                r["cash_usdc"] = cash_usdc
            if r.get("kind") != "open":
                continue
            tk = str(r.get("token") or "").strip()
            sk = f"{r.get('slug') or ''}||{r.get('outcome') or ''}"
            p = by_asset.get(tk) or by_slug_out.get(sk)
            if not p:
                continue
            if tk:
                matched_tokens.add(tk)
            cur_px = float(p.get("curPrice") if p.get("curPrice") is not None else (p.get("current_price") or r.get("price") or 0.0))
            sz = float(p.get("size") if p.get("size") is not None else (p.get("current_size") or r.get("size") or 0.0))
            avg_px = float(p.get("avgPrice") if p.get("avgPrice") is not None else (p.get("avg_price") or r.get("avg_price") or 0.0))
            cur_val = float(p.get("currentValue") if p.get("currentValue") is not None else (p.get("current_value") if p.get("current_value") is not None else sz * cur_px))
            init_val = float(p.get("initialValue")) if (p.get("initialValue") is not None and float(p.get("initialValue") or 0) > 0) else float(r.get("cost") or (sz * avg_px))
            c_pnl = float(p.get("cashPnl")) if p.get("cashPnl") is not None else (cur_val - init_val)
            old_unrl = float(r.get("unrealized_pnl") or 0.0)

            r["price"] = round(cur_px, 4)
            r["size"] = round(sz, 4)
            if avg_px > 0:
                r["avg_price"] = round(avg_px, 4)
            r["value"] = round(cur_val, 4)
            if init_val > 0:
                r["cost"] = round(init_val, 4)
            r["unrealized_pnl"] = round(c_pnl, 4)
            if r.get("realized_pnl") is not None:
                r["total_pnl"] = round(float(r["realized_pnl"]) + c_pnl, 4)
            else:
                r["total_pnl"] = round(float(r.get("total_pnl") or 0.0) + (c_pnl - old_unrl), 4)
            r["fetched_at"] = utc_iso
            if p.get("redeemable"):
                r["kind"] = "won_unredeemed" if cur_px > 0 else "lost"

        # 补充期间新成交建仓的活跃头寸
        for p in pos_list:
            if not isinstance(p, dict) or p.get("redeemable"):
                continue
            tk = str(p.get("asset") or p.get("token_id") or "").strip()
            sz = float(p.get("size") or p.get("current_size") or 0.0)
            if not tk or tk in matched_tokens or sz < 0.01:
                continue
            matched_tokens.add(tk)
            cur_px = float(p.get("curPrice") or p.get("current_price") or 0.0)
            avg_px = float(p.get("avgPrice") or p.get("avg_price") or 0.0)
            cur_val = float(p.get("currentValue") if p.get("currentValue") is not None else sz * cur_px)
            init_val = float(p.get("initialValue") if p.get("initialValue") is not None else sz * avg_px)
            c_pnl = float(p.get("cashPnl") if p.get("cashPnl") is not None else (cur_val - init_val))
            real_pnl = float(p.get("realizedPnl") or 0.0)
            hist_rows.append(
                {
                    "key": f"{latest_date}_{tk[-12:]}",
                    "date": latest_date,
                    "fetched_at": utc_iso,
                    "token": tk,
                    "title": p.get("title") or "",
                    "outcome": p.get("outcome") or "",
                    "kind": "open",
                    "status": "OPEN",
                    "event_slug": p.get("eventSlug") or p.get("event_slug") or "",
                    "slug": p.get("slug") or "",
                    "end_date": str(p.get("endDate") or p.get("end_date") or "")[:10],
                    "size": round(sz, 4),
                    "avg_price": round(avg_px, 4),
                    "price": round(cur_px, 4),
                    "value": round(cur_val, 4),
                    "cost": round(init_val, 4),
                    "fees": 0.0,
                    "unrealized_pnl": round(c_pnl, 4),
                    "realized_pnl": round(real_pnl, 4),
                    "total_pnl": round(real_pnl + c_pnl, 4),
                    "negative_risk": bool(p.get("negativeRisk") or p.get("negative_risk")),
                    "cash_usdc": sample_cash,
                }
            )
    elif cash_usdc is not None:
        for r in hist_rows:
            if r.get("date") == latest_date:
                r["cash_usdc"] = cash_usdc

    open_now = [r for r in hist_rows if r.get("date") == latest_date and r.get("kind") == "open"]
    new_open_val = sum(float(r.get("value") or 0.0) for r in open_now)
    new_open_cost = sum(float(r.get("cost") or 0.0) for r in open_now)
    new_open_unrl = sum(float(r.get("unrealized_pnl") or 0.0) for r in open_now)
    delta_unrl = new_open_unrl - prev_open_unrl

    for r in hist_rows:
        if r.get("date") == latest_date:
            r["portfolio_value"] = round(new_open_val, 4)

    curve = ds.get("pm_pnl_curve")
    if isinstance(curve, list) and curve:
        last_pt = curve[-1]
        last_pt["unrealized_pnl"] = round(new_open_unrl, 2)
        last_pt["total_pnl"] = round(float(last_pt.get("total_pnl") or 0.0) + delta_unrl, 2)
        if "trade_pnl" in last_pt:
            last_pt["trade_pnl"] = last_pt["total_pnl"]
        if "position_pnl" in last_pt:
            last_pt["position_pnl"] = round(float(last_pt.get("position_pnl") or 0.0) + delta_unrl, 2)
        if "economic_pnl" in last_pt:
            last_pt["economic_pnl"] = round(float(last_pt.get("economic_pnl") or 0.0) + delta_unrl, 2)
        last_pt["timestamp"] = int(now_bj.timestamp())

    metrics = ds.get("pm_metrics")
    if isinstance(metrics, dict):
        msum = metrics.get("summary") if isinstance(metrics.get("summary"), dict) else metrics
        eff_fx = usdcny_live or float(msum.get("latest_usdcny") or msum.get("usdcny_rate") or 0.0)
        if usdcny_live:
            msum["latest_usdcny"] = usdcny_live
            msum["usdcny_rate"] = usdcny_live
        if msum.get("total_pnl_usd") is not None:
            msum["total_pnl_usd"] = round(float(msum["total_pnl_usd"]) + delta_unrl, 2)
        if isinstance(curve, list) and len(curve) >= 2:
            msum["pnl_24h_usd"] = round(float(curve[-1].get("total_pnl") or 0.0) - float(curve[-2].get("total_pnl") or 0.0), 2)
        if eff_fx > 0:
            msum["unrealized_pnl_cny"] = round(new_open_unrl * eff_fx, 2)
            if msum.get("realized_pnl_cny") is not None:
                msum["total_pnl_cny"] = round(float(msum["realized_pnl_cny"]) + msum["unrealized_pnl_cny"], 2)
        d_series = metrics.get("daily_series") or metrics.get("pm_daily_series")
        if isinstance(d_series, list) and d_series:
            last_ds = d_series[-1]
            if eff_fx > 0:
                last_ds["usdcny"] = eff_fx
            last_ds["open_value"] = round(new_open_val, 2)
            last_ds["open_cost"] = round(new_open_cost, 2)
            last_ds["unrealized_pnl"] = round(new_open_unrl, 2)
            if last_ds.get("total_pnl") is not None:
                last_ds["total_pnl"] = round(float(last_ds["total_pnl"]) + delta_unrl, 2)
            if msum.get("total_pnl_cny") is not None:
                last_ds["total_pnl_cny"] = msum["total_pnl_cny"]

    bundle["updated_hm"] = hm_slash
    json_str = json.dumps(bundle, ensure_ascii=False)
    write_text_atomic(json_path, json_str)
    write_text_atomic(js_path, f"window.__PM_LIVE_BUNDLE = {json_str};\n")
    print(f"[PM-OK] updated_hm={hm_slash} open={len(open_now)} val=${new_open_val:.2f} cash=${cash_usdc} fx={usdcny_live}")
    return True


# =====================================================================
# 第四块：拉取 Yahoo Finance / TradingView 实时股价与欧元汇率，原地更新股票 live_bundle
# =====================================================================
def _norm_quote_ccy(ccy):
    """标准化交易币种：严格保留伦敦便士 GBp -> GBX，避免与英镑 GBP 混用产生 100 倍偏差。"""
    s = str(ccy or "").strip()
    if not s:
        return "USD"
    if s in ("GBp", "GBX"):
        return "GBX"
    return s.upper()


def build_yahoo_syms_for_spec(spec):
    """根据合约元数据（yahoo_sym / t212_ticker / isin / ccy / account_type）生成有序 Yahoo 候选符号。"""
    t = str(spec.get("tk") or "").strip().upper()
    c = _norm_quote_ccy(spec.get("ccy") or "USD")
    ys = str(spec.get("yahoo_sym") or "").strip().upper()
    raw_t = str(spec.get("t212_ticker") or "").strip()
    isin = str(spec.get("isin") or "").strip().upper()
    is_crypto = bool(spec.get("is_crypto")) or t == "BTC"
    norm_us = t.replace(".", "-").replace("_", "-")

    out = []

    def _add(s):
        if s and s not in out:
            out.append(s)

    if is_crypto:
        if ys:
            _add(ys)
        _add(f"{t}-{c}")
        return out

    if ys:
        _add(ys)
    if raw_t.endswith("_US_EQ"):
        _add(norm_us)
        _add(t)
        return out
    if raw_t.endswith("l_EQ"):
        _add(f"{t}.L")
        return out
    if raw_t.endswith("d_EQ"):
        _add(f"{t}.DE")

    if c == "EUR":
        for ext in (".DE", ".AS", ".PA", ".MC", ".MI"):
            _add(f"{t}{ext}")
    elif c in ("GBP", "GBX"):
        _add(f"{t}.L")
    elif c == "CHF":
        _add(f"{t}.SW")
    else:
        if isin.startswith(("IE", "LU")):
            _add(f"{t}.L")
            _add(norm_us)
        else:
            _add(norm_us)
            _add(t)
            _add(f"{t}.L")
    return out


def _derive_tv_prefixes_for_spec(spec):
    """根据合约后缀、ISIN 与计价币种生成 TradingView 主交易所前缀优先级列表（完全剔除瑞士 BX 与小所噪音）。"""
    raw_t = str(spec.get("t212_ticker") or "").strip()
    ys = str(spec.get("yahoo_sym") or "").strip().upper()
    isin = str(spec.get("isin") or "").strip().upper()
    c = _norm_quote_ccy(spec.get("ccy") or "USD")
    if raw_t.endswith("_US_EQ"):
        return ("NASDAQ", "NYSE", "AMEX")
    if raw_t.endswith("_CA_EQ") or ys.endswith(".TO"):
        return ("TSX",)
    if raw_t.endswith("l_EQ") or ys.endswith(".L"):
        return ("LSE", "LSIN")
    if raw_t.endswith("d_EQ") or ys.endswith(".DE"):
        return ("XETR", "FWB")
    if any(raw_t.endswith(s) for s in ("a_EQ", "p_EQ", "b_EQ", "u_EQ")) or ys.endswith((".AS", ".PA", ".BR", ".LS")):
        return ("EURONEXT",)
    if raw_t.endswith("m_EQ") or ys.endswith(".MI"):
        return ("MIL",)
    if raw_t.endswith("e_EQ") or ys.endswith(".MC"):
        return ("BME",)
    if raw_t.endswith("s_EQ") or ys.endswith(".SW"):
        return ("SIX",)
    if c == "EUR":
        return ("XETR", "EURONEXT", "MIL", "BME", "FWB")
    if c in ("GBP", "GBX"):
        return ("LSE", "LSIN")
    if c == "CHF":
        return ("SIX",)
    if isin.startswith(("IE", "LU")):
        return ("LSE", "LSIN", "NASDAQ", "NYSE", "AMEX")
    return ("NASDAQ", "NYSE", "AMEX", "LSE", "LSIN")


def _get_spec_open_state(spec, tv_exch=""):
    """按合约所属交易所当地时区判断当前是否处于今日正盘开盘前，并返回（before_open, exch_today, is_weekend, us_session）。"""
    tk = str((spec or {}).get("tk") or "").strip().upper()
    if bool((spec or {}).get("is_crypto")) or tk == "BTC":
        utc_today = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d")
        return False, utc_today, False, "reg"
    try:
        from zoneinfo import ZoneInfo
        ex_u = str(tv_exch or "").strip().upper()
        raw_t = str((spec or {}).get("t212_ticker") or "").strip()
        ys_u = str((spec or {}).get("yahoo_sym") or "").strip().upper()
        ccy_u = _norm_quote_ccy((spec or {}).get("ccy") or "USD")

        if ex_u in ("LSE", "LSIN") or raw_t.endswith("l_EQ") or ys_u.endswith(".L"):
            tz_name, open_hm, is_us = "Europe/London", 800, False
        elif ex_u in ("NASDAQ", "NYSE", "AMEX") or raw_t.endswith("_US_EQ") or (ccy_u == "USD" and not ys_u.endswith(".L") and not raw_t.endswith("_EQ")):
            tz_name, open_hm, is_us = "America/New_York", 930, True
        else:
            tz_name, open_hm, is_us = "Europe/Berlin", 900, False

        now_loc = datetime.datetime.now(ZoneInfo(tz_name))
        ymd_loc = now_loc.strftime("%Y-%m-%d")
        is_wknd = now_loc.weekday() >= 5
        hm_loc = now_loc.hour * 100 + now_loc.minute
        us_sess = "reg"
        if is_us:
            if is_wknd:
                us_sess = "post"
            elif hm_loc < 400:
                us_sess = "overnight"
            elif hm_loc < 930:
                us_sess = "pre"
            elif hm_loc < 1600:
                us_sess = "reg"
            else:
                us_sess = "post"
        if is_wknd:
            return False, ymd_loc, True, us_sess
        return (hm_loc < open_hm), ymd_loc, False, us_sess
    except Exception:
        bj_day = datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=8))).strftime("%Y-%m-%d")
        return False, bj_day, False, "reg"


def fetch_yahoo_quote(spec_or_tk, ccy, ref_price, openers):
    """请求 Yahoo Finance v8 chart（加密资产优先 Coinbase 现货 + Kraken 日线开盘）获取实时现价与严格分段的基准价。"""
    if isinstance(spec_or_tk, dict):
        spec = spec_or_tk
    else:
        spec = {"tk": str(spec_or_tk or "").strip().upper(), "ccy": ccy, "ref_px": ref_price}
    tk = str(spec.get("tk") or "").strip().upper()
    want_ccy = _norm_quote_ccy(spec.get("ccy") or ccy) if (spec.get("ccy") or ccy) else ""
    ref_p = float(spec.get("ref_px") or ref_price or 0.0)
    is_crypto = bool(spec.get("is_crypto")) or tk == "BTC"
    lo_lim, hi_lim = (0.40, 2.50) if is_crypto else (0.50, 2.00)

    if is_crypto and want_ccy:
        cb_px = 0.0
        try:
            cb_d = http_json(f"https://api.coinbase.com/v2/prices/{tk}-{want_ccy}/spot", openers, timeout=6)
            cand_cb = float(((cb_d.get("data") or {}).get("amount")) or 0.0)
            if cand_cb > 0 and (ref_p <= 0 or (lo_lim <= (cand_cb / ref_p) <= hi_lim)):
                cb_px = round(cand_cb, 2)
        except Exception:
            cb_px = 0.0
        kr_open, kr_day = None, datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d")
        try:
            kr_base = "XBT" if tk == "BTC" else tk
            kr_d = http_json(f"https://api.kraken.com/0/public/OHLC?pair={kr_base}{want_ccy}&interval=1440", openers, timeout=5)
            kr_res = (kr_d.get("result") or {}) if isinstance(kr_d, dict) else {}
            s_list = next((v for k, v in kr_res.items() if k != "last" and isinstance(v, list) and v), None)
            if s_list:
                last_c = s_list[-1]
                cand_o = float(last_c[1] or 0.0)
                cand_cl = float(last_c[4] or 0.0)
                if cand_o > 0 and (ref_p <= 0 or (lo_lim <= (cand_o / ref_p) <= hi_lim)):
                    kr_open = round(cand_o, 2)
                    kr_day = datetime.datetime.fromtimestamp(int(last_c[0]), datetime.timezone.utc).strftime("%Y-%m-%d")
                if cb_px <= 0 and cand_cl > 0 and (ref_p <= 0 or (lo_lim <= (cand_cl / ref_p) <= hi_lim)):
                    cb_px = round(cand_cl, 2)
        except Exception:
            pass
        if cb_px > 0:
            return {
                "price": cb_px,
                "open": kr_open,
                "open_date": kr_day if kr_open else "",
                "open_source": "direct_open" if kr_open else "",
                "exch_today": kr_day,
                "source": f"coinbase:{tk}-{want_ccy}",
            }

    before_reg, exch_today, is_wknd, _ = _get_spec_open_state(spec)
    cands = [tk] if "=" in tk else build_yahoo_syms_for_spec(spec)
    for sym in cands:
        for host in ("query1.finance.yahoo.com", "query2.finance.yahoo.com"):
            url = f"https://{host}/v8/finance/chart/{urllib.parse.quote(sym)}?range=10d&interval=1d"
            try:
                data = http_json(url, openers, timeout=7)
                res = ((data.get("chart") or {}).get("result") or [None])[0]
                if not res:
                    continue
                meta = res.get("meta") or {}
                meta_ccy = _norm_quote_ccy(meta.get("currency") or "") if meta.get("currency") else ""
                if meta_ccy and want_ccy and meta_ccy != want_ccy:
                    continue
                mkt_px = float(meta.get("regularMarketPrice") or 0.0)
                if mkt_px <= 0:
                    continue
                if ref_p > 0 and not (lo_lim <= (mkt_px / ref_p) <= hi_lim):
                    continue
                q0 = ((res.get("indicators") or {}).get("quote") or [{}])[0]
                ts_list = res.get("timestamp") or []
                opens_raw = q0.get("open") or []
                closes_raw = q0.get("close") or []
                gmt_off = int(meta.get("gmtoffset") or 0)
                open_by_day = {}
                close_by_day = {}
                for ts_v, o_v, c_v in zip(ts_list, opens_raw, closes_raw):
                    d_str = datetime.datetime.fromtimestamp(int(ts_v) + gmt_off, datetime.timezone.utc).strftime("%Y-%m-%d")
                    if o_v is not None and float(o_v) > 0:
                        open_by_day[d_str] = round(float(o_v), 4)
                    if c_v is not None and float(c_v) > 0:
                        close_by_day[d_str] = round(float(c_v), 4)
                prev_c_days = [dy for dy in sorted(close_by_day.keys()) if dy < exch_today]
                meta_prev_c = round(float(meta.get("chartPreviousClose") or meta.get("previousClose") or 0.0), 4)
                prev_c_val = close_by_day[prev_c_days[-1]] if prev_c_days else meta_prev_c
                prev_c_day = prev_c_days[-1] if prev_c_days else ""

                if (not before_reg) and exch_today in open_by_day:
                    chosen_open, chosen_day, chosen_src = open_by_day[exch_today], exch_today, "yahoo_open"
                elif is_wknd and open_by_day:
                    chosen_day = sorted(open_by_day.keys())[-1]
                    chosen_open, chosen_src = open_by_day[chosen_day], "yahoo_open"
                elif prev_c_val > 0:
                    chosen_open = prev_c_val
                    chosen_day = prev_c_day
                    chosen_src = "prev_close_premarket" if before_reg else "prev_close_fallback"
                else:
                    chosen_open, chosen_day, chosen_src = None, "", ""
                return {
                    "price": round(mkt_px, 4),
                    "open": round(chosen_open, 4) if chosen_open else None,
                    "open_date": chosen_day,
                    "open_source": chosen_src,
                    "exch_today": exch_today,
                    "source": f"yahoo:{sym}",
                }
            except Exception:
                continue
    return None


def fetch_tradingview_quotes(missing_specs, openers):
    """使用 TradingView Scanner 精确交易所前缀补齐未命中标的，严格执行开盘前取上日收盘、开盘后取本交易日开盘。"""
    equity_specs = [sp for sp in missing_specs if not (sp.get("is_crypto") or sp.get("tk") == "BTC")]
    if not equity_specs:
        return {}
    tv_tickers = []
    seen_tv = set()
    spec_by_key = {}
    prefixes_by_key = {}
    for sp in equity_specs:
        t = str(sp["tk"]).upper()
        c = _norm_quote_ccy(sp.get("ccy") or "USD")
        key = (t, c)
        spec_by_key[key] = sp
        pfs = _derive_tv_prefixes_for_spec(sp)
        prefixes_by_key[key] = pfs
        tv_sym = t.replace("_", ".")
        for pf in pfs:
            cand = f"{pf}:{tv_sym}"
            if cand not in seen_tv:
                seen_tv.add(cand)
                tv_tickers.append(cand)

    payload = json.dumps(
        {
            "symbols": {"tickers": tv_tickers, "query": {"types": []}},
            "columns": ["name", "exchange", "close", "open", "currency", "premarket_close", "postmarket_close", "change_abs", "isin"],
        }
    ).encode("utf-8")
    found = {}
    best_score = {}
    try:
        resp = http_json(
            "https://scanner.tradingview.com/global/scan",
            openers,
            data_bytes=payload,
            headers={"Content-Type": "text/plain;charset=UTF-8"},
            timeout=9,
        )
        for row in resp.get("data") or []:
            d = row.get("d") or []
            if len(d) < 5:
                continue
            raw_nm = str(d[0] or "").strip().upper()
            norm_nm = raw_nm.replace(".", "_")
            exch = str(d[1] or "").strip().upper()
            cl_px = float(d[2] or 0.0)
            op_px = float(d[3]) if d[3] is not None and float(d[3] or 0) > 0 else None
            row_ccy = _norm_quote_ccy(d[4] or "")
            pre_px = float(d[5] or 0.0) if len(d) > 5 and d[5] is not None else 0.0
            post_px = float(d[6] or 0.0) if len(d) > 6 and d[6] is not None else 0.0
            row_isin = str(d[8] or "").strip().upper() if len(d) > 8 and d[8] is not None else ""
            if cl_px <= 0:
                continue
            key = (raw_nm, row_ccy) if (raw_nm, row_ccy) in spec_by_key else ((norm_nm, row_ccy) if (norm_nm, row_ccy) in spec_by_key else None)
            if key is None:
                continue
            sp = spec_by_key[key]
            t_out = sp["tk"]
            if sp.get("isin") and row_isin and str(sp["isin"]).upper() != row_isin:
                continue
            pfs = prefixes_by_key[key]
            if exch not in pfs:
                continue
            before_reg, exch_today, is_wknd, us_sess = _get_spec_open_state(sp, exch)
            live_px = cl_px
            if exch in ("NASDAQ", "NYSE", "AMEX"):
                if us_sess == "pre" and pre_px > 0:
                    live_px = pre_px
                elif us_sess in ("post", "overnight") and post_px > 0:
                    live_px = post_px
            ref_p = float(sp.get("ref_px") or 0.0)
            if ref_p > 0 and not (0.50 <= (live_px / ref_p) <= 2.00):
                continue
            sc = 100 - pfs.index(exch) * 10
            if t_out in best_score and sc <= best_score[t_out]:
                continue
            best_score[t_out] = sc
            if before_reg:
                eff_open, open_day, open_src = cl_px, "", "prev_close_premarket"
            elif op_px and op_px > 0:
                eff_open, open_day, open_src = op_px, ("" if is_wknd else exch_today), "direct_open"
            else:
                eff_open, open_day, open_src = None, "", "prev_close_fallback"
            found[t_out] = {
                "price": round(live_px, 4),
                "open": round(eff_open, 4) if eff_open else None,
                "open_date": open_day,
                "open_source": open_src,
                "exch_today": exch_today,
                "source": f"tv:{row.get('s')}",
            }
    except Exception as exc:
        print(f"[SD-WARN] TradingView fallback error: {exc}")
    return found


def update_stock_bundle(repo_dir, openers, fx_info, now_bj):
    """读取仓库根目录 live_bundle.json，用实时股价与欧元汇率原地重估持仓、现金总值与挂单价差，并写出 stock_live_bundle.js。"""
    json_path = os.path.join(repo_dir, "live_bundle.json")
    js_path = os.path.join(repo_dir, "stock_live_bundle.js")
    if not os.path.isfile(json_path):
        print("[SD-SKIP] live_bundle.json not found in", repo_dir)
        return False

    with open(json_path, "r", encoding="utf-8") as f:
        bundle = json.load(f)
    ds = bundle.get("datasets") or {}
    hist_rows = ds.get("history") or []
    holdings = ds.get("holdings") or []
    open_orders = ds.get("open_orders") or []
    if not isinstance(hist_rows, list) or not hist_rows:
        print("[SD-SKIP] stock history empty")
        return False

    # 若汇率接口未拿到 EUR/USD，尝试 Yahoo EURUSD=X 补齐
    eurusd_live = fx_info.get("eurusd")
    eurcny_live = fx_info.get("eurcny")
    if not eurusd_live:
        q_eu = fetch_yahoo_quote("EURUSD=X", "", None, openers)
        if q_eu and q_eu.get("price"):
            eurusd_live = round(float(q_eu["price"]), 5)
            if not eurcny_live and fx_info.get("usdcny"):
                eurcny_live = round(eurusd_live * float(fx_info["usdcny"]), 4)

    last_sd_date = max(str(r.get("date") or "") for r in hist_rows)
    latest_hist_by_t = {
        str(r.get("ticker") or "").upper(): r
        for r in hist_rows
        if r.get("date") == last_sd_date and r.get("ticker")
    }

    # 动态汇总在持股票与未成交挂单股票的完整合约规格（零硬编码）
    targets = {}
    for h in holdings:
        tk = str(h.get("ticker") or "").strip().upper()
        if not tk:
            continue
        hr = latest_hist_by_t.get(tk) or {}
        targets[tk] = {
            "tk": tk,
            "ccy": _norm_quote_ccy(h.get("ccy") or hr.get("instrument_ccy") or "USD"),
            "ref_px": float(hr.get("price") or h.get("avg_price") or 0.0),
            "yahoo_sym": str(h.get("yahoo_sym") or hr.get("yahoo_sym") or "").strip(),
            "t212_ticker": str(h.get("t212_ticker") or hr.get("t212_ticker") or "").strip(),
            "isin": str(h.get("isin") or hr.get("isin") or "").strip().upper(),
            "is_crypto": (str(h.get("account_type") or hr.get("account_type") or "") == "crypto" or tk == "BTC"),
        }
    for od in open_orders:
        tk = str(od.get("ticker") or "").strip().upper()
        if tk and tk not in targets:
            targets[tk] = {
                "tk": tk,
                "ccy": _norm_quote_ccy(od.get("ccy") or "USD"),
                "ref_px": float(od.get("current_price") or od.get("order_price") or 0.0),
                "yahoo_sym": str(od.get("yahoo_sym") or "").strip(),
                "t212_ticker": str(od.get("t212_ticker") or "").strip(),
                "isin": str(od.get("isin") or "").strip().upper(),
                "is_crypto": False,
            }

    quotes = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        fut_map = {
            pool.submit(fetch_yahoo_quote, sp, sp["ccy"], sp["ref_px"], openers): sp
            for sp in targets.values()
        }
        missing = []
        for fut, sp in fut_map.items():
            res = fut.result()
            if res:
                quotes[sp["tk"]] = res
            else:
                missing.append(sp)

    if missing:
        quotes.update(fetch_tradingview_quotes(missing, openers))

    if not quotes and not eurcny_live:
        print("[SD-SKIP] no live stock quotes or fx fetched")
        return False

    today_str = now_bj.strftime("%Y-%m-%d")
    hm_slash = now_bj.strftime("%m/%d %H:%M")
    hm_dash = now_bj.strftime("%m-%d %H:%M")
    utc_iso = now_bj.astimezone(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    if eurcny_live and isinstance(ds.get("fx_eurcny"), dict):
        ds["fx_eurcny"][today_str] = eurcny_live
        ds["fx_eurcny"][last_sd_date] = eurcny_live

    # 预先统计每只股票历史最高价，用于实时重算单股高点回撤 pos_dd_pct
    peak_px_by_t = {}
    for r in hist_rows:
        tk = str(r.get("ticker") or "").upper()
        px_v = float(r.get("price") or 0.0)
        if tk and px_v > peak_px_by_t.get(tk, 0.0):
            peak_px_by_t[tk] = px_v

    # 推导当前隐含 EUR/USD（若外网汇率源暂时缺失则从现有 USD 持仓真实市值与股数反推，绝不写死假汇率常数）
    if not eurusd_live:
        for r in latest_hist_by_t.values():
            if str(r.get("instrument_ccy") or "").upper() == "USD" and float(r.get("value_eur") or 0) > 0:
                derived = float(r.get("quantity") or 0) * float(r.get("price") or 0) / float(r["value_eur"])
                if derived > 0:
                    eurusd_live = round(derived, 5)
                    break

    # 建立按股票排序的历史收盘序列，用于开盘前精确核对上一交易日真实收盘价与日期
    prices_list = ds.get("prices")
    px_hist_by_t = {}
    if isinstance(prices_list, list):
        for pr in prices_list:
            if isinstance(pr, dict) and pr.get("ticker") and pr.get("date") and pr.get("close") is not None:
                px_hist_by_t.setdefault(str(pr["ticker"]).upper(), []).append((str(pr["date"])[:10], float(pr["close"])))
        for _tk_k in px_hist_by_t:
            px_hist_by_t[_tk_k].sort(key=lambda x: x[0])

    # 若北京时间已跨入新自然日，克隆上一快照日在持记录推进至 today_str，避免把昨天历史快照原地改写覆盖
    latest_rows = [r for r in hist_rows if r.get("date") == last_sd_date]
    if today_str > last_sd_date and latest_rows:
        cloned_rows = []
        for r_old in latest_rows:
            if r_old.get("ticker") == "INIT" or float(r_old.get("quantity") or 0.0) <= 0:
                continue
            r_new = dict(r_old)
            r_new["date"] = today_str
            r_new["key"] = f"{today_str}_{r_new.get('ticker')}"
            cloned_rows.append(r_new)
        if cloned_rows:
            hist_rows.extend(cloned_rows)
            last_sd_date = today_str
            latest_rows = cloned_rows

    # 更新最新快照日各持仓行的现价、欧元市值、单笔浮盈亏与当日分段基准盈亏（同步维护 session_open_date 与 session_open_source）
    for r in latest_rows:
        tk = str(r.get("ticker") or "").upper()
        q = quotes.get(tk)
        ccy = str(r.get("instrument_ccy") or "USD").upper()
        qty = float(r.get("quantity") or 0.0)
        old_px = float(r.get("price") or 0.0)
        old_val_eur = float(r.get("value_eur") or 0.0)
        new_px = float(q["price"]) if q else old_px
        if q:
            q_src = str(q.get("open_source") or "")
            q_open = float(q["open"]) if q.get("open") else 0.0
            q_exch_day = str(q.get("exch_today") or last_sd_date)[:10]
            q_open_day = str(q.get("open_date") or "")[:10]
            prev_bars = [b for b in px_hist_by_t.get(tk, []) if b[0] < q_exch_day]
            prev_d, prev_c = prev_bars[-1] if prev_bars else ("", 0.0)

            if q_src in ("yahoo_open", "direct_open") and q_open > 0:
                r["session_open"] = round(q_open, 4)
                r["session_open_source"] = q_src
                r["session_open_date"] = q_open_day or q_exch_day
            elif q_src == "prev_close_premarket":
                # 开盘前：强制对齐严格早于交易所今日的最近真实收盘价，防昨开或前天收盘混入
                if prev_c > 0 and (q_open <= 0 or abs(q_open - prev_c) / prev_c > 0.005):
                    r["session_open"] = round(prev_c, 4)
                    r["session_open_date"] = prev_d
                elif q_open > 0:
                    r["session_open"] = round(q_open, 4)
                    r["session_open_date"] = q_open_day or prev_d or str(r.get("session_open_date") or last_sd_date)
                r["session_open_source"] = "prev_close_premarket"
            elif q_src == "prev_close_fallback":
                # 已开盘但备用接口缺开盘价时：若本行已持有今日真实开盘价则严格保留，绝不倒退回昨收
                cur_src = str(r.get("session_open_source") or "")
                cur_od = str(r.get("session_open_date") or "")[:10]
                has_today_open = cur_src in ("yahoo_open", "direct_open", "cached_yahoo_open") and cur_od == q_exch_day
                if (not has_today_open) and (q_open > 0 or prev_c > 0):
                    r["session_open"] = round(q_open if q_open > 0 else prev_c, 4)
                    r["session_open_date"] = q_open_day or prev_d or cur_od or last_sd_date
                    r["session_open_source"] = "prev_close_fallback"
        sess_open = float(r.get("session_open") or new_px)

        r["price"] = round(new_px, 4)
        r["fetched_at"] = utc_iso
        if ccy == "EUR":
            val_eur = round(qty * new_px, 2)
            open_pnl_eur = round(qty * (new_px - sess_open), 2)
        elif eurusd_live and eurusd_live > 0:
            val_eur = round(qty * new_px / eurusd_live, 2)
            open_pnl_eur = round(qty * (new_px - sess_open) / eurusd_live, 2)
        elif old_px > 0 and old_val_eur > 0:
            scale_ratio = new_px / old_px
            val_eur = round(old_val_eur * scale_ratio, 2)
            open_pnl_eur = round(old_val_eur * ((new_px - sess_open) / old_px), 2)
        else:
            val_eur = old_val_eur
            open_pnl_eur = float(r.get("today_open_pnl_eur") or 0.0)

        cost_eur = float(r.get("cost_eur") or 0.0)
        pnl_eur = round(val_eur - cost_eur, 2)
        r["value_eur"] = val_eur
        r["pnl_eur"] = pnl_eur
        r["pos_total_pnl_eur"] = round(float(r.get("pos_realized_eur") or 0.0) + pnl_eur, 2)
        r["today_open_pnl_eur"] = open_pnl_eur

        cur_peak = max(peak_px_by_t.get(tk, 0.0), new_px)
        peak_px_by_t[tk] = cur_peak
        if cur_peak > 0:
            dd_v = round((new_px - cur_peak) / cur_peak * 100.0, 2)
            r["pos_dd_pct"] = 0.0 if abs(dd_v) < 1e-9 else min(0.0, dd_v)

    new_invested_val = round(sum(float(r.get("value_eur") or 0.0) for r in latest_rows), 2)
    new_cost_sum = round(sum(float(r.get("cost_eur") or 0.0) for r in latest_rows), 2)
    new_ppl = round(new_invested_val - new_cost_sum, 2)
    new_open_pnl_sum = round(sum(float(r.get("today_open_pnl_eur") or 0.0) for r in latest_rows), 2)

    cash_list = ds.get("live_cash")
    cash_obj = cash_list[0] if isinstance(cash_list, list) and cash_list and isinstance(cash_list[0], dict) else {}
    free_c = float(cash_obj.get("free") or (latest_rows[0].get("cash_eur") if latest_rows else 0.0) or 0.0)
    blocked_c = float(cash_obj.get("blocked") or 0.0)
    pie_c = float(cash_obj.get("pieCash") or 0.0)
    new_acct_total = round(free_c + blocked_c + pie_c + new_invested_val, 2)

    for r in latest_rows:
        old_ret_eur = float(r.get("account_total_return_eur") or 0.0)
        real_r = float(r.get("realized_result_eur") or 0.0)
        non_tr = float(r.get("non_trade_net_eur") or 0.0)
        new_ret_eur = round(new_ppl + real_r + non_tr, 2)
        delta_ret_eur = new_ret_eur - old_ret_eur
        r["account_total_return_eur"] = new_ret_eur
        r["account_total_eur"] = new_acct_total
        r["portfolio_open_pnl_eur"] = new_open_pnl_sum
        eff_ec = eurcny_live or float(r.get("eurcny_rate") or 0.0)
        if eurcny_live:
            r["eurcny_rate"] = eurcny_live
        if eff_ec > 0 and r.get("account_total_return_cny") is not None:
            r["account_total_return_cny"] = round(float(r["account_total_return_cny"]) + delta_ret_eur * eff_ec, 2)

    # 联动刷新 holdings、prices、signals、open_orders、live_cash 与 module_ts
    latest_pnl_map = {str(r.get("ticker") or "").upper(): r.get("pos_total_pnl_eur") for r in latest_rows}
    for h in holdings:
        tk = str(h.get("ticker") or "").upper()
        if tk in latest_pnl_map and latest_pnl_map[tk] is not None:
            h["pos_total_pnl_eur"] = latest_pnl_map[tk]

    prices_list = ds.get("prices")
    if isinstance(prices_list, list) and quotes:
        last_px_idx = {}
        for idx, pr in enumerate(prices_list):
            tk = str(pr.get("ticker") or "").upper()
            if tk in quotes:
                if tk not in last_px_idx or str(pr.get("date") or "") >= str(prices_list[last_px_idx[tk]].get("date") or ""):
                    last_px_idx[tk] = idx
        for tk, idx in last_px_idx.items():
            cur_bar_date = str(prices_list[idx].get("date") or "")[:10]
            bar_ccy = prices_list[idx].get("ccy") or targets.get(tk, {}).get("ccy") or "USD"
            if last_sd_date > cur_bar_date:
                prices_list.append({
                    "key": f"{tk}_{last_sd_date}",
                    "ticker": tk,
                    "date": last_sd_date,
                    "close": quotes[tk]["price"],
                    "ccy": bar_ccy,
                })
            else:
                prices_list[idx]["close"] = quotes[tk]["price"]

    # 同步刷新 signals 与 new_picks 的现价，并将建议买入价封顶至最新现价防倒挂
    for sig in ds.get("signals") or []:
        tk = str(sig.get("ticker") or "").upper()
        if tk in quotes and quotes[tk]["price"] > 0:
            sig["price"] = quotes[tk]["price"]
            if sig.get("suggested_buy_price") is not None and float(sig["suggested_buy_price"]) > sig["price"]:
                sig["suggested_buy_price"] = round(float(sig["price"]), 2)
                sig["suggested_order_type"] = "MARKET"

    for np_wrap in ds.get("new_picks") or []:
        if isinstance(np_wrap, dict) and isinstance(np_wrap.get("picks"), list):
            for pk in np_wrap["picks"]:
                ptk = str(pk.get("ticker") or "").split(".")[0].upper()
                if ptk in quotes and quotes[ptk]["price"] > 0:
                    pk["price"] = quotes[ptk]["price"]
                    if pk.get("suggested_buy_price") is not None and float(pk["suggested_buy_price"]) > pk["price"]:
                        pk["suggested_buy_price"] = round(float(pk["price"]), 2)
                        pk["suggested_order_type"] = "MARKET"

    for od in open_orders:
        tk = str(od.get("ticker") or "").upper()
        if tk in quotes and quotes[tk]["price"] > 0:
            cur_p = quotes[tk]["price"]
            ord_p = float(od.get("order_price") or 0.0)
            od["current_price"] = cur_p
            if ord_p > 0:
                od["gap_pct"] = round((ord_p - cur_p) / cur_p * 100.0, 2)

    if cash_obj:
        cash_obj["ppl"] = new_ppl
        cash_obj["total"] = new_acct_total
        cash_obj["synced_at"] = hm_slash

    mod_ts = ds.get("module_ts")
    if isinstance(mod_ts, list) and mod_ts and isinstance(mod_ts[0], dict):
        mod_ts[0]["live_sync"] = hm_slash
        if quotes:
            mod_ts[0]["prices"] = hm_slash

    bundle["updated_hm"] = hm_dash
    json_str = json.dumps(bundle, ensure_ascii=False)
    write_text_atomic(json_path, json_str)
    write_text_atomic(js_path, f"window.__SD_LIVE_BUNDLE = {json_str};\n")
    print(f"[SD-OK] updated_hm={hm_slash} quotes={len(quotes)}/{len(targets)} total_eur=€{new_acct_total:.2f} eurusd={eurusd_live} eurcny={eurcny_live}")
    return True


def run_cloud_live_update(repo_dir=None):
    """统一执行 Polymarket 与股票云端快照刷新，返回是否至少成功更新其中一项。"""
    if not repo_dir:
        # 若脚本位于 .gh_pages_repo/scripts/gh_actions_live_updater.py，则自动向上取仓库根目录
        here = os.path.dirname(os.path.abspath(__file__))
        repo_dir = os.path.dirname(here) if os.path.basename(here) == "scripts" else here
    repo_dir = os.path.abspath(repo_dir)
    now_bj = datetime.datetime.now(TZ_BJ)
    openers = build_openers()
    fx_info = fetch_live_fx(openers)
    pm_ok = update_pm_bundle(repo_dir, openers, fx_info, now_bj)
    sd_ok = update_stock_bundle(repo_dir, openers, fx_info, now_bj)
    return bool(pm_ok or sd_ok)


if __name__ == "__main__":
    target_dir = sys.argv[1] if len(sys.argv) > 1 else None
    ok = run_cloud_live_update(target_dir)
    if not ok:
        print("[WARN] Neither bundle updated (network unreachable or files missing)")

