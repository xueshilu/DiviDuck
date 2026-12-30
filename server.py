#!/usr/bin/env python3
"""
Local A-Share Real-Time Quote & Dividend Monitor Server.

Primary data source: 同花顺金融数据 API (https://fuyao.aicubes.cn)
Automatic fallback:  东方财富 (push2 / datacenter-web / np-anotice) & 腾讯行情 (qt.gtimg.cn)

Supports:
- 30s live price & valuation polling (/api/quotes)
- 3-year dividend records & commitment tracking (/api/dividends)
- Non-price live discovery & diff tracking for dividends, corporate actions,
  and dividend/commitment announcements (/api/updates, POST /api/updates/ack)

Uses Python 3 stdlib only. API keys are loaded strictly from config.local.json
or FUYAO_API_KEY environment variable and are never returned to clients.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
import re
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
CONFIG_PATH = BASE_DIR / "config.local.json"
COMMITMENTS_PATH = DATA_DIR / "commitments.json"
SNAPSHOT_PATH = DATA_DIR / "snapshot_fallback.json"
PORTFOLIO_PATH = DATA_DIR / "portfolio.json"
MONITOR_STATE_PATH = DATA_DIR / "monitor_state.json"
PORTFOLIO_LOCK = threading.Lock()
INDEX_PATH = BASE_DIR / "index.html"
SNAPSHOT_START_MARKER = "/*__SNAPSHOT_START__*/"
SNAPSHOT_END_MARKER = "/*__SNAPSHOT_END__*/"

TZ_CN = timezone(timedelta(hours=8))
DEFAULT_PORT = int(os.environ.get("PORT", "8785"))
FUYAO_COOLDOWN_SEC = 60
DIVIDEND_CACHE_TTL_SEC = 300
UPDATES_CACHE_TTL_SEC = 300
BG_SCAN_INTERVAL_SEC = 600
RECENT_WINDOW_DAYS = 60

STOCKS: List[Dict[str, str]] = [
    {"thscode": "601398.SH", "code": "601398", "name": "工商银行", "industry": "银行", "exchange": "SH", "em_secid": "1.601398", "qt_code": "sh601398"},
    {"thscode": "600600.SH", "code": "600600", "name": "青岛啤酒", "industry": "食品饮料", "exchange": "SH", "em_secid": "1.600600", "qt_code": "sh600600"},
    {"thscode": "601899.SH", "code": "601899", "name": "紫金矿业", "industry": "有色金属", "exchange": "SH", "em_secid": "1.601899", "qt_code": "sh601899"},
    {"thscode": "600452.SH", "code": "600452", "name": "涪陵电力", "industry": "公用事业", "exchange": "SH", "em_secid": "1.600452", "qt_code": "sh600452"},
    {"thscode": "600938.SH", "code": "600938", "name": "中国海油", "industry": "石油石化", "exchange": "SH", "em_secid": "1.600938", "qt_code": "sh600938"},
    {"thscode": "000895.SZ", "code": "000895", "name": "双汇发展", "industry": "食品饮料", "exchange": "SZ", "em_secid": "0.000895", "qt_code": "sz000895"},
    {"thscode": "000933.SZ", "code": "000933", "name": "神火股份", "industry": "有色金属", "exchange": "SZ", "em_secid": "0.000933", "qt_code": "sz000933"},
    {"thscode": "600887.SH", "code": "600887", "name": "伊利股份", "industry": "食品饮料", "exchange": "SH", "em_secid": "1.600887", "qt_code": "sh600887"},
    {"thscode": "601318.SH", "code": "601318", "name": "中国平安", "industry": "非银金融", "exchange": "SH", "em_secid": "1.601318", "qt_code": "sh601318"},
    {"thscode": "001286.SZ", "code": "001286", "name": "陕西能源", "industry": "公用事业", "exchange": "SZ", "em_secid": "0.001286", "qt_code": "sz001286"},
    {"thscode": "600916.SH", "code": "600916", "name": "中国黄金", "industry": "黄金珠宝", "exchange": "SH", "em_secid": "1.600916", "qt_code": "sh600916"},
]
STOCK_BY_CODE = {s["code"]: s for s in STOCKS}
STOCK_BY_THS = {s["thscode"]: s for s in STOCKS}

NOTICE_KEYWORDS = (
    "分红", "利润分配", "派息", "股息", "回报规划", "未来三年",
    "提质增效", "重回报", "质量回报双提升", "估值提升", "公司章程", "激励计划",
)
NOTICE_EXCLUDE = ("自查报告", "自主行权", "行权结果", "行权价格", "法律意见书")
COMMITMENT_KEYWORDS = ("回报规划", "未来三年", "提质增效", "重回报", "质量回报双提升", "估值提升", "激励计划")
DIVIDEND_KEYWORDS = ("分红", "利润分配", "派息", "股息")


def is_relevant_notice(title: str) -> bool:
    if not title or any(ex in title for ex in NOTICE_EXCLUDE):
        return False
    return any(k in title for k in NOTICE_KEYWORDS)


def load_config() -> Tuple[str, str]:
    base_url = os.environ.get("FUYAO_BASE_URL", "https://fuyao.aicubes.cn").rstrip("/")
    api_key = os.environ.get("FUYAO_API_KEY", "").strip()
    if CONFIG_PATH.exists():
        try:
            cfg = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
            base_url = str(cfg.get("fuyao_base_url") or base_url).rstrip("/")
            if not api_key:
                api_key = str(cfg.get("fuyao_api_key") or "").strip()
        except Exception:
            pass
    return base_url, api_key


FUYAO_BASE_URL, FUYAO_API_KEY = load_config()


def load_commitments() -> Dict[str, Any]:
    if COMMITMENTS_PATH.exists():
        return json.loads(COMMITMENTS_PATH.read_text(encoding="utf-8"))
    return {}


def safe_float(val: Any) -> Optional[float]:
    if val is None or val == "" or val == "-":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def now_cn() -> datetime:
    return datetime.now(TZ_CN)


def market_session_label(dt: datetime) -> str:
    if dt.weekday() >= 5:
        return "周末休市"
    hm = dt.hour * 60 + dt.minute
    if hm < 9 * 60 + 15:
        return "盘前"
    if hm < 9 * 60 + 30:
        return "集合竞价"
    if hm <= 11 * 60 + 30:
        return "上午盘中"
    if hm < 13 * 60:
        return "午间休市"
    if hm <= 15 * 60:
        return "下午盘中"
    return "已收盘"


def http_get_json(url: str, headers: Optional[Dict[str, str]] = None, timeout: float = 6.0) -> Any:
    hdrs = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)", **(headers or {})}
    req = urllib.request.Request(url, headers=hdrs)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def http_get_text(url: str, headers: Optional[Dict[str, str]] = None, timeout: float = 6.0, encoding: str = "utf-8") -> str:
    hdrs = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)", **(headers or {})}
    req = urllib.request.Request(url, headers=hdrs)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read().decode(encoding, "replace")


def fetch_json_resilient(url: str, headers: Optional[Dict[str, str]] = None, timeout: float = 10.0) -> Any:
    try:
        return http_get_json(url, headers=headers, timeout=timeout)
    except Exception:
        cmd = ["curl", "-sS", "--max-time", str(int(timeout) + 2), "-A", "Mozilla/5.0"]
        for k, v in (headers or {}).items():
            cmd.extend(["-H", f"{k}: {v}"])
        cmd.append(url)
        try:
            out = subprocess.check_output(cmd, text=True)
            return json.loads(out)
        except Exception:
            # HTTP/1.1 retry
            cmd.insert(2, "--http1.1")
            out = subprocess.check_output(cmd, text=True)
            return json.loads(out)


class FuyaoCircuitBreaker:
    """Thread-safe cooldown circuit breaker for Fuyao primary API."""

    def __init__(self, cooldown_sec: int = FUYAO_COOLDOWN_SEC) -> None:
        self._lock = threading.Lock()
        self._cooldown = cooldown_sec
        self._retry_after = 0.0
        self._last_ok = False
        self._last_detail = "尚未探测"

    def can_try(self) -> bool:
        if not FUYAO_API_KEY:
            return False
        with self._lock:
            return time.time() >= self._retry_after

    def record_success(self) -> None:
        with self._lock:
            self._retry_after = 0.0
            self._last_ok = True
            self._last_detail = "连接正常 (code=0)"

    def record_failure(self, err_msg: str) -> None:
        with self._lock:
            self._retry_after = time.time() + self._cooldown
            self._last_ok = False
            self._last_detail = err_msg

    def status_dict(self) -> Dict[str, Any]:
        with self._lock:
            rem = max(0, int(round(self._retry_after - time.time())))
            return {
                "name": "同花顺金融数据API",
                "base_url": FUYAO_BASE_URL,
                "configured": bool(FUYAO_API_KEY),
                "ok": self._last_ok,
                "detail": self._last_detail if FUYAO_API_KEY else "未配置 API Key",
                "next_retry_in_sec": rem,
            }


BREAKER = FuyaoCircuitBreaker()


def fetch_quotes_from_fuyao() -> List[Dict[str, Any]]:
    thscodes = ",".join(s["thscode"] for s in STOCKS)
    headers = {"X-api-key": FUYAO_API_KEY}
    snap_url = f"{FUYAO_BASE_URL}/api/a-share/prices/snapshot?thscodes={urllib.parse.quote(thscodes)}"
    snap = http_get_json(snap_url, headers=headers, timeout=4.5)
    if snap.get("code") != 0:
        raise RuntimeError(f"Fuyao snapshot code={snap.get('code')}: {snap.get('message')}")
    items = (snap.get("data") or {}).get("item") or []
    by_ths = {it["thscode"]: it for it in items if it.get("thscode")}

    val_by_ths: Dict[str, Dict[str, Any]] = {}
    try:
        val_url = f"{FUYAO_BASE_URL}/api/a-share/valuations/snapshot?thscodes={urllib.parse.quote(thscodes)}"
        vals = http_get_json(val_url, headers=headers, timeout=4.0)
        if vals.get("code") == 0:
            for v in (vals.get("data") or {}).get("item") or []:
                if v.get("thscode"):
                    val_by_ths[v["thscode"]] = v
    except Exception:
        pass

    result = []
    for meta in STOCKS:
        it = by_ths.get(meta["thscode"])
        if not it:
            raise RuntimeError(f"Missing {meta['thscode']} in Fuyao response")
        v = val_by_ths.get(meta["thscode"], {})
        result.append({
            "thscode": meta["thscode"],
            "code": meta["code"],
            "name": meta["name"],
            "industry": meta["industry"],
            "exchange": meta["exchange"],
            "last_price": safe_float(it.get("last_price")),
            "price_change": safe_float(it.get("price_change")),
            "price_change_pct": safe_float(it.get("price_change_ratio_pct")),
            "open_price": safe_float(it.get("open_price")),
            "high_price": safe_float(it.get("high_price")),
            "low_price": safe_float(it.get("low_price")),
            "prev_close": safe_float(it.get("prev_price")),
            "volume": safe_float(it.get("volume")),
            "turnover": safe_float(it.get("turnover")),
            "pe_ttm": safe_float(v.get("pe_ttm")),
            "pb_mrq": safe_float(v.get("pb_mrq")),
            "market_cap": None,
        })
    return result


def fetch_quotes_from_eastmoney() -> List[Dict[str, Any]]:
    secids = ",".join(s["em_secid"] for s in STOCKS)
    params = urllib.parse.urlencode({
        "fltt": "2",
        "secids": secids,
        "fields": "f12,f14,f2,f3,f4,f5,f6,f15,f16,f17,f18,f9,f23,f20",
    })
    url = f"https://push2.eastmoney.com/api/qt/ulist.np/get?{params}"
    data = http_get_json(url, headers={"Referer": "https://quote.eastmoney.com/"}, timeout=6.0)
    diff = (data.get("data") or {}).get("diff") or []
    by_code = {str(it.get("f12")): it for it in diff if it.get("f12")}
    if len(by_code) < len(STOCKS):
        raise RuntimeError(f"Eastmoney returned {len(by_code)}/{len(STOCKS)} stocks")
    result = []
    for meta in STOCKS:
        it = by_code[meta["code"]]
        vol_lots = safe_float(it.get("f5"))
        result.append({
            "thscode": meta["thscode"],
            "code": meta["code"],
            "name": meta["name"],
            "industry": meta["industry"],
            "exchange": meta["exchange"],
            "last_price": safe_float(it.get("f2")),
            "price_change_pct": safe_float(it.get("f3")),
            "price_change": safe_float(it.get("f4")),
            "volume": vol_lots * 100.0 if vol_lots is not None else None,
            "turnover": safe_float(it.get("f6")),
            "high_price": safe_float(it.get("f15")),
            "low_price": safe_float(it.get("f16")),
            "open_price": safe_float(it.get("f17")),
            "prev_close": safe_float(it.get("f18")),
            "pe_ttm": safe_float(it.get("f9")),
            "pb_mrq": safe_float(it.get("f23")),
            "market_cap": safe_float(it.get("f20")),
        })
    return result


def fetch_quotes_from_tencent() -> List[Dict[str, Any]]:
    qt_codes = ",".join(s["qt_code"] for s in STOCKS)
    url = f"https://qt.gtimg.cn/q={qt_codes}"
    raw = http_get_text(url, timeout=6.0, encoding="gbk")
    by_code: Dict[str, List[str]] = {}
    for line in raw.strip().splitlines():
        parts = line.split("~")
        if len(parts) > 46:
            by_code[parts[2].strip()] = parts
    if len(by_code) < len(STOCKS):
        raise RuntimeError(f"Tencent QT returned {len(by_code)}/{len(STOCKS)} stocks")
    result = []
    for meta in STOCKS:
        p = by_code[meta["code"]]
        vol_lots = safe_float(p[6])
        turnover_wan = safe_float(p[37])
        cap_yi = safe_float(p[45])
        result.append({
            "thscode": meta["thscode"],
            "code": meta["code"],
            "name": meta["name"],
            "industry": meta["industry"],
            "exchange": meta["exchange"],
            "last_price": safe_float(p[3]),
            "prev_close": safe_float(p[4]),
            "open_price": safe_float(p[5]),
            "volume": vol_lots * 100.0 if vol_lots is not None else None,
            "turnover": turnover_wan * 10000.0 if turnover_wan is not None else None,
            "price_change": safe_float(p[31]),
            "price_change_pct": safe_float(p[32]),
            "high_price": safe_float(p[33]),
            "low_price": safe_float(p[34]),
            "pe_ttm": safe_float(p[39]),
            "pb_mrq": safe_float(p[46]),
            "market_cap": cap_yi * 1e8 if cap_yi is not None else None,
        })
    return result


def _load_snapshot_close_map() -> Dict[str, float]:
    """Load last known positive closing/last prices from snapshot_fallback.json."""
    out: Dict[str, float] = {}
    if not SNAPSHOT_PATH.exists():
        return out
    try:
        snap = json.loads(SNAPSHOT_PATH.read_text(encoding="utf-8"))
        for s in (snap.get("quotes") or {}).get("stocks") or []:
            ths = s.get("thscode")
            p = safe_float(s.get("last_price"))
            if p is None or p <= 0:
                p = safe_float(s.get("prev_close"))
            if ths and p is not None and p > 0:
                out[ths] = p
    except Exception:
        pass
    return out


def apply_preopen_close_fallback(stocks_data: List[Dict[str, Any]], session: str) -> List[Dict[str, Any]]:
    """
    Ensure every stock always shows a valid latest closing price when the market
    has not officially opened yet (pre-market, call auction < 09:30, or null/0 last_price).
    """
    snap_closes: Optional[Dict[str, float]] = None
    for s in stocks_data:
        raw_last = safe_float(s.get("last_price"))
        prev_close = safe_float(s.get("prev_close"))
        if session == "集合竞价" and prev_close is not None and prev_close > 0:
            s["last_price"] = prev_close
            s["price_change"] = None
            s["price_change_pct"] = None
            s["price_is_last_close"] = True
        elif raw_last is None or raw_last <= 0:
            fallback_price = prev_close if (prev_close is not None and prev_close > 0) else None
            if fallback_price is None:
                if snap_closes is None:
                    snap_closes = _load_snapshot_close_map()
                fallback_price = snap_closes.get(s.get("thscode", ""))
            s["last_price"] = fallback_price
            s["price_change"] = None
            s["price_change_pct"] = None
            s["price_is_last_close"] = True
        elif session == "盘前":
            # Early pre-market (00:00–08:45): exchange has not reset yet; raw_last is latest final close.
            s["last_price"] = raw_last
            s["price_is_last_close"] = True
        else:
            s["price_is_last_close"] = False
    return stocks_data


def get_live_quotes() -> Dict[str, Any]:
    active_source = ""
    stocks_data: Optional[List[Dict[str, Any]]] = None

    if BREAKER.can_try():
        try:
            stocks_data = fetch_quotes_from_fuyao()
            BREAKER.record_success()
            active_source = "同花顺金融数据API (fuyao.aicubes.cn)"
        except urllib.error.HTTPError as e:
            BREAKER.record_failure(f"HTTP {e.code} ({e.reason})，已自动降级并每60秒重探")
        except Exception as e:
            BREAKER.record_failure(f"{type(e).__name__}: {str(e)[:80]}，已自动降级")

    if stocks_data is None:
        try:
            stocks_data = fetch_quotes_from_eastmoney()
            active_source = "东方财富实时行情 (Fuyao不可用时自动切换)"
        except Exception:
            stocks_data = fetch_quotes_from_tencent()
            active_source = "腾讯财经实时行情 (自动降级)"

    now = now_cn()
    session = market_session_label(now)
    stocks_data = apply_preopen_close_fallback(stocks_data, session)
    return {
        "ok": True,
        "active_source": active_source,
        "primary_api_status": BREAKER.status_dict(),
        "fetched_at": now.strftime("%Y-%m-%d %H:%M:%S"),
        "fetched_ts_ms": int(now.timestamp() * 1000),
        "market_session": session,
        "refresh_interval_sec": 30,
        "stocks": stocks_data,
    }


def parse_date_prefix(val: Any) -> Optional[str]:
    if not val:
        return None
    s = str(val).strip()
    if len(s) >= 10 and s[4] == "-" and s[7] == "-":
        return s[:10]
    return None


def fetch_eastmoney_dividend_rows(code: str) -> List[Dict[str, Any]]:
    params = urllib.parse.urlencode({
        "sortColumns": "REPORT_DATE",
        "sortTypes": "-1",
        "pageSize": "15",
        "pageNumber": "1",
        "reportName": "RPT_SHAREBONUS_DET",
        "columns": "SECURITY_CODE,SECURITY_NAME_ABBR,REPORT_DATE,IMPL_PLAN_PROFILE,PRETAX_BONUS_RMB,BONUS_RATIO,IT_RATIO,EX_DIVIDEND_DATE,EQUITY_RECORD_DATE,PLAN_NOTICE_DATE,ASSIGN_PROGRESS,BASIC_EPS",
        "filter": f'(SECURITY_CODE="{code}")',
    })
    url = f"https://datacenter-web.eastmoney.com/api/data/v1/get?{params}"
    data = fetch_json_resilient(url, headers={"Referer": "https://data.eastmoney.com/"}, timeout=10.0)
    return (data.get("result") or {}).get("data") or []


def fetch_fuyao_corporate_actions(thscode: str, date_from: str, date_to: str) -> List[Dict[str, Any]]:
    url = (
        f"{FUYAO_BASE_URL}/api/a-share/corporate-actions/adjustment-factors"
        f"?thscode={urllib.parse.quote(thscode)}&from={date_from}&to={date_to}"
    )
    res = http_get_json(url, headers={"X-api-key": FUYAO_API_KEY}, timeout=4.5)
    if res.get("code") != 0:
        raise RuntimeError(f"Fuyao corp actions code={res.get('code')}")
    return (res.get("data") or {}).get("item") or []


def fetch_eastmoney_net_profits(code: str) -> Dict[str, Any]:
    """
    Fetch historical earnings via Eastmoney RPT_LICO_FN_CPD and compute:
    - annual: last 3 completed fiscal years + latest YTD period (if newer year)
    - quarterly: latest 12 standalone quarters (derived from cumulative reports)
    - ttm_yi: sum of latest 4 standalone quarters (亿元)
    """
    params = urllib.parse.urlencode({
        "reportName": "RPT_LICO_FN_CPD",
        "columns": "SECURITY_CODE,SECURITY_NAME_ABBR,REPORTDATE,PARENT_NETPROFIT,SJLTZ",
        "pageNumber": "1",
        "pageSize": "18",
        "sortColumns": "REPORTDATE",
        "sortTypes": "-1",
        "filter": f'(SECURITY_CODE="{code}")',
    })
    url = f"https://datacenter-web.eastmoney.com/api/data/v1/get?{params}"
    data = fetch_json_resilient(url, headers={"Referer": "https://data.eastmoney.com/"}, timeout=10.0)
    raw_rows = (data.get("result") or {}).get("data") or []

    by_dt: Dict[str, Dict[str, Optional[float]]] = {}
    for r in raw_rows:
        dt = parse_date_prefix(r.get("REPORTDATE"))
        np_val = safe_float(r.get("PARENT_NETPROFIT"))
        if not dt or np_val is None:
            continue
        by_dt[dt] = {"profit": np_val, "yoy": safe_float(r.get("SJLTZ"))}

    if not by_dt:
        return {}

    sorted_dts = sorted(by_dt.keys())
    latest_dt = sorted_dts[-1]
    latest_yr = int(latest_dt[:4])
    latest_md = latest_dt[5:10]
    md_full_label = {"03-31": "一季", "06-30": "中报", "09-30": "三季", "12-31": "年报"}
    md_short_label = {"03-31": "一季", "06-30": "中报", "09-30": "前三季", "12-31": "年"}

    # Annual: last 3 completed 12-31 reports + latest YTD cumulative if newer year
    annual_dts = [d for d in sorted_dts if d.endswith("-12-31")][-3:]
    annual: List[Dict[str, Any]] = []
    for d in annual_dts:
        yr = d[:4]
        rec = by_dt[d]
        annual.append({
            "period": yr,
            "label": f"{yr[2:]}年",
            "report_date": d,
            "profit_yi": round(rec["profit"] / 1e8, 2),
            "yoy": round(rec["yoy"], 2) if rec["yoy"] is not None else None,
            "is_ytd": False,
        })
    if not latest_dt.endswith("-12-31") and (not annual_dts or latest_dt[:4] > annual_dts[-1][:4]):
        rec = by_dt[latest_dt]
        annual.append({
            "period": latest_dt,
            "label": f"{latest_dt[2:4]}{md_short_label.get(latest_md, latest_md)}",
            "report_date": latest_dt,
            "profit_yi": round(rec["profit"] / 1e8, 2),
            "yoy": round(rec["yoy"], 2) if rec["yoy"] is not None else None,
            "is_ytd": True,
        })

    # Standalone quarters derived from cumulative YTD reports
    q_specs = [(1, "03-31", None), (2, "06-30", "03-31"), (3, "09-30", "06-30"), (4, "12-31", "09-30")]
    raw_q_map: Dict[Tuple[int, int], Tuple[str, float]] = {}
    years_present = sorted({int(d[:4]) for d in sorted_dts})
    for yr in years_present:
        for qn, md, prev_md in q_specs:
            cur_dt = f"{yr}-{md}"
            if cur_dt not in by_dt:
                continue
            if prev_md is None:
                val = by_dt[cur_dt]["profit"]
            else:
                prev_dt = f"{yr}-{prev_md}"
                if prev_dt not in by_dt:
                    continue
                val = by_dt[cur_dt]["profit"] - by_dt[prev_dt]["profit"]
            raw_q_map[(yr, qn)] = (cur_dt, val)

    q_keys = sorted(raw_q_map.keys())[-12:]
    quarterly: List[Dict[str, Any]] = []
    for yr, qn in q_keys:
        dt, val = raw_q_map[(yr, qn)]
        prev_yr_entry = raw_q_map.get((yr - 1, qn))
        yoy = None
        if prev_yr_entry and abs(prev_yr_entry[1]) > 1e-6:
            yoy = round((val - prev_yr_entry[1]) / abs(prev_yr_entry[1]) * 100.0, 2)
        quarterly.append({
            "period": f"{yr}Q{qn}",
            "label": f"{str(yr)[2:]}Q{qn}",
            "report_date": dt,
            "profit_yi": round(val / 1e8, 2),
            "yoy": yoy,
        })

    ttm_yi = None
    if len(quarterly) >= 4:
        ttm_yi = round(sum(q["profit_yi"] for q in quarterly[-4:]), 2)

    latest_rec = by_dt[latest_dt]
    return {
        "latest_report_date": latest_dt,
        "latest_report_label": f"{latest_yr}{md_full_label.get(latest_md, latest_md)}",
        "latest_ytd_yi": round(latest_rec["profit"] / 1e8, 2),
        "latest_ytd_yoy": round(latest_rec["yoy"], 2) if latest_rec["yoy"] is not None else None,
        "ttm_yi": ttm_yi,
        "annual": annual,
        "quarterly": quarterly,
    }


def _process_single_stock_dividends(
    meta: Dict[str, str],
    three_years_ago: str,
    one_year_ago: str,
    commitments: Dict[str, Any],
    fuyao_ca_map: Dict[str, List[Dict[str, Any]]],
    fuyao_ca_used: bool,
) -> Dict[str, Any]:
    code = meta["code"]
    thscode = meta["thscode"]
    raw_rows = fetch_eastmoney_dividend_rows(code)

    events: List[Dict[str, Any]] = []
    for r in raw_rows:
        report_date = parse_date_prefix(r.get("REPORT_DATE"))
        notice_date = parse_date_prefix(r.get("PLAN_NOTICE_DATE"))
        record_date = parse_date_prefix(r.get("EQUITY_RECORD_DATE"))
        ex_date = parse_date_prefix(r.get("EX_DIVIDEND_DATE"))
        progress = str(r.get("ASSIGN_PROGRESS") or "").strip()
        impl_plan = str(r.get("IMPL_PLAN_PROFILE") or "").strip()
        pretax_per10 = safe_float(r.get("PRETAX_BONUS_RMB"))
        bonus_per10 = safe_float(r.get("BONUS_RATIO"))
        transfer_per10 = safe_float(r.get("IT_RATIO"))
        eps = safe_float(r.get("BASIC_EPS"))

        in_window = False
        if ex_date and ex_date >= three_years_ago:
            in_window = True
        elif not ex_date and report_date and report_date >= "2024-01-01":
            in_window = True
        elif report_date and report_date >= "2023-12-31" and (ex_date is None or ex_date >= three_years_ago):
            in_window = True

        if not in_window:
            continue

        is_implemented = (progress == "实施分配") and (pretax_per10 is not None)
        dps = round(pretax_per10 / 10.0, 6) if (is_implemented and pretax_per10 is not None) else 0.0
        status_badge = progress or "未知"
        note = ""

        # Reconcile known 2026-06-30 pre-disclosure rows to prevent double-counting or stale outcomes
        if thscode == "601899.SH" and report_date == "2026-06-30" and progress == "预披露":
            is_implemented = False
            dps = 0.0
            status_badge = "预披露(已超额兑现)"
            note = "2026-03-21 预告中期每10股不少于3.80元；实际已按2026一季报基准每10股派4.20元于2026-08-21实施完毕，此处不重复计入总额。"
        elif thscode == "000895.SZ" and report_date == "2026-06-30" and progress == "预披露":
            is_implemented = False
            dps = 0.0
            status_badge = "中期不分配"
            impl_plan = "2026年半年度不派发现金红利、不送股、不转增（半年报决议）"
            note = "2026-03-25 曾授权中期分红上限；2026-08-29 半年报因低猪价淡储冻品阶段性占压资金，正式决定2026中期不派息。"

        ex_year = ex_date[:4] if ex_date else (report_date[:4] if report_date else "")
        events.append({
            "thscode": thscode,
            "code": code,
            "name": meta["name"],
            "report_date": report_date,
            "impl_plan": impl_plan,
            "pretax_per10": pretax_per10,
            "dps": dps,
            "bonus_per10": bonus_per10,
            "transfer_per10": transfer_per10,
            "notice_date": notice_date,
            "record_date": record_date,
            "ex_date": ex_date,
            "ex_year": ex_year,
            "progress": progress,
            "status_badge": status_badge,
            "is_implemented": is_implemented,
            "eps": eps,
            "note": note,
        })

    events.sort(key=lambda x: (x["ex_date"] or "9999-99-99", x["report_date"] or ""), reverse=True)

    impl_events = [e for e in events if e["is_implemented"] and e["dps"] > 0]
    ttm_dps = round(sum(e["dps"] for e in impl_events if e["ex_date"] and e["ex_date"] >= one_year_ago), 6)
    fy2025_dps = round(sum(e["dps"] for e in impl_events if e["report_date"] and e["report_date"].startswith("2025-")), 6)
    three_year_total_dps = round(sum(e["dps"] for e in impl_events), 6)

    yearly_totals: Dict[str, float] = {"2024": 0.0, "2025": 0.0, "2026": 0.0}
    for e in impl_events:
        y = e["ex_year"]
        if y in yearly_totals:
            yearly_totals[y] = round(yearly_totals[y] + e["dps"], 6)

    try:
        net_profits = fetch_eastmoney_net_profits(code)
    except Exception:
        net_profits = {}

    return {
        "thscode": thscode,
        "code": code,
        "name": meta["name"],
        "industry": meta["industry"],
        "ttm_dps": ttm_dps,
        "fy2025_dps": fy2025_dps,
        "three_year_total_dps": three_year_total_dps,
        "three_year_count": len(impl_events),
        "latest_ex_date": impl_events[0]["ex_date"] if impl_events else None,
        "latest_impl_plan": impl_events[0]["impl_plan"] if impl_events else None,
        "yearly_totals": yearly_totals,
        "fuyao_event_count": len(fuyao_ca_map.get(thscode, [])) if fuyao_ca_used else None,
        "net_profits": net_profits,
        "events": events,
        "commitment": commitments.get(thscode, {}),
    }


def build_dividends_payload() -> Dict[str, Any]:
    now = now_cn()
    today_str = now.strftime("%Y-%m-%d")
    three_years_ago = (now - timedelta(days=365 * 3 + 1)).strftime("%Y-%m-%d")
    one_year_ago = (now - timedelta(days=365)).strftime("%Y-%m-%d")

    commitments = load_commitments()
    fuyao_ca_used = False
    fuyao_ca_map: Dict[str, List[Dict[str, Any]]] = {}
    if BREAKER.can_try():
        try:
            for s in STOCKS:
                fuyao_ca_map[s["thscode"]] = fetch_fuyao_corporate_actions(s["thscode"], three_years_ago, today_str)
            fuyao_ca_used = True
        except Exception:
            fuyao_ca_used = False

    per_stock: Dict[str, Any] = {}
    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = {
            pool.submit(
                _process_single_stock_dividends,
                meta,
                three_years_ago,
                one_year_ago,
                commitments,
                fuyao_ca_map,
                fuyao_ca_used,
            ): meta["thscode"]
            for meta in STOCKS
        }
        for fut, ths in futures.items():
            per_stock[ths] = fut.result()

    ordered = {s["thscode"]: per_stock[s["thscode"]] for s in STOCKS}
    return {
        "ok": True,
        "window_from": three_years_ago,
        "window_to": today_str,
        "ttm_from": one_year_ago,
        "fetched_at": now.strftime("%Y-%m-%d %H:%M:%S"),
        "dividend_source": "同花顺金融数据API + 东方财富分红数据库 + 交易所官方公告" if fuyao_ca_used else "东方财富分红数据库 (RPT_SHAREBONUS_DET) + 交易所官方公告",
        "stocks": ordered,
    }


class DividendCache:
    def __init__(self, ttl_sec: int = DIVIDEND_CACHE_TTL_SEC) -> None:
        self._lock = threading.Lock()
        self._ttl = ttl_sec
        self._ts = 0.0
        self._data: Optional[Dict[str, Any]] = None

    def get(self, force_refresh: bool = False) -> Dict[str, Any]:
        with self._lock:
            if not force_refresh and self._data is not None and (time.time() - self._ts < self._ttl):
                return self._data
        fresh = build_dividends_payload()
        with self._lock:
            self._data = fresh
            self._ts = time.time()
        return fresh


DIV_CACHE = DividendCache()


def classify_notice(title: str) -> Tuple[str, str]:
    if any(k in title for k in COMMITMENT_KEYWORDS):
        return "notice_commitment", "承诺规划"
    if any(k in title for k in DIVIDEND_KEYWORDS):
        return "notice_dividend", "分红公告"
    return "notice_charter", "公司章程"


def fetch_stock_recent_notices(meta: Dict[str, str]) -> List[Dict[str, str]]:
    """Fetch recent dividend/commitment/charter notices for one stock."""
    code = meta["code"]
    thscode = meta["thscode"]

    # Prefer Fuyao news notice API when primary API is healthy
    if BREAKER.can_try():
        try:
            url = f"{FUYAO_BASE_URL}/api/news/notice/list?thscode={urllib.parse.quote(thscode)}&ctime=0&limit=25&classify=all"
            res = http_get_json(url, headers={"X-api-key": FUYAO_API_KEY}, timeout=4.5)
            if res.get("code") == 0:
                items = (res.get("data") or {}).get("items") or []
                out = []
                for it in items:
                    title = str(it.get("title") or "").strip()
                    if is_relevant_notice(title):
                        cat, cat_label = classify_notice(title)
                        out.append({
                            "id": f"fuyao_{it.get('seq')}",
                            "art_code": str(it.get("seq") or ""),
                            "thscode": thscode,
                            "code": code,
                            "name": meta["name"],
                            "title": title,
                            "date": str(it.get("date") or "")[:10],
                            "url": str(it.get("pc_url") or ""),
                            "category": cat,
                            "category_label": cat_label,
                            "source": "同花顺金融数据API",
                        })
                return out
        except Exception:
            pass

    params = urllib.parse.urlencode({
        "sr": "-1",
        "page_size": "25",
        "page_index": "1",
        "ann_type": "A",
        "client_source": "web",
        "stock_list": code,
        "f_node": "0",
        "s_node": "0",
    })
    url = f"https://np-anotice-stock.eastmoney.com/api/security/ann?{params}"
    data = fetch_json_resilient(url, headers={"Referer": "https://data.eastmoney.com/"}, timeout=10.0)
    raw_items = (data.get("data") or {}).get("list") or []
    out = []
    for it in raw_items:
        title = str(it.get("title") or "").strip()
        art_code = str(it.get("art_code") or "").strip()
        dt = str(it.get("notice_date") or "")[:10]
        if not title or not art_code:
            continue
        if is_relevant_notice(title):
            cat, cat_label = classify_notice(title)
            out.append({
                "id": art_code,
                "art_code": art_code,
                "thscode": thscode,
                "code": code,
                "name": meta["name"],
                "title": title,
                "date": dt,
                "url": f"https://data.eastmoney.com/notices/detail/{code}/{art_code}.html",
                "category": cat,
                "category_label": cat_label,
                "source": "东方财富官方公告",
            })
    return out


class UpdateDiscoveryMonitor:
    """
    Persistent non-price change & discovery engine for dividends,
    corporate actions, and dividend/commitment announcements.
    """

    def __init__(self, state_path: Path = MONITOR_STATE_PATH) -> None:
        self._lock = threading.Lock()
        self._state_path = state_path
        self._last_check_ts = 0.0
        self._cached_payload: Optional[Dict[str, Any]] = None

    def _load_state(self) -> Dict[str, Any]:
        if self._state_path.exists():
            try:
                return json.loads(self._state_path.read_text(encoding="utf-8"))
            except Exception:
                pass
        return {
            "initialized": False,
            "last_checked_at": None,
            "known_dividends": {},
            "known_notices": {},
            "live_diffs": [],
        }

    def _save_state(self, state: Dict[str, Any]) -> None:
        self._state_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self._state_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.replace(self._state_path)

    @staticmethod
    def _div_fingerprint(ev: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "progress": ev.get("progress") or "",
            "status_badge": ev.get("status_badge") or "",
            "impl_plan": ev.get("impl_plan") or "",
            "pretax_per10": ev.get("pretax_per10"),
            "notice_date": ev.get("notice_date") or "",
            "record_date": ev.get("record_date") or "",
            "ex_date": ev.get("ex_date") or "",
            "is_implemented": bool(ev.get("is_implemented")),
        }

    def run_check(self, force_refresh: bool = False) -> Dict[str, Any]:
        with self._lock:
            if not force_refresh and self._cached_payload is not None and (time.time() - self._last_check_ts < UPDATES_CACHE_TTL_SEC):
                return self._cached_payload

        divs = DIV_CACHE.get(force_refresh=force_refresh)
        notices_by_stock: Dict[str, List[Dict[str, str]]] = {}
        with ThreadPoolExecutor(max_workers=4) as pool:
            futures = {pool.submit(fetch_stock_recent_notices, meta): meta["thscode"] for meta in STOCKS}
            for fut, ths in futures.items():
                try:
                    notices_by_stock[ths] = fut.result()
                except Exception:
                    notices_by_stock[ths] = []

        now = now_cn()
        now_str = now.strftime("%Y-%m-%d %H:%M:%S")
        recent_cutoff = (now - timedelta(days=RECENT_WINDOW_DAYS)).strftime("%Y-%m-%d")

        with self._lock:
            state = self._load_state()
            known_divs: Dict[str, Any] = state.setdefault("known_dividends", {})
            known_notices: Dict[str, Any] = state.setdefault("known_notices", {})
            live_diffs: List[Dict[str, Any]] = state.setdefault("live_diffs", [])
            is_initial = not bool(state.get("initialized"))

            new_diffs_this_scan: List[Dict[str, Any]] = []

            # 1. Diff dividend events across all tracked stocks
            for meta in STOCKS:
                ths = meta["thscode"]
                s_div = divs["stocks"].get(ths, {})
                for ev in s_div.get("events", []):
                    key = f"{ths}::{ev.get('report_date') or 'unknown'}"
                    fp = self._div_fingerprint(ev)
                    old_fp = known_divs.get(key)
                    if old_fp is None:
                        known_divs[key] = fp
                        if not is_initial:
                            diff_id = f"div_new::{key}::{int(now.timestamp())}"
                            new_diffs_this_scan.append({
                                "id": diff_id,
                                "discovery_type": "live_diff",
                                "category": "dividend_new",
                                "category_label": "新增分红方案",
                                "thscode": ths,
                                "code": meta["code"],
                                "name": meta["name"],
                                "date": ev.get("ex_date") or ev.get("notice_date") or ev.get("report_date") or now.strftime("%Y-%m-%d"),
                                "detected_at": now_str,
                                "title": f"新发现 {ev.get('report_date')} 分红记录：{ev.get('impl_plan')}",
                                "summary": f"状态: {ev.get('status_badge')} · 除权日: {ev.get('ex_date') or '待定'} · 公告日: {ev.get('notice_date') or '--'}",
                                "url": "",
                                "severity": "high",
                                "read": False,
                            })
                    elif old_fp != fp:
                        changes = []
                        if old_fp.get("status_badge") != fp.get("status_badge"):
                            changes.append(f"进度 {old_fp.get('status_badge') or '无'} → {fp.get('status_badge')}")
                        if old_fp.get("ex_date") != fp.get("ex_date"):
                            changes.append(f"除权日 {old_fp.get('ex_date') or '待定'} → {fp.get('ex_date') or '待定'}")
                        if old_fp.get("record_date") != fp.get("record_date"):
                            changes.append(f"登记日 {old_fp.get('record_date') or '待定'} → {fp.get('record_date') or '待定'}")
                        if old_fp.get("impl_plan") != fp.get("impl_plan"):
                            changes.append(f"方案更新为 {fp.get('impl_plan')}")
                        known_divs[key] = fp
                        if changes and not is_initial:
                            diff_id = f"div_chg::{key}::{int(now.timestamp())}"
                            new_diffs_this_scan.append({
                                "id": diff_id,
                                "discovery_type": "live_diff",
                                "category": "dividend_changed",
                                "category_label": "派息进度变更",
                                "thscode": ths,
                                "code": meta["code"],
                                "name": meta["name"],
                                "date": ev.get("ex_date") or ev.get("notice_date") or now.strftime("%Y-%m-%d"),
                                "detected_at": now_str,
                                "title": f"{ev.get('report_date')} 派息事件更新：{'；'.join(changes)}",
                                "summary": f"当前方案: {ev.get('impl_plan')}（{ev.get('status_badge')}）",
                                "url": "",
                                "severity": "high",
                                "read": False,
                            })

            # 2. Diff official announcements across all tracked stocks
            for meta in STOCKS:
                ths = meta["thscode"]
                for nt in notices_by_stock.get(ths, []):
                    art_key = nt["id"]
                    if art_key not in known_notices:
                        known_notices[art_key] = {
                            "thscode": ths,
                            "title": nt["title"],
                            "date": nt["date"],
                            "url": nt["url"],
                            "category": nt["category"],
                            "first_seen": now_str,
                        }
                        if not is_initial:
                            sev = "high" if nt["category"] in ("notice_commitment", "notice_dividend") else "info"
                            new_diffs_this_scan.append({
                                "id": f"notice::{art_key}",
                                "discovery_type": "live_diff",
                                "category": nt["category"],
                                "category_label": nt["category_label"],
                                "thscode": ths,
                                "code": meta["code"],
                                "name": meta["name"],
                                "date": nt["date"],
                                "detected_at": now_str,
                                "title": nt["title"],
                                "summary": f"自动巡检发现新公告（{nt['source']}）",
                                "url": nt["url"],
                                "severity": sev,
                                "read": False,
                            })

            if new_diffs_this_scan:
                existing_ids = {x["id"] for x in live_diffs}
                for item in new_diffs_this_scan:
                    if item["id"] not in existing_ids:
                        live_diffs.insert(0, item)
                state["live_diffs"] = live_diffs[:100]

            state["initialized"] = True
            state["last_checked_at"] = now_str
            self._save_state(state)

            # Build unified feed: live diffs first, then recent 60-day notices & ex-dividend events
            live_notice_ids = {x["id"].replace("notice::", "") for x in state["live_diffs"] if x["id"].startswith("notice::")}
            recent_items: List[Dict[str, Any]] = []

            for meta in STOCKS:
                ths = meta["thscode"]
                s_div = divs["stocks"].get(ths, {})
                for ev in s_div.get("events", []):
                    ev_dt = ev.get("ex_date") or ev.get("notice_date") or ""
                    if ev.get("is_implemented") and ev_dt >= recent_cutoff:
                        recent_items.append({
                            "id": f"recent_ex::{ths}::{ev.get('report_date')}",
                            "discovery_type": "recent_60d",
                            "category": "dividend_recent",
                            "category_label": "近期派息除权",
                            "thscode": ths,
                            "code": meta["code"],
                            "name": meta["name"],
                            "date": ev_dt,
                            "detected_at": now_str,
                            "title": f"{ev.get('report_date')} 利润分配实施：{ev.get('impl_plan')}",
                            "summary": f"股权登记日 {ev.get('record_date') or '--'} · 除权除息日 {ev.get('ex_date') or '--'} · 每股派 {ev.get('dps')} 元",
                            "url": "",
                            "severity": "info",
                            "read": True,
                        })

                for nt in notices_by_stock.get(ths, []):
                    if nt["date"] >= recent_cutoff and nt["id"] not in live_notice_ids:
                        recent_items.append({
                            "id": f"recent_notice::{nt['id']}",
                            "discovery_type": "recent_60d",
                            "category": nt["category"],
                            "category_label": nt["category_label"],
                            "thscode": ths,
                            "code": meta["code"],
                            "name": meta["name"],
                            "date": nt["date"],
                            "detected_at": now_str,
                            "title": nt["title"],
                            "summary": f"近60日相关公告（{nt['source']}）",
                            "url": nt["url"],
                            "severity": "info",
                            "read": True,
                        })

            recent_items.sort(key=lambda x: x.get("date") or "", reverse=True)
            all_items = list(state["live_diffs"]) + recent_items

            unread_count = sum(1 for x in state["live_diffs"] if not x.get("read"))
            per_stock_unread: Dict[str, int] = {s["thscode"]: 0 for s in STOCKS}
            for x in state["live_diffs"]:
                if not x.get("read") and x.get("thscode") in per_stock_unread:
                    per_stock_unread[x["thscode"]] += 1

            dynamic_notices_by_stock: Dict[str, List[Dict[str, Any]]] = {}
            for meta in STOCKS:
                ths = meta["thscode"]
                dynamic_notices_by_stock[ths] = [
                    {
                        "title": nt["title"],
                        "date": nt["date"],
                        "url": nt["url"],
                        "tag": nt["category_label"],
                        "art_code": nt["art_code"],
                        "is_live_new": nt["id"] in live_notice_ids,
                    }
                    for nt in notices_by_stock.get(ths, [])[:6]
                ]

            payload = {
                "ok": True,
                "checked_at": now_str,
                "recent_cutoff": recent_cutoff,
                "next_auto_check_sec": UPDATES_CACHE_TTL_SEC,
                "stocks_scanned": len(STOCKS),
                "unread_count": unread_count,
                "live_diff_count": len(state["live_diffs"]),
                "recent_count": len(recent_items),
                "total_count": len(all_items),
                "new_in_this_scan": len(new_diffs_this_scan),
                "per_stock_unread": per_stock_unread,
                "items": all_items[:60],
                "dynamic_notices_by_stock": dynamic_notices_by_stock,
            }
            self._cached_payload = payload
            self._last_check_ts = time.time()
            return payload

    def acknowledge(self, ids: Optional[List[str]] = None, mark_all: bool = False) -> Dict[str, Any]:
        with self._lock:
            state = self._load_state()
            id_set = set(ids or [])
            for item in state.get("live_diffs", []):
                if mark_all or item.get("id") in id_set:
                    item["read"] = True
            self._save_state(state)
            unread = sum(1 for x in state.get("live_diffs", []) if not x.get("read"))
            if self._cached_payload is not None:
                for item in self._cached_payload.get("items", []):
                    if item.get("discovery_type") == "live_diff" and (mark_all or item.get("id") in id_set):
                        item["read"] = True
                self._cached_payload["unread_count"] = unread
                per_stock = {s["thscode"]: 0 for s in STOCKS}
                for x in state.get("live_diffs", []):
                    if not x.get("read") and x.get("thscode") in per_stock:
                        per_stock[x["thscode"]] += 1
                self._cached_payload["per_stock_unread"] = per_stock
            return {"ok": True, "unread_count": unread}


UPDATE_MONITOR = UpdateDiscoveryMonitor()


def start_background_monitor() -> None:
    def _worker() -> None:
        while True:
            time.sleep(BG_SCAN_INTERVAL_SEC)
            try:
                UPDATE_MONITOR.run_check(force_refresh=True)
            except Exception as e:
                sys.stderr.write(f"[{now_cn().strftime('%H:%M:%S')}] Background update scan error: {e}\n")

    t = threading.Thread(target=_worker, name="DividendUpdateMonitor", daemon=True)
    t.start()


def inject_snapshot_into_html(html_text: str, payload: Dict[str, Any]) -> str:
    compact = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).replace("</", "<\\/")
    replacement = f"{SNAPSHOT_START_MARKER}{compact}{SNAPSHOT_END_MARKER}"
    pattern = re.compile(
        re.escape(SNAPSHOT_START_MARKER) + r".*?" + re.escape(SNAPSHOT_END_MARKER),
        re.DOTALL,
    )
    if pattern.search(html_text):
        return pattern.sub(lambda _: replacement, html_text, count=1)
    if "__EMBEDDED_SNAPSHOT_JSON__" in html_text:
        return html_text.replace("__EMBEDDED_SNAPSHOT_JSON__", replacement, 1)
    raise RuntimeError("index.html missing snapshot marker")


def normalize_portfolio(raw: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    src = raw if isinstance(raw, dict) else {}
    raw_shares = src.get("shares") if isinstance(src.get("shares"), dict) else {}
    ordered_shares: Dict[str, int] = {}
    for meta in STOCKS:
        ths = meta["thscode"]
        val = raw_shares.get(ths, 0)
        try:
            n = max(0, int(float(val or 0)))
        except (TypeError, ValueError):
            n = 0
        ordered_shares[ths] = n

    raw_custom = src.get("custom2027Dps") if isinstance(src.get("custom2027Dps"), dict) else {}
    clean_custom: Dict[str, float] = {}
    for meta in STOCKS:
        ths = meta["thscode"]
        if ths in raw_custom and raw_custom[ths] not in (None, ""):
            try:
                f = float(raw_custom[ths])
                if f >= 0:
                    clean_custom[ths] = round(f, 6)
            except (TypeError, ValueError):
                pass

    model2027 = str(src.get("model2027") or "baseline")
    if model2027 not in ("baseline", "avg3y", "growth5"):
        model2027 = "baseline"

    tax_mode = str(src.get("taxMode") or "pretax")
    if tax_mode not in ("pretax", "tax10", "tax20"):
        tax_mode = "pretax"

    updated_at = str(src.get("updated_at") or "").strip() or None
    return {
        "updated_at": updated_at,
        "model2027": model2027,
        "taxMode": tax_mode,
        "shares": ordered_shares,
        "custom2027Dps": clean_custom,
    }


def load_portfolio() -> Dict[str, Any]:
    with PORTFOLIO_LOCK:
        if PORTFOLIO_PATH.exists():
            try:
                return normalize_portfolio(json.loads(PORTFOLIO_PATH.read_text(encoding="utf-8")))
            except Exception:
                pass
        return normalize_portfolio({})


def save_portfolio(raw: Dict[str, Any]) -> Dict[str, Any]:
    normalized = normalize_portfolio(raw)
    normalized["updated_at"] = now_cn().strftime("%Y-%m-%d %H:%M:%S")
    with PORTFOLIO_LOCK:
        PORTFOLIO_PATH.parent.mkdir(parents=True, exist_ok=True)
        tmp = PORTFOLIO_PATH.with_suffix(".tmp")
        tmp.write_text(json.dumps(normalized, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        tmp.replace(PORTFOLIO_PATH)
    return {"ok": True, "portfolio": normalized}


def sync_portfolio_to_github() -> Dict[str, Any]:
    with PORTFOLIO_LOCK:
        def _git(*args: str) -> subprocess.CompletedProcess[str]:
            return subprocess.run(
                ["git", *args],
                cwd=str(BASE_DIR),
                capture_output=True,
                text=True,
                timeout=30,
            )

        status = _git("status", "--porcelain", "--", "data/portfolio.json")
        if status.returncode != 0:
            raise RuntimeError(status.stderr.strip() or "git status failed")
        if not status.stdout.strip():
            return {
                "ok": True,
                "pushed": False,
                "message": "仓库中的 data/portfolio.json 已是最新，无需重复推送",
            }

        add_res = _git("add", "--", "data/portfolio.json")
        if add_res.returncode != 0:
            raise RuntimeError(add_res.stderr.strip() or "git add failed")

        commit_res = _git("commit", "--only", "data/portfolio.json", "-m", "chore: update portfolio holdings")
        if commit_res.returncode != 0:
            raise RuntimeError((commit_res.stderr or commit_res.stdout).strip() or "git commit failed")

        rebase_res = _git("pull", "--rebase", "origin", "main")
        if rebase_res.returncode != 0:
            _git("rebase", "--abort")
            raise RuntimeError((rebase_res.stderr or rebase_res.stdout).strip() or "git pull --rebase failed")

        push_res = _git("push", "origin", "main")
        if push_res.returncode != 0:
            raise RuntimeError((push_res.stderr or push_res.stdout).strip() or "git push failed")

        sha_res = _git("rev-parse", "--short", "HEAD")
        short_sha = sha_res.stdout.strip() if sha_res.returncode == 0 else ""
        return {
            "ok": True,
            "pushed": True,
            "commit": short_sha,
            "message": f"持仓已提交并推送到 GitHub（{short_sha}），Pages 约 1 分钟内自动更新",
        }


class AppHandler(BaseHTTPRequestHandler):
    server_version = "AShareDividendMonitor/2.0"

    def log_message(self, format: str, *args: Any) -> None:
        sys.stderr.write(f"[{now_cn().strftime('%H:%M:%S')}] {self.address_string()} - {format % args}\n")

    def _send_json(self, payload: Any, status: int = 200) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_file(self, path: Path, content_type: str) -> None:
        if not path.exists() or not path.is_file():
            self.send_error(HTTPStatus.NOT_FOUND, "Not Found")
            return
        data = path.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        qs = urllib.parse.parse_qs(parsed.query)

        if path in ("/", "/index.html"):
            self._send_file(INDEX_PATH, "text/html; charset=utf-8")
            return
        if path == "/data/snapshot_fallback.json":
            self._send_file(SNAPSHOT_PATH, "application/json; charset=utf-8")
            return
        if path == "/data/portfolio.json":
            if not PORTFOLIO_PATH.exists():
                self._send_json(load_portfolio())
                return
            data = PORTFOLIO_PATH.read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            return
        if path == "/api/portfolio":
            self._send_json({"ok": True, "portfolio": load_portfolio()})
            return
        if path == "/api/health":
            self._send_json({
                "ok": True,
                "time": now_cn().strftime("%Y-%m-%d %H:%M:%S"),
                "primary_api_status": BREAKER.status_dict(),
                "stocks_count": len(STOCKS),
            })
            return
        if path == "/api/quotes":
            try:
                self._send_json(get_live_quotes())
            except Exception as e:
                self._send_json({"ok": False, "error": str(e)}, status=502)
            return
        if path == "/api/dividends":
            try:
                force = qs.get("refresh", ["0"])[0] == "1"
                self._send_json(DIV_CACHE.get(force_refresh=force))
            except Exception as e:
                self._send_json({"ok": False, "error": str(e)}, status=502)
            return
        if path == "/api/updates":
            try:
                force = qs.get("refresh", ["0"])[0] == "1"
                self._send_json(UPDATE_MONITOR.run_check(force_refresh=force))
            except Exception as e:
                self._send_json({"ok": False, "error": str(e)}, status=502)
            return

        self.send_error(HTTPStatus.NOT_FOUND, "Not Found")

    def do_POST(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/api/portfolio":
            try:
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length) if length > 0 else b"{}"
                body = json.loads(raw.decode("utf-8"))
                self._send_json(save_portfolio(body))
            except Exception as e:
                self._send_json({"ok": False, "error": str(e)}, status=400)
            return
        if parsed.path == "/api/portfolio/sync-github":
            try:
                self._send_json(sync_portfolio_to_github())
            except Exception as e:
                self._send_json({"ok": False, "error": str(e)}, status=500)
            return
        if parsed.path == "/api/updates/ack":
            try:
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length) if length > 0 else b"{}"
                body = json.loads(raw.decode("utf-8"))
                res = UPDATE_MONITOR.acknowledge(
                    ids=body.get("ids"),
                    mark_all=bool(body.get("all", False)),
                )
                self._send_json(res)
            except Exception as e:
                self._send_json({"ok": False, "error": str(e)}, status=400)
            return
        self.send_error(HTTPStatus.NOT_FOUND, "Not Found")


class ReusableThreadingHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


def generate_snapshot() -> None:
    quotes = get_live_quotes()
    divs = build_dividends_payload()
    updates = UPDATE_MONITOR.run_check(force_refresh=True)
    snapshot = {
        "quotes": quotes,
        "dividends": divs,
        "updates": updates,
    }
    raw_json = json.dumps(snapshot, ensure_ascii=False, indent=2)
    assert "sk-fuyao-" not in raw_json, "API key leaked in snapshot!"
    SNAPSHOT_PATH.write_text(raw_json, encoding="utf-8")

    if INDEX_PATH.exists():
        html_text = INDEX_PATH.read_text(encoding="utf-8")
        if SNAPSHOT_START_MARKER in html_text or "__EMBEDDED_SNAPSHOT_JSON__" in html_text:
            updated_html = inject_snapshot_into_html(html_text, snapshot)
            assert "sk-fuyao-" not in updated_html, "API key leaked in HTML!"
            INDEX_PATH.write_text(updated_html, encoding="utf-8")
            print(f"Updated {INDEX_PATH.name} ({len(updated_html)} bytes)")

    print(
        f"Snapshot written to {SNAPSHOT_PATH} "
        f"({len(quotes['stocks'])} quotes, {len(divs['stocks'])} dividend profiles, {updates['total_count']} updates)"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="A-Share Real-Time Quote & Dividend Monitor Server")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--snapshot", action="store_true", help="Generate snapshot and update index.html")
    args = parser.parse_args()

    if args.snapshot:
        generate_snapshot()
        return

    # Warm initial dividend & update state once on startup
    try:
        UPDATE_MONITOR.run_check(force_refresh=True)
    except Exception as e:
        sys.stderr.write(f"Initial update warmup warning: {e}\n")

    start_background_monitor()
    server = ReusableThreadingHTTPServer((args.host, args.port), AppHandler)
    print(f"A-Share Dividend Monitor listening on http://{args.host}:{args.port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down...")
        server.server_close()


if __name__ == "__main__":
    main()
