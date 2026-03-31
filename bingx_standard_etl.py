#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
BingX 標準合約交易紀錄（Standard Futures + MySQL）— 強化優化版（含 FAST_SEEK 與空窗快轉）
- 直連 BingX Standard Futures API（非 CCXT）
- 自動建表（讀取同目錄 schema.sql）
- 依 symbol 維護游標（etl_state），滑動視窗增量（預設窗寬 7 天；上限 7）
- 防呆：未來游標回退、空窗/亂序安全推進
- HTTP：429 退避（含抖動）、5xx 漸進重試、JSON 保護、簽章封裝、連線重用
- 支援 START_TS_MS 指定掃描起點；預設回補 365 天（FAST_SEEK 會自動從「最新單時間 - EARLIEST_DAYS」起跑）
- 同步 allOrders（歷史/已結單）＋ openOrders（以 allOrders + 狀態過濾模擬，含去重）
- 結尾可回刷「近 N 天」修正狀態（NEW→FILLED 等）
- 批次 executemany upsert（orders / positions / symbols），降低 DB 往返
- LOG_LEVEL / LOG_JSON / DRY_RUN / USE_OPEN_ORDERS / OPEN_LOOKBACK_DAYS / EMPTY_SKIP_THRESHOLD 可調
"""

from __future__ import annotations

import os
import time
import hmac
import json
import math
import random
import hashlib
import logging
import atexit
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any, Dict, Callable, Iterable, Mapping, Optional, List, Tuple
from urllib.parse import urlencode
from pathlib import Path
from contextlib import contextmanager

import requests
import pymysql
from dotenv import load_dotenv
from pymysql.cursors import DictCursor
from pymysql.err import OperationalError
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# ---------- 讀取 .env ----------
load_dotenv(dotenv_path=Path(__file__).resolve().parent / ".env")

# ---------- 日誌 ----------
def _setup_logger() -> logging.Logger:
    level = os.getenv("LOG_LEVEL", "INFO").upper()
    json_mode = os.getenv("LOG_JSON", "0").lower() in {"1", "true", "yes"}
    logger = logging.getLogger("bingx_std_sync")
    logger.setLevel(getattr(logging, level, logging.INFO))
    if not logger.handlers:
        h = logging.StreamHandler()
        if json_mode:
            class _JsonFormatter(logging.Formatter):
                def format(self, record: logging.LogRecord) -> str:
                    payload = {
                        "level": record.levelname,
                        "msg": record.getMessage(),
                        "name": record.name,
                        "time_ms": int(time.time() * 1000),
                    }
                    if record.exc_info:
                        payload["exc_info"] = self.formatException(record.exc_info)
                    return json.dumps(payload, ensure_ascii=False)
            h.setFormatter(_JsonFormatter())
        else:
            h.setFormatter(logging.Formatter("[%(levelname)s] %(message)s"))
        logger.addHandler(h)
    return logger

log = _setup_logger()

# ---------- 設定 ----------
def _env_str(key: str) -> str:
    v = os.getenv(key)
    if not v:
        raise SystemExit(f"[ERROR] 缺少環境變數 {key}")
    return v

def _env_bool(key: str, default: bool) -> bool:
    v = os.getenv(key)
    if v is None:
        return default
    return v.lower() in {"1", "true", "yes", "y", "on"}

@dataclass(frozen=True)
class Config:
    EXCHANGE_CODE: str
    ACCOUNT_LABEL: str
    API_BASE: str
    BINGX_API_KEY: str
    BINGX_SECRET: bytes

    MYSQL_HOST: str
    MYSQL_USER: str
    MYSQL_PWD:  str
    MYSQL_DB:   str
    MYSQL_PORT: int
    AUTOCOMMIT: bool

    ORDER_LOOKBACK_DAYS: int  # 1..7
    EARLIEST_DAYS: int
    RECV_WINDOW_MS: int
    HTTP_TIMEOUT_S: int
    RESCAN_TAIL_DAYS: int
    START_TS_MS: Optional[int]
    STD_SYMBOLS: List[str]
    BULK_SIZE: int
    DRY_RUN: bool

    USE_OPEN_ORDERS: bool
    OPEN_LOOKBACK_DAYS: int

def load_config() -> Config:
    req = ["BINGX_API_KEY", "BINGX_SECRET", "MYSQL_HOST", "MYSQL_USER", "MYSQL_PWD", "MYSQL_DB"]
    missing = [k for k in req if not os.getenv(k)]
    if missing:
        raise SystemExit(f"[ERROR] 缺少環境變數：{', '.join(missing)}。請在 .env 設定後再執行。")

    order_lookback = int(os.getenv("ORDER_LOOKBACK_DAYS", "7"))
    order_lookback = max(1, min(order_lookback, 7))
    earliest_days  = max(1, int(os.getenv("EARLIEST_DAYS", "365")))
    recv_ms        = max(1000, int(os.getenv("RECV_WINDOW_MS", "5000")))
    http_to        = max(5, int(os.getenv("HTTP_TIMEOUT_S", "15")))
    rescan_tail    = max(0, int(os.getenv("RESCAN_TAIL_DAYS", "3")))
    bulk_size      = max(50, int(os.getenv("BULK_SIZE", "500")))
    dr             = _env_bool("DRY_RUN", False)

    use_open       = _env_bool("USE_OPEN_ORDERS", True)
    open_lb_days   = max(1, int(os.getenv("OPEN_LOOKBACK_DAYS", "3")))

    start_ts_raw = os.getenv("START_TS_MS")
    start_ts = None
    if start_ts_raw:
        try:
            start_ts = int(start_ts_raw)
        except ValueError:
            log.warning("忽略無效的 START_TS_MS：%s", start_ts_raw)

    syms = [s.strip().upper() for s in os.getenv("STD_SYMBOLS", "BTC-USDT,ETH-USDT").split(",") if s.strip()]
    # 去重並過濾異常字串
    syms = sorted({s for s in syms if "-" in s})
    if not syms:
        raise SystemExit("[ERROR] STD_SYMBOLS 不可為空（格式範例：BTC-USDT,ETH-USDT）")

    return Config(
        EXCHANGE_CODE=os.getenv("EXCHANGE_CODE", "bingx"),
        ACCOUNT_LABEL=os.getenv("ACCOUNT_LABEL", "main"),
        API_BASE=os.getenv("API_BASE", "https://open-api.bingx.com"),
        BINGX_API_KEY=_env_str("BINGX_API_KEY"),
        BINGX_SECRET=_env_str("BINGX_SECRET").encode(),

        MYSQL_HOST=_env_str("MYSQL_HOST"),
        MYSQL_USER=_env_str("MYSQL_USER"),
        MYSQL_PWD=_env_str("MYSQL_PWD"),
        MYSQL_DB=_env_str("MYSQL_DB"),
        MYSQL_PORT=int(os.getenv("MYSQL_PORT", "3306")),
        AUTOCOMMIT=True,

        ORDER_LOOKBACK_DAYS=order_lookback,
        EARLIEST_DAYS=earliest_days,
        RECV_WINDOW_MS=recv_ms,
        HTTP_TIMEOUT_S=http_to,
        RESCAN_TAIL_DAYS=rescan_tail,
        START_TS_MS=start_ts,
        STD_SYMBOLS=syms,
        BULK_SIZE=bulk_size,
        DRY_RUN=dr,

        USE_OPEN_ORDERS=use_open,
        OPEN_LOOKBACK_DAYS=open_lb_days,
    )

CFG = load_config()
DAY_MS = 24 * 3600 * 1000

# ---------- HTTP Client（簽章/重試/Session） ----------
class BingXClient:
    def __init__(self, api_base: str, api_key: str, api_secret: bytes, timeout_s: int, recv_window_ms: int):
        self.api_base = api_base.rstrip("/")
        self.api_secret = api_secret
        self.timeout_s = timeout_s
        self.recv_window_ms = recv_window_ms
        self._session: Optional[requests.Session] = None

    def _session_get(self) -> requests.Session:
        if self._session is None:
            s = requests.Session()
            retries = Retry(
                total=0,  # 應用層自管重試
                connect=2,
                backoff_factor=0.3,
                raise_on_status=False,
                status_forcelist=(502, 503, 504),
            )
            adapter = HTTPAdapter(max_retries=retries, pool_connections=20, pool_maxsize=40)
            s.mount("https://", adapter)
            s.headers.update({
                "X-BX-APIKEY": CFG.BINGX_API_KEY,
                "User-Agent": "bingx-std-sync/1.2",
                "Accept": "application/json",
            })
            self._session = s
        return self._session

    @staticmethod
    def _normalize_params(params: Mapping[str, Any]) -> Dict[str, str]:
        return {str(k): str(v) for k, v in params.items() if v is not None}

    def _sign_query(self, params: Mapping[str, Any]) -> str:
        normalized = self._normalize_params(params)
        qs = urlencode(sorted(normalized.items()))
        sig = hmac.new(self.api_secret, qs.encode(), hashlib.sha256).hexdigest()
        return f"{qs}&signature={sig}"

    def get(self, path: str, params: Optional[Mapping[str, Any]] = None) -> Dict[str, Any]:
        """應用層重試（429/5xx/應用錯誤），JSON 安全解析。"""
        sess = self._session_get()
        backoff = 1.0
        last_err: Optional[str] = None

        for attempt in range(6):
            try:
                p: Dict[str, Any] = dict(params or {})
                p.setdefault("timestamp", int(time.time() * 1000))
                p.setdefault("recvWindow", self.recv_window_ms)
                url = f"{self.api_base}{path}?{self._sign_query(p)}"
                resp = sess.get(url, timeout=self.timeout_s)

                # 速率/伺服器過載
                if resp.status_code == 429:
                    log.warning("429 Too Many Requests: %s", path)
                    backoff = self._sleep_backoff(backoff)
                    continue
                if 500 <= resp.status_code < 600:
                    log.warning("Server %s on %s", resp.status_code, path)
                    backoff = self._sleep_backoff(backoff)
                    continue

                # 其他 HTTP 錯誤（例如 401/403）直接拋出
                resp.raise_for_status()

                # JSON 解析保護
                try:
                    data = resp.json()
                except ValueError:
                    txt = resp.text[:200]
                    raise RuntimeError(f"invalid json: {txt!r}")

                # BingX 應用層錯誤碼（0/None 視為成功）
                if isinstance(data, dict) and data.get("code") not in (0, "0", None):
                    code = data.get("code"); msg = data.get("msg") or data
                    last_err = f"bingx error code={code} msg={msg}"
                    # 應用層錯誤也退避幾次（例如暫時性）
                    backoff = self._sleep_backoff(backoff)
                    continue

                return data or {}

            except (requests.ConnectionError, requests.Timeout, requests.HTTPError, RuntimeError) as ex:
                last_err = f"{type(ex).__name__}: {ex}"
                log.warning("HTTP error on %s (attempt %s): %s", path, attempt + 1, last_err)
                backoff = self._sleep_backoff(backoff)
                continue

        raise RuntimeError(f"request failed after retries: {path} last_err={last_err}")

    @staticmethod
    def _sleep_backoff(backoff: float) -> float:
        jitter = random.uniform(0, backoff * 0.25)
        time.sleep(backoff + jitter)
        return min(backoff * 2, 16.0)

CLIENT = BingXClient(
    api_base=CFG.API_BASE,
    api_key=CFG.BINGX_API_KEY,
    api_secret=CFG.BINGX_SECRET,
    timeout_s=CFG.HTTP_TIMEOUT_S,
    recv_window_ms=CFG.RECV_WINDOW_MS,
)

# 退出時善後
@atexit.register
def _cleanup():
    sess = getattr(CLIENT, "_session", None)
    if isinstance(sess, requests.Session):
        sess.close()
    try:
        if "_CONN" in globals() and _CONN:
            _CONN.close()
    except Exception:
        pass

# ---------- DB ----------
_CONN: Optional[pymysql.Connection] = None

def get_conn() -> pymysql.Connection:
    global _CONN
    if _CONN is None:
        try:
            _CONN = pymysql.connect(
                host=CFG.MYSQL_HOST,
                user=CFG.MYSQL_USER,
                password=CFG.MYSQL_PWD,
                database=CFG.MYSQL_DB,
                port=CFG.MYSQL_PORT,
                autocommit=CFG.AUTOCOMMIT,
                charset="utf8mb4",
                cursorclass=DictCursor,
            )
        except OperationalError as e:
            # 資料庫不存在時嘗試建立
            if getattr(e, "args", [None])[0] == 1049:
                tmp = pymysql.connect(
                    host=CFG.MYSQL_HOST,
                    user=CFG.MYSQL_USER,
                    password=CFG.MYSQL_PWD,
                    port=CFG.MYSQL_PORT,
                    autocommit=True,
                    charset="utf8mb4",
                    cursorclass=DictCursor,
                )
                with tmp.cursor() as c:
                    c.execute(
                        f"CREATE DATABASE IF NOT EXISTS `{CFG.MYSQL_DB}` "
                        "CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci"
                    )
                tmp.close()
                _CONN = pymysql.connect(
                    host=CFG.MYSQL_HOST,
                    user=CFG.MYSQL_USER,
                    password=CFG.MYSQL_PWD,
                    database=CFG.MYSQL_DB,
                    port=CFG.MYSQL_PORT,
                    autocommit=CFG.AUTOCOMMIT,
                    charset="utf8mb4",
                    cursorclass=DictCursor,
                )
            else:
                raise
    else:
        _CONN.ping(reconnect=True)
    return _CONN

def ensure_conn():
    get_conn()

@contextmanager
def db_cursor():
    ensure_conn()
    cur = get_conn().cursor()
    try:
        yield cur
    finally:
        cur.close()

def create_tables_from_file(schema_path: Path):
    if not schema_path.exists():
        raise SystemExit(f"[ERROR] 找不到 {schema_path.name}，請放在同資料夾。")
    sql = schema_path.read_text(encoding="utf-8")
    statements = [seg.strip() for seg in sql.split(";") if seg.strip()]
    with db_cursor() as c:
        for stmt in statements:
            c.execute(stmt)

def create_tables():
    create_tables_from_file(Path(__file__).resolve().parent / "schema.sql")

# ---------- 工具 ----------
def to_decimal(val: Any) -> Optional[Decimal]:
    if val is None:
        return None
    try:
        return Decimal(str(val))
    except (InvalidOperation, ValueError, TypeError):
        return None

def to_ms(ts: Any) -> Optional[int]:
    """將秒/毫秒自動轉成毫秒基準。小於 1e12 視為秒。"""
    if ts is None:
        return None
    try:
        t = int(ts)
    except (TypeError, ValueError):
        return None
    return t * 1000 if t < 10**12 else t

def _state_key(stream: str, symbol: Optional[str]) -> str:
    return f"{stream}:{symbol or 'ALL'}"

def get_last_since(stream: str, symbol: str) -> Optional[int]:
    key = _state_key(stream, symbol)
    with db_cursor() as c:
        c.execute(
            """SELECT last_since FROM etl_state
               WHERE exchange_code=%s AND account_label=%s AND stream=%s""",
            (CFG.EXCHANGE_CODE, CFG.ACCOUNT_LABEL, key),
        )
        row = c.fetchone()
        if not row:
            return None
        val = row["last_since"]
        return int(val) if val is not None else None

def set_last_since(stream: str, ts: int, symbol: str) -> None:
    if CFG.DRY_RUN:
        return
    key = _state_key(stream, symbol)
    with db_cursor() as c:
        c.execute(
            """INSERT INTO etl_state(exchange_code, account_label, stream, last_since)
               VALUES(%s,%s,%s,%s)
               ON DUPLICATE KEY UPDATE last_since=VALUES(last_since)""",
            (CFG.EXCHANGE_CODE, CFG.ACCOUNT_LABEL, key, int(ts)),
        )

def put_opt_str(d: Dict[str, Any], key: str, val: Any) -> None:
    if val is None:
        return
    if isinstance(val, bool):
        d[key] = "1" if val else "0"
    elif isinstance(val, (int,)):
        d[key] = str(val)
    elif isinstance(val, float):
        d[key] = str(int(val)) if key.lower().endswith("time") else str(val)
    else:
        d[key] = str(val)

# ---------- API 包裝 ----------
def std_all_orders(symbol: str, start_ms: Optional[int] = None,
                   end_ms: Optional[int] = None, limit: int = 200) -> List[Dict[str, Any]]:
    p: Dict[str, Any] = {"symbol": symbol}
    put_opt_str(p, "startTime", start_ms)
    put_opt_str(p, "endTime",   end_ms)
    put_opt_str(p, "limit",     limit)
    data = CLIENT.get("/openApi/contract/v1/allOrders", p)
    time.sleep(0.05)  # 輕微節流
    return (data.get("data") or []) if isinstance(data, dict) else []

def std_all_positions() -> List[Dict[str, Any]]:
    data = CLIENT.get("/openApi/contract/v1/allPosition")
    return (data.get("data") or []) if isinstance(data, dict) else []

# 用 allOrders 模擬 open orders（含去重：同 orderId 保留 updateTime 最大者）
_OPEN_STATES = {"NEW", "PARTIALLY_FILLED", "PENDING", "SUBMITTED"}

def std_open_orders_via_all(symbol: str, lookback_days: int) -> List[Dict[str, Any]]:
    now_ms = int(time.time() * 1000)
    start_ms = now_ms - lookback_days * DAY_MS
    rows = std_all_orders(symbol, start_ms=start_ms, end_ms=now_ms, limit=200) or []
    latest_by_id: Dict[str, Dict[str, Any]] = {}
    for r in rows:
        status = str(r.get("status") or "").upper()
        if status not in _OPEN_STATES:
            continue
        oid = str(r.get("orderId"))
        upd = to_ms(r.get("updateTime")) or to_ms(r.get("time")) or 0
        old = latest_by_id.get(oid)
        if (old is None) or ((to_ms(old.get("updateTime")) or 0) < upd):
            latest_by_id[oid] = r
    return list(latest_by_id.values())

# 取得該 symbol 最新一筆訂單時間（毫秒）；供 FAST_SEEK 使用
def _probe_latest_order_ts(symbol: str) -> Optional[int]:
    """
    取該 symbol 最新一筆訂單的時間戳（毫秒）。
    利用 allOrders 僅帶 symbol/limit=1（多數情況會回最近訂單），失敗或無資料則回 None。
    """
    try:
        rows = std_all_orders(symbol, start_ms=None, end_ms=None, limit=1) or []
        if not rows:
            return None
        t = to_ms(rows[0].get("updateTime") or rows[0].get("createTime") or rows[0].get("time"))
        return t
    except Exception:
        return None

# ---------- 欄位映射 ----------
def build_order_params(order_row: dict) -> Tuple[Any, ...]:
    price = order_row.get("avgPrice") or order_row.get("price") or order_row.get("closePrice")
    side_raw = str(order_row.get("side") or "").upper()
    if side_raw in ("BUY", "SELL"):
        side = "buy" if side_raw == "BUY" else "sell"
    else:
        pos_side = str(order_row.get("positionSide") or "").upper()
        side = "buy" if pos_side == "LONG" else ("sell" if pos_side == "SHORT" else None)

    orig_qty     = order_row.get("origQty")
    executed_qty = order_row.get("executedQty")
    cum_quote    = order_row.get("cumQuote")
    fee_cost     = order_row.get("fee") or order_row.get("feeCost")
    fee_ccy      = order_row.get("feeCurrency") or order_row.get("fee_currency")
    order_type   = str(order_row.get("type") or "").lower() or None
    status       = order_row.get("status")
    created_ts   = to_ms(order_row.get("time") or order_row.get("createTime") or 0) or 0
    updated_ts   = to_ms(order_row.get("updateTime")) or created_ts

    return (
        CFG.EXCHANGE_CODE, CFG.ACCOUNT_LABEL, str(order_row.get("orderId")), order_row.get("symbol"),
        side, order_type, status,
        to_decimal(price), to_decimal(orig_qty),
        to_decimal(executed_qty), to_decimal(cum_quote),
        to_decimal(fee_cost), fee_ccy, created_ts, updated_ts
    )

def build_position_params(pos_row: dict, now_ms: int) -> Optional[Tuple[Any, ...]]:
    sym = pos_row.get("symbol")
    if not sym:
        return None
    side_raw = str(pos_row.get("positionSide") or "").lower()
    side = side_raw if side_raw in ("long", "short") else None

    contracts   = pos_row.get("positionAmt")
    entry_price = pos_row.get("entryPrice")
    leverage    = pos_row.get("leverage")
    unpnl       = pos_row.get("unrealizedProfit") or pos_row.get("unrealized_pnl")
    margin      = pos_row.get("margin")  # 若 API 無此欄，允許 None

    return (
        CFG.EXCHANGE_CODE, CFG.ACCOUNT_LABEL, sym, side or None, to_decimal(contracts),
        to_decimal(entry_price), to_decimal(leverage), to_decimal(unpnl),
        to_decimal(margin), now_ms
    )

# ---------- SQL ----------
SQL_UPSERT_ORDER = """INSERT INTO orders(
    exchange_code, account_label, order_id, symbol, side, type, status,
    price, amount, filled, cost, fee, fee_currency, created_ts, updated_ts
) VALUES(
    %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s
) ON DUPLICATE KEY UPDATE
    status=VALUES(status),
    filled=VALUES(filled),
    cost=VALUES(cost),
    price=COALESCE(VALUES(price), price),
    updated_ts=VALUES(updated_ts)"""

SQL_UPSERT_POSITION = """INSERT INTO positions(
    exchange_code, account_label, symbol, side, contracts, entry_price,
    leverage, unrealized_pnl, margin, timestamp
) VALUES(
    %s,%s,%s,%s,%s,%s,%s,%s,%s,%s
) ON DUPLICATE KEY UPDATE
    contracts=VALUES(contracts),
    entry_price=VALUES(entry_price),
    leverage=VALUES(leverage),
    unrealized_pnl=VALUES(unrealized_pnl),
    margin=VALUES(margin),
    timestamp=VALUES(timestamp)"""

# ---------- 滑動視窗（含 FAST_SEEK 與空窗快轉） ----------
def for_each_window(
    symbol: str, stream: str, window_days: int, earliest_days: int,
    fetch_page: Callable[[str, int, int], Iterable[Dict[str, Any]]],
    ts_getter: Callable[[Dict[str, Any]], Optional[int]]
) -> Iterable[List[Dict[str, Any]]]:
    """
    以 [since, end] 毫秒區間滑動視窗；加入空窗快轉：
    - 若無 START/etl_state：先 FAST_SEEK（探測最新單時間 latest_ts），從 latest_ts - EARLIEST_DAYS 起跑
    - 連續 N 個視窗為空，直接倍速推進（EMPTY_SKIP_THRESHOLD，預設 8），降低 API 呼叫
    """
    now_ms = int(time.time() * 1000)
    window_ms = window_days * DAY_MS

    persisted_since = get_last_since(stream, symbol)
    if CFG.START_TS_MS is not None:
        since = CFG.START_TS_MS
        since_source = "START_TS_MS"
    elif persisted_since is not None:
        since = persisted_since
        since_source = "etl_state"
    else:
        latest_ts = _probe_latest_order_ts(symbol)
        if latest_ts:
            since = max(0, latest_ts - earliest_days * DAY_MS)
            since_source = "fast_seek(latest_ts)"
        else:
            since = now_ms - earliest_days * DAY_MS
            since_source = "earliest_days"

    if since > now_ms:
        log.warning("[guard] %s:%s since(%s) > now(%s) -> reset to now-earliest",
                    stream, symbol, since, now_ms)
        since = now_ms - earliest_days * DAY_MS
    if since < 0:
        since = 0

    log.info("[debug] %s:%s since_source=%s since=%s window_days=%s earliest_days=%s now_ms=%s",
             stream, symbol, since_source, since, window_days, earliest_days, now_ms)

    empty_count = 0
    EMPTY_SKIP_THRESHOLD = int(os.getenv("EMPTY_SKIP_THRESHOLD", "8"))  # 連續多少空窗觸發快轉

    while since <= now_ms:
        end = min(since + window_ms - 1, now_ms)

        # 取數（單窗最多 3 次）
        attempts = 0
        while True:
            attempts += 1
            try:
                raw = list(fetch_page(symbol, since, end)) or []
                break
            except Exception as ex:
                if attempts >= 3:
                    raise
                log.warning("fetch_page error (%s:%s) attempt=%s err=%s", stream, symbol, attempts, ex)
                time.sleep(1.0 * attempts)

        def _ts(x: Dict[str, Any]) -> Optional[int]:
            t = ts_getter(x)
            return t if isinstance(t, int) else None

        items: List[Dict[str, Any]] = []
        max_ts: Optional[int] = None
        for it in raw:
            t = _ts(it)
            if t is None:
                continue
            if since <= t <= end:
                items.append(it)
                if (max_ts is None) or (t > max_ts):
                    max_ts = t

        items.sort(key=lambda it: _ts(it) or 0)
        log.info("    window [%s ~ %s] -> %s rows, max_ts=%s", since, end, len(items), max_ts)
        yield items  # 交由 caller upsert

        # 推進（本函式不落盤 last_since；交由呼叫端在 upsert 成功後 set_last_since）
        if items and (max_ts is not None) and (max_ts >= since):
            since = max_ts + 1
            empty_count = 0
        else:
            empty_count += 1
            if empty_count >= EMPTY_SKIP_THRESHOLD:
                # 快轉：一次跨過 N 個視窗
                jump = EMPTY_SKIP_THRESHOLD * window_ms
                since = min(end + 1 + jump - window_ms, now_ms + 1)  # 避免超過 now
                log.info("    empty x%s -> fast-skip to since=%s", EMPTY_SKIP_THRESHOLD, since)
                empty_count = 0
            else:
                since = end + 1

# ---------- 批次 upsert ----------
def _batch_upsert(cursor, sql: str, rows: List[Tuple[Any, ...]], bulk_size: int) -> int:
    if CFG.DRY_RUN or not rows:
        return 0
    total = 0
    for i in range(0, len(rows), bulk_size):
        part = rows[i:i+bulk_size]
        cursor.executemany(sql, part)
        total += len(part)
    return total

# ---------- 同步程序 ----------
def sync_symbols_std() -> List[str]:
    inserted: List[str] = []
    with db_cursor() as c:
        values: List[Tuple[Any, ...]] = []
        for sym in CFG.STD_SYMBOLS:
            values.append((CFG.EXCHANGE_CODE, CFG.ACCOUNT_LABEL, sym, "standard"))
            inserted.append(sym)
        if not CFG.DRY_RUN and values:
            c.executemany(
                """INSERT INTO symbols(exchange_code, account_label, symbol, type)
                   VALUES(%s,%s,%s,%s)
                   ON DUPLICATE KEY UPDATE type=VALUES(type)""",
                values
            )
    return inserted

def sync_orders_std(symbols: List[str]) -> int:
    count = 0
    total = len(symbols)
    with db_cursor() as c:
        for i, sym in enumerate(symbols, 1):
            log.info("  - [%s/%s] %s (orders)", i, total, sym)

            def fetch_page(s: str, start_ms: int, end_ms: int):
                return std_all_orders(s, start_ms=start_ms, end_ms=end_ms, limit=200)

            def ts_getter(row: Dict[str, Any]) -> Optional[int]:
                return to_ms(row.get("time") or row.get("createTime") or row.get("updateTime"))

            for items in for_each_window(sym, "orders", CFG.ORDER_LOOKBACK_DAYS,
                                         CFG.EARLIEST_DAYS, fetch_page, ts_getter):
                params_list = [build_order_params(r) for r in items]
                affected = _batch_upsert(c, SQL_UPSERT_ORDER, params_list, CFG.BULK_SIZE)
                count += affected

                # 游標：若本窗有資料，以本窗最大時間 + 1 前進；否則以窗寬推進
                if items:
                    last_advance = max([
                        to_ms(r.get("time") or r.get("createTime") or r.get("updateTime")) or 0
                        for r in items
                    ]) + 1
                else:
                    # 以現有 last_since 加上窗寬（避免再計算 end 或重打 API）
                    last = get_last_since("orders", sym)
                    if last is None:
                        # 第一次沒有游標時，採用「現在 - EARLIEST_DAYS」作為基準
                        last = int(time.time() * 1000) - CFG.EARLIEST_DAYS * DAY_MS
                    last_advance = last + CFG.ORDER_LOOKBACK_DAYS * DAY_MS

                set_last_since("orders", last_advance, sym)
                log.info("    window upsert %s rows (batched)", affected)
    return count

def sync_open_orders_std(symbols: List[str]) -> int:
    if not CFG.USE_OPEN_ORDERS:
        log.info("USE_OPEN_ORDERS=0，跳過 openOrders 同步")
        return 0

    count = 0
    with db_cursor() as c:
        for sym in symbols:
            rows = std_open_orders_via_all(sym, lookback_days=CFG.OPEN_LOOKBACK_DAYS)
            log.info("  - %s openOrders(via allOrders, %sd) -> %s rows",
                     sym, CFG.OPEN_LOOKBACK_DAYS, len(rows))
            params_list = [build_order_params(r) for r in rows]
            affected = _batch_upsert(c, SQL_UPSERT_ORDER, params_list, CFG.BULK_SIZE)
            count += affected
    return count

def rescan_recent_orders_std(symbols: List[str]) -> int:
    if CFG.RESCAN_TAIL_DAYS <= 0:
        return 0
    now_ms = int(time.time() * 1000)
    start_ms = now_ms - CFG.RESCAN_TAIL_DAYS * DAY_MS
    count = 0
    with db_cursor() as c:
        for sym in symbols:
            rows = std_all_orders(sym, start_ms=start_ms, end_ms=now_ms, limit=200)
            log.info("  - tail rescan %s [%s ~ %s] -> %s rows", sym, start_ms, now_ms, len(rows))
            params_list = [build_order_params(r) for r in rows]
            affected = _batch_upsert(c, SQL_UPSERT_ORDER, params_list, CFG.BULK_SIZE)
            count += affected
    return count

def sync_positions_std() -> int:
    positions = std_all_positions() or []
    now_ms = int(time.time()*1000)
    params_list: List[Tuple[Any, ...]] = []
    for pos_row in positions:
        params = build_position_params(pos_row, now_ms)
        if params:
            params_list.append(params)

    with db_cursor() as c:
        affected = _batch_upsert(c, SQL_UPSERT_POSITION, params_list, CFG.BULK_SIZE)
    log.info("  - positions upsert %s rows (batched)", affected)
    return affected

# ---------- 入口 ----------
def main():
    # Debug：確認 DB 與起始設定
    ensure_conn()
    with db_cursor() as c:
        c.execute("SELECT DATABASE() AS db")
        dbname = c.fetchone()["db"]
    log.info("[*] connected DB = %s", dbname)
    log.info("[*] START_TS_MS = %s, EARLIEST_DAYS = %s, DRY_RUN=%s",
             CFG.START_TS_MS, CFG.EARLIEST_DAYS, CFG.DRY_RUN)

    create_tables()

    log.info("[*] 同步 symbols ...")
    syms = sync_symbols_std()
    log.info("[OK] symbols: %s 筆（standard） -> %s", len(syms), syms)

    log.info("[*] 同步 orders ...")
    n_orders = sync_orders_std(syms)
    log.info("[OK] orders upsert(batched): %s", n_orders)

    if CFG.RESCAN_TAIL_DAYS > 0:
        log.info("[*] 回刷近 %s 天的訂單狀態 ...", CFG.RESCAN_TAIL_DAYS)
        n_tail = rescan_recent_orders_std(syms)
        log.info("[OK] tail rescan upsert(batched): %s", n_tail)

    log.info("[*] 同步 openOrders(via allOrders) ...")
    n_open = sync_open_orders_std(syms)
    log.info("[OK] openOrders upsert(batched): %s", n_open)

    log.info("[*] 同步 positions ...")
    n_pos = sync_positions_std()
    log.info("[OK] positions upsert(batched): %s", n_pos)

    log.info("Sync done.")

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        log.warning("手動中止")
    except (requests.RequestException, pymysql.MySQLError, OSError, RuntimeError) as err:
        log.error("[FATAL] %s: %s", type(err).__name__, err)
        raise
