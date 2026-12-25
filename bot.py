import os
import re
import math
import time
import json
import sqlite3
import logging
import argparse
import threading
from logging.handlers import RotatingFileHandler
from decimal import Decimal, ROUND_DOWN, ROUND_UP
from datetime import datetime, timezone
import urllib.request
import urllib.parse
import urllib.error


def load_dotenv(path: str = ".env"):
    if not os.path.exists(path):
        return
    with open(path, "r", encoding="utf-8") as f:
        for raw in f:
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, val = line.split("=", 1)
            key = key.strip()
            val = val.strip().strip('"').strip("'")
            if key and key not in os.environ:
                os.environ[key] = val


load_dotenv()

LOG_PATH = os.getenv("LOG_PATH", "wallex_grid_v5.log")
_handlers = [logging.StreamHandler()]
try:
    _handlers.append(RotatingFileHandler(LOG_PATH, maxBytes=3_000_000, backupCount=3, encoding="utf-8"))
except OSError:
    pass
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=_handlers,
)
log = logging.getLogger("wallex-grid-v6")


def D(value) -> Decimal:
    if value is None or value == "" or value == "-":
        return Decimal("0")
    return Decimal(str(value))


def floor_step(value: Decimal, step: Decimal) -> Decimal:
    return (value / step).to_integral_value(rounding=ROUND_DOWN) * step


def ceil_step(value: Decimal, step: Decimal) -> Decimal:
    return (value / step).to_integral_value(rounding=ROUND_UP) * step


def fmt_dec(value: Decimal, precision: int) -> str:
    if precision <= 0:
        return str(value.to_integral_value(rounding=ROUND_DOWN))
    q = Decimal(1).scaleb(-precision)
    return format(value.quantize(q, rounding=ROUND_DOWN), "f")


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


# ---------------------------------------------------------------------------
# Global Config
# ---------------------------------------------------------------------------
API_KEY = os.getenv("WALLEX_API_KEY", "").strip()
BASE_URL = os.getenv("WALLEX_BASE_URL", "https://api.wallex.ir").rstrip("/")
DISABLE_SYSTEM_PROXY = os.getenv("DISABLE_SYSTEM_PROXY", "true").lower() in ("1", "true", "yes")
POLL_SECONDS = float(os.getenv("POLL_SECONDS", "3"))
HTTP_TIMEOUT_SECONDS = int(os.getenv("HTTP_TIMEOUT_SECONDS", "15"))
MIN_REQUEST_INTERVAL = float(os.getenv("MIN_REQUEST_INTERVAL", "0.22"))
DB_PATH = os.getenv("DB_PATH", "wallex_grid_v5.sqlite3")
LOCK_PATH = os.getenv("LOCK_PATH", "wallex_grid_v5.lock")
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

CURATED_USDT_PAIRS = [
    "BTCUSDT", "ETHUSDT", "XRPUSDT", "SOLUSDT", "DOGEUSDT",
    "TRXUSDT", "BNBUSDT", "XAUTUSDT", "PEPEUSDT", "ZECUSDT", "ARBUSDT",
]
CURATED_TMN_PAIRS = [
    "USDTTMN", "BTCTMN", "ETHTMN", "XRPTMN", "SOLTMN", "DOGETMN",
    "TRXTMN", "BNBTMN", "XAUTTMN", "PEPETMN", "ZECTMN", "ARBTMN",
]


# ---------------------------------------------------------------------------
# Single-Instance Process Lock
# ---------------------------------------------------------------------------
class ProcessLock:
    def __init__(self, path: str):
        self.path = path
        self.fd = None

    def acquire(self):
        try:
            self.fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            os.write(self.fd, f"{os.getpid()}\n{now_iso()}\n".encode("utf-8"))
        except FileExistsError:
            stale = False
            try:
                with open(self.path, "r", encoding="utf-8") as f:
                    pid_str = f.readline().strip()
                if pid_str.isdigit() and not self._pid_alive(int(pid_str)):
                    stale = True
            except Exception:
                stale = False
            if stale:
                log.warning("Removing stale lock file %s", self.path)
                os.remove(self.path)
                self.acquire()
            else:
                raise SystemExit(f"Another engine instance is already running ({self.path}).")

    @staticmethod
    def _pid_alive(pid: int) -> bool:
        if pid <= 0:
            return False
        if os.name == "nt":
            try:
                import ctypes
                h = ctypes.windll.kernel32.OpenProcess(0x1000, False, pid)
                if h:
                    ctypes.windll.kernel32.CloseHandle(h)
                    return True
                return False
            except Exception:
                return True
        try:
            os.kill(pid, 0)
            return True
        except OSError:
            return False

    def release(self):
        if self.fd is not None:
            try:
                os.close(self.fd)
            except OSError:
                pass
            self.fd = None
        if os.path.exists(self.path):
            try:
                os.remove(self.path)
            except OSError:
                pass


# ---------------------------------------------------------------------------
# Telegram Helper (Push + Optional Interactive Two-Way Commands)
# ---------------------------------------------------------------------------
def send_telegram(text: str, token: str = "", chat_id: str = ""):
    tk = (token or TELEGRAM_BOT_TOKEN).strip()
    cid = (chat_id or TELEGRAM_CHAT_ID).strip()
    if not tk or not cid:
        return
    try:
        data = json.dumps({"chat_id": cid, "text": text}).encode("utf-8")
        req = urllib.request.Request(
            f"https://api.telegram.org/bot{tk}/sendMessage",
            data=data,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        urllib.request.urlopen(req, timeout=8).read()
    except Exception:
        log.debug("Telegram send failed", exc_info=True)


# ---------------------------------------------------------------------------
# Wallex API Client with Shared Rate Limiter
# ---------------------------------------------------------------------------
class WallexAPI:
    def __init__(self, api_key: str = API_KEY):
        self.api_key = api_key
        self._lock = threading.Lock()
        self._last_req_ts = 0.0
        if DISABLE_SYSTEM_PROXY:
            self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        else:
            self.opener = urllib.request.build_opener()

    def request(self, method: str, path: str, params=None, body=None, private: bool = False):
        with self._lock:
            now = time.monotonic()
            wait = MIN_REQUEST_INTERVAL - (now - self._last_req_ts)
            if wait > 0:
                time.sleep(wait)
            self._last_req_ts = time.monotonic()

        url = BASE_URL + path
        if params:
            url += "?" + urllib.parse.urlencode(params)
        headers = {
            "Content-Type": "application/json",
            "User-Agent": "WallexGridBot/6.0",
        }
        if private:
            if not self.api_key:
                raise RuntimeError("WALLEX_API_KEY is not configured")
            headers["x-api-key"] = self.api_key

        data = json.dumps(body).encode("utf-8") if body is not None else None
        req = urllib.request.Request(url, data=data, headers=headers, method=method)

        try:
            with self.opener.open(req, timeout=HTTP_TIMEOUT_SECONDS) as resp:
                raw = resp.read().decode("utf-8")
        except urllib.error.HTTPError as e:
            err_body = e.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"Wallex HTTP {e.code} on {method} {path}: {err_body[:300]}") from e

        payload = json.loads(raw)
        if payload.get("success") is False:
            raise RuntimeError(f"Wallex API error on {method} {path}: {payload}")
        return payload.get("result", payload)

    def all_markets(self) -> dict:
        return self.request("GET", "/v1/markets").get("symbols", {})

    def order_book(self, symbol: str) -> dict:
        result = self.request("GET", "/v1/depth", params={"symbol": symbol})
        asks = result.get("ask") or []
        bids = result.get("bid") or []
        if not asks or not bids:
            raise RuntimeError(f"Empty order book for {symbol}")
        parsed_asks = sorted(
            [{"price": D(a["price"]), "quantity": D(a["quantity"])} for a in asks],
            key=lambda x: x["price"],
        )
        parsed_bids = sorted(
            [{"price": D(b["price"]), "quantity": D(b["quantity"])} for b in bids],
            key=lambda x: x["price"],
            reverse=True,
        )
        best_ask = parsed_asks[0]["price"]
        best_bid = parsed_bids[0]["price"]
        mid_price = (best_bid + best_ask) / D(2)
        return {
            "asks": parsed_asks,
            "bids": parsed_bids,
            "best_ask": best_ask,
            "best_bid": best_bid,
            "mid_price": mid_price,
            "spread": best_ask - best_bid,
        }

    def balances(self) -> dict:
        res = self.request("GET", "/v1/account/balances", private=True)
        raw = res.get("balances", {})
        out = {}
        for asset, info in raw.items():
            total = D(info.get("value", "0"))
            locked = D(info.get("locked", "0"))
            free = max(D(0), total - locked)
            out[asset.upper()] = {"total": total, "locked": locked, "free": free}
        return out

    def fees(self) -> dict:
        res = self.request("GET", "/v1/account/fee", private=True)
        out = {}
        if isinstance(res, dict):
            for sym, info in res.items():
                if isinstance(info, dict) and "makerFeeRate" in info:
                    out[sym.upper()] = {
                        "maker": D(info["makerFeeRate"]),
                        "taker": D(info.get("takerFeeRate", info["makerFeeRate"])),
                    }
        return out

    def open_orders(self, symbol: str) -> dict:
        all_orders = {}
        page = 1
        while page <= 10:
            res = self.request(
                "GET",
                "/v1/account/openOrders",
                params={"symbol": symbol, "page": page, "per_page": 100},
                private=True,
            )
            orders = res.get("orders", []) if isinstance(res, dict) else (res if isinstance(res, list) else [])
            for o in orders:
                cid = o.get("clientOrderId")
                if cid:
                    all_orders[cid] = o
            if len(orders) < 100:
                break
            page += 1
        return all_orders

    def create_limit(self, symbol: str, side: str, price_str: str, qty_str: str, client_id: str) -> dict:
        return self.request(
            "POST",
            "/v1/account/orders",
            body={
                "symbol": symbol,
                "type": "LIMIT",
                "side": side,
                "price": price_str,
                "quantity": qty_str,
                "client_id": client_id,
            },
            private=True,
        )

    def get_order(self, client_order_id: str) -> dict:
        return self.request("GET", f"/v1/account/orders/{client_order_id}", private=True)

    def cancel_order(self, client_order_id: str) -> dict:
        return self.request(
            "DELETE",
            "/v1/account/orders",
            params={"clientOrderId": client_order_id},
            private=True,
        )


# ---------------------------------------------------------------------------
# Multi-Bot SQLite Store with Safe v5->v6 Schema Migration
# ---------------------------------------------------------------------------
class MultiStore:
    def __init__(self, db_path: str):
        self.db_path = db_path
        self.conn = sqlite3.connect(db_path, timeout=30)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA busy_timeout=30000")
        self._init_schema()
        self._migrate_v6()

    def _init_schema(self):
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS bots (
                bot_id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                symbol TEXT NOT NULL,
                base_asset TEXT NOT NULL,
                quote_asset TEXT NOT NULL,
                mode TEXT NOT NULL DEFAULT 'PAPER',
                status TEXT NOT NULL DEFAULT 'RUNNING',
                main_grid_size TEXT NOT NULL,
                capital_per_main_grid TEXT NOT NULL,
                subgrid_size TEXT NOT NULL,
                grid_anchor TEXT NOT NULL DEFAULT '0',
                window_ratio TEXT NOT NULL DEFAULT '0.5',
                price_source TEXT NOT NULL DEFAULT 'BID',
                target_net_profit_pct TEXT NOT NULL DEFAULT '1.0',
                buy_fee_rate TEXT NOT NULL DEFAULT '0.001',
                sell_fee_rate TEXT NOT NULL DEFAULT '0.001',
                fee_mode TEXT NOT NULL DEFAULT 'BASE_ON_BUY',
                min_price_floor TEXT,
                max_price_ceiling TEXT,
                max_bot_budget TEXT,
                max_active_buys INTEGER NOT NULL DEFAULT 500,
                max_locked_sells INTEGER,
                max_new_per_cycle INTEGER NOT NULL DEFAULT 15,
                paper_initial_quote TEXT NOT NULL DEFAULT '1000',
                telegram_alerts INTEGER NOT NULL DEFAULT 1,
                last_error TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS subgrids (
                bot_id TEXT NOT NULL,
                grid_id TEXT NOT NULL,
                subgrid_index INTEGER NOT NULL,
                main_grid_index INTEGER NOT NULL,
                limit_price TEXT NOT NULL,
                state TEXT NOT NULL,
                cycle_no INTEGER NOT NULL DEFAULT 0,
                buy_id TEXT,
                sell_id TEXT,
                buy_created_at TEXT,
                buy_avg_price TEXT,
                bought_qty TEXT,
                net_bought_qty TEXT,
                buy_quote_spent TEXT,
                sell_qty TEXT,
                sell_price TEXT,
                committed_quote TEXT NOT NULL DEFAULT '0',
                note TEXT,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (bot_id, grid_id)
            );

            CREATE TABLE IF NOT EXISTS paper_wallets (
                bot_id TEXT NOT NULL,
                asset TEXT NOT NULL,
                free TEXT NOT NULL,
                locked TEXT NOT NULL,
                PRIMARY KEY (bot_id, asset)
            );

            CREATE TABLE IF NOT EXISTS paper_orders (
                bot_id TEXT NOT NULL,
                client_order_id TEXT NOT NULL,
                side TEXT NOT NULL,
                price TEXT NOT NULL,
                quantity TEXT NOT NULL,
                executed_qty TEXT NOT NULL DEFAULT '0',
                executed_sum TEXT NOT NULL DEFAULT '0',
                fee_amount TEXT NOT NULL DEFAULT '0',
                fee_asset TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL,
                active INTEGER NOT NULL DEFAULT 1,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (bot_id, client_order_id)
            );

            CREATE TABLE IF NOT EXISTS trade_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                bot_id TEXT NOT NULL,
                mode TEXT NOT NULL,
                symbol TEXT NOT NULL,
                grid_id TEXT NOT NULL,
                cycle_no INTEGER NOT NULL,
                side TEXT NOT NULL,
                price TEXT NOT NULL,
                quantity TEXT NOT NULL,
                quote_total TEXT NOT NULL,
                fee_amount TEXT NOT NULL,
                fee_asset TEXT NOT NULL,
                realized_pnl_quote TEXT,
                quote_asset TEXT NOT NULL,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS bot_snapshots (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                bot_id TEXT NOT NULL,
                mode TEXT NOT NULL,
                symbol TEXT NOT NULL,
                price_source TEXT NOT NULL,
                best_bid TEXT NOT NULL,
                best_ask TEXT NOT NULL,
                mid_price TEXT NOT NULL,
                spread TEXT NOT NULL,
                range_lower TEXT NOT NULL,
                range_upper TEXT NOT NULL,
                active_buys INTEGER NOT NULL,
                locked_sells INTEGER NOT NULL,
                errors INTEGER NOT NULL,
                completed_sells INTEGER NOT NULL,
                realized_pnl_quote TEXT NOT NULL,
                quote_free TEXT,
                quote_locked TEXT,
                base_free TEXT,
                base_locked TEXT,
                created_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_snapshots_bot ON bot_snapshots(bot_id, id DESC);

            CREATE TABLE IF NOT EXISTS bot_orderbooks (
                bot_id TEXT PRIMARY KEY,
                payload TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS live_balances (
                asset TEXT PRIMARY KEY,
                total TEXT NOT NULL,
                locked TEXT NOT NULL,
                free TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS engine_meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS bot_commands (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                bot_id TEXT NOT NULL,
                action TEXT NOT NULL,
                payload TEXT,
                status TEXT NOT NULL DEFAULT 'PENDING',
                result TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS audit_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                bot_id TEXT,
                action TEXT NOT NULL,
                details TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            """
        )
        self.conn.commit()

    def _migrate_v6(self):
        """Safely add Phase 2 & Phase 3 columns to existing bots table."""
        cols = {r["name"] for r in self.conn.execute("PRAGMA table_info(bots)").fetchall()}
        additions = {
            "grid_type": "TEXT NOT NULL DEFAULT 'ARITHMETIC'",         # ARITHMETIC | GEOMETRIC
            "geo_step_pct": "TEXT NOT NULL DEFAULT '0.5'",             # % step for GEOMETRIC mode
            "sell_target_mode": "TEXT NOT NULL DEFAULT 'PCT'",         # PCT | STEPS
            "sell_target_steps": "INTEGER NOT NULL DEFAULT 2",         # N steps above buy when STEPS
            "order_weight_step": "TEXT NOT NULL DEFAULT '0'",          # +X% order size per deeper grid step (0 = flat)
            "auto_compound": "INTEGER NOT NULL DEFAULT 0",             # 1 = reinvest realized PnL into budget
            "profit_asset_mode": "TEXT NOT NULL DEFAULT 'QUOTE'",      # QUOTE (USDT/TMN) | BASE (accumulate coin)
            "max_spread_pct": "TEXT NOT NULL DEFAULT '2.5'",           # Circuit breaker: pause buys if spread > X%
            "crash_guard_drop_pct": "TEXT NOT NULL DEFAULT '0'",       # Circuit breaker: pause buys if 1h drop > X% (0=off)
            "circuit_breaker_reason": "TEXT",                          # Active breaker reason if tripped
        }
        for col, ddl in additions.items():
            if col not in cols:
                self.conn.execute(f"ALTER TABLE bots ADD COLUMN {col} {ddl}")
        self.conn.commit()

        # Default portfolio-level risk config
        if not self.get_meta("portfolio_risk"):
            self.set_meta("portfolio_risk", json.dumps({
                "max_total_usdt_budget": "",
                "max_total_tmn_budget": "",
                "max_base_exposure": {},
                "telegram_token": TELEGRAM_BOT_TOKEN,
                "telegram_chat_id": TELEGRAM_CHAT_ID,
            }))

    def get_meta(self, key: str):
        row = self.conn.execute("SELECT value FROM engine_meta WHERE key=?", (key,)).fetchone()
        return row["value"] if row else None

    def set_meta(self, key: str, value: str):
        self.conn.execute(
            """INSERT INTO engine_meta (key, value, updated_at) VALUES (?, ?, ?)
               ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at""",
            (key, value, now_iso()),
        )
        self.conn.commit()

    def get_portfolio_risk(self) -> dict:
        raw = self.get_meta("portfolio_risk")
        try:
            return json.loads(raw) if raw else {}
        except Exception:
            return {}

    def add_audit(self, bot_id, action: str, details: str):
        self.conn.execute(
            "INSERT INTO audit_log (bot_id, action, details, created_at) VALUES (?,?,?,?)",
            (bot_id, action, details[:400], now_iso()),
        )
        self.conn.execute(
            "DELETE FROM audit_log WHERE id NOT IN (SELECT id FROM audit_log ORDER BY id DESC LIMIT 300)"
        )
        self.conn.commit()

    def save_live_balances(self, balances: dict):
        ts = now_iso()
        keep = {"USDT", "TMN", "BTC", "ETH", "SOL", "XRP", "DOGE", "TRX", "BNB", "XAUT", "PEPE", "ZEC", "ARB"}
        for asset, b in balances.items():
            if b["total"] > 0 or b["locked"] > 0 or asset in keep:
                self.conn.execute(
                    """INSERT INTO live_balances (asset, total, locked, free, updated_at) VALUES (?,?,?,?,?)
                       ON CONFLICT(asset) DO UPDATE SET
                         total=excluded.total, locked=excluded.locked, free=excluded.free, updated_at=excluded.updated_at""",
                    (asset, str(b["total"]), str(b["locked"]), str(b["free"]), ts),
                )
        self.conn.commit()

    def get_live_free(self, asset: str) -> Decimal:
        row = self.conn.execute("SELECT free FROM live_balances WHERE asset=?", (asset.upper(),)).fetchone()
        return D(row["free"]) if row else D(0)

    def all_bots(self) -> list:
        return [dict(r) for r in self.conn.execute("SELECT * FROM bots ORDER BY created_at ASC").fetchall()]

    def get_bot(self, bot_id: str):
        r = self.conn.execute("SELECT * FROM bots WHERE bot_id=?", (bot_id,)).fetchone()
        return dict(r) if r else None

    def set_bot_error(self, bot_id: str, msg):
        self.conn.execute("UPDATE bots SET last_error=?, updated_at=? WHERE bot_id=?", (msg, now_iso(), bot_id))
        self.conn.commit()

    def set_circuit_breaker(self, bot_id: str, reason):
        self.conn.execute(
            "UPDATE bots SET circuit_breaker_reason=?, updated_at=? WHERE bot_id=?",
            (reason, now_iso(), bot_id),
        )
        self.conn.commit()

    def set_bot_status(self, bot_id: str, status: str):
        self.conn.execute("UPDATE bots SET status=?, updated_at=? WHERE bot_id=?", (status, now_iso(), bot_id))
        self.conn.commit()

    def seed_default_bot_if_empty(self):
        if self.conn.execute("SELECT COUNT(*) AS n FROM bots").fetchone()["n"] > 0:
            return
        ts = now_iso()
        self.conn.execute(
            """INSERT INTO bots (
                bot_id, name, symbol, base_asset, quote_asset, mode, status,
                main_grid_size, capital_per_main_grid, subgrid_size, grid_anchor,
                window_ratio, price_source, target_net_profit_pct,
                buy_fee_rate, sell_fee_rate, fee_mode,
                min_price_floor, max_price_ceiling, max_bot_budget,
                max_active_buys, max_locked_sells, max_new_per_cycle,
                paper_initial_quote, telegram_alerts, created_at, updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                "btcusdt-paper", "BTC/USDT (تست کاغذی)", "BTCUSDT", "BTC", "USDT", "PAPER", "RUNNING",
                "10000", "1000", "10", "0",
                "0.5", "BID", "1.0",
                "0.001", "0.001", "BASE_ON_BUY",
                None, None, "1000",
                500, None, 20,
                "1000", 1, ts, ts,
            ),
        )
        self.conn.commit()

    # --- Subgrids & Accounting ---
    def get_subgrid(self, bot_id: str, grid_id: str):
        r = self.conn.execute("SELECT * FROM subgrids WHERE bot_id=? AND grid_id=?", (bot_id, grid_id)).fetchone()
        return dict(r) if r else None

    def bot_subgrids(self, bot_id: str) -> list:
        return [dict(r) for r in self.conn.execute("SELECT * FROM subgrids WHERE bot_id=?", (bot_id,)).fetchall()]

    def counts_for_bot(self, bot_id: str):
        rows = self.conn.execute(
            "SELECT state, COUNT(*) AS n FROM subgrids WHERE bot_id=? GROUP BY state", (bot_id,)
        ).fetchall()
        m = {r["state"]: int(r["n"]) for r in rows}
        return (
            m.get("BUY_PENDING", 0) + m.get("BUY_SUBMITTING", 0),
            m.get("SELL_PENDING", 0),
            m.get("ERROR", 0),
        )

    def committed_for_main_grid(self, bot_id: str, main_index: int) -> Decimal:
        rows = self.conn.execute(
            """SELECT committed_quote FROM subgrids
               WHERE bot_id=? AND main_grid_index=?
                 AND state IN ('BUY_SUBMITTING','BUY_PENDING','SELL_PENDING','ERROR')""",
            (bot_id, main_index),
        ).fetchall()
        return sum((D(r["committed_quote"]) for r in rows), D(0))

    def total_committed_for_bot(self, bot_id: str) -> Decimal:
        rows = self.conn.execute(
            """SELECT committed_quote FROM subgrids
               WHERE bot_id=? AND state IN ('BUY_SUBMITTING','BUY_PENDING','SELL_PENDING','ERROR')""",
            (bot_id,),
        ).fetchall()
        return sum((D(r["committed_quote"]) for r in rows), D(0))

    def total_committed_by_quote_live(self, quote_asset: str) -> Decimal:
        rows = self.conn.execute(
            """SELECT s.committed_quote FROM subgrids s
               JOIN bots b ON b.bot_id = s.bot_id
               WHERE b.mode='LIVE' AND b.quote_asset=?
                 AND s.state IN ('BUY_SUBMITTING','BUY_PENDING','SELL_PENDING','ERROR')""",
            (quote_asset,),
        ).fetchall()
        return sum((D(r["committed_quote"]) for r in rows), D(0))

    def total_base_held_by_bot(self, bot_id: str) -> Decimal:
        rows = self.conn.execute(
            "SELECT sell_qty FROM subgrids WHERE bot_id=? AND state IN ('SELL_PENDING','ERROR')",
            (bot_id,),
        ).fetchall()
        return sum((D(r["sell_qty"]) for r in rows), D(0))

    def total_base_held_across_live(self, base_asset: str) -> Decimal:
        rows = self.conn.execute(
            """SELECT s.sell_qty FROM subgrids s
               JOIN bots b ON b.bot_id = s.bot_id
               WHERE b.mode='LIVE' AND b.base_asset=? AND s.state IN ('SELL_PENDING','ERROR')""",
            (base_asset,),
        ).fetchall()
        return sum((D(r["sell_qty"]) for r in rows), D(0))

    def recent_high_bid(self, bot_id: str, lookback_seconds: int = 3600) -> Decimal:
        cutoff = datetime.fromtimestamp(time.time() - lookback_seconds, tz=timezone.utc).isoformat()
        rows = self.conn.execute(
            "SELECT best_bid FROM bot_snapshots WHERE bot_id=? AND created_at>=?",
            (bot_id, cutoff),
        ).fetchall()
        if not rows:
            return D(0)
        return max((D(r["best_bid"]) for r in rows), default=D(0))

    def save_subgrid(self, bot_id, grid_id, sub_index, main_index, limit_price, state, **kwargs):
        old = self.get_subgrid(bot_id, grid_id) or {}
        fields = [
            "cycle_no", "buy_id", "sell_id", "buy_created_at", "buy_avg_price",
            "bought_qty", "net_bought_qty", "buy_quote_spent", "sell_qty",
            "sell_price", "committed_quote", "note",
        ]
        vals = {f: kwargs.get(f, old.get(f)) for f in fields}
        if vals["cycle_no"] is None:
            vals["cycle_no"] = 0
        if vals["committed_quote"] is None:
            vals["committed_quote"] = "0"

        self.conn.execute(
            """INSERT INTO subgrids (
                bot_id, grid_id, subgrid_index, main_grid_index, limit_price, state, cycle_no,
                buy_id, sell_id, buy_created_at, buy_avg_price, bought_qty, net_bought_qty,
                buy_quote_spent, sell_qty, sell_price, committed_quote, note, updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(bot_id, grid_id) DO UPDATE SET
                subgrid_index=excluded.subgrid_index,
                main_grid_index=excluded.main_grid_index,
                limit_price=excluded.limit_price,
                state=excluded.state,
                cycle_no=excluded.cycle_no,
                buy_id=excluded.buy_id,
                sell_id=excluded.sell_id,
                buy_created_at=excluded.buy_created_at,
                buy_avg_price=excluded.buy_avg_price,
                bought_qty=excluded.bought_qty,
                net_bought_qty=excluded.net_bought_qty,
                buy_quote_spent=excluded.buy_quote_spent,
                sell_qty=excluded.sell_qty,
                sell_price=excluded.sell_price,
                committed_quote=excluded.committed_quote,
                note=excluded.note,
                updated_at=excluded.updated_at""",
            (
                bot_id, grid_id, sub_index, main_index, str(limit_price), state, int(vals["cycle_no"]),
                vals["buy_id"], vals["sell_id"], vals["buy_created_at"], vals["buy_avg_price"],
                vals["bought_qty"], vals["net_bought_qty"], vals["buy_quote_spent"],
                vals["sell_qty"], vals["sell_price"], str(vals["committed_quote"]),
                vals["note"], now_iso(),
            ),
        )
        self.conn.commit()

    def record_trade(
        self, bot_id, mode, symbol, grid_id, cycle_no, side, price, quantity,
        quote_total, fee_amount, fee_asset, quote_asset, realized_pnl_quote=None,
    ):
        self.conn.execute(
            """INSERT INTO trade_history (
                bot_id, mode, symbol, grid_id, cycle_no, side, price, quantity,
                quote_total, fee_amount, fee_asset, realized_pnl_quote, quote_asset, created_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                bot_id, mode, symbol, grid_id, int(cycle_no), side, str(price), str(quantity),
                str(quote_total), str(fee_amount), fee_asset,
                str(realized_pnl_quote) if realized_pnl_quote is not None else None,
                quote_asset, now_iso(),
            ),
        )
        self.conn.commit()

    def realized_pnl_summary(self, bot_id: str):
        rows = self.conn.execute(
            "SELECT realized_pnl_quote FROM trade_history WHERE bot_id=? AND realized_pnl_quote IS NOT NULL",
            (bot_id,),
        ).fetchall()
        return len(rows), sum((D(r["realized_pnl_quote"]) for r in rows), D(0))

    def save_orderbook(self, bot_id: str, book_payload: dict):
        self.conn.execute(
            """INSERT INTO bot_orderbooks (bot_id, payload, updated_at) VALUES (?,?,?)
               ON CONFLICT(bot_id) DO UPDATE SET payload=excluded.payload, updated_at=excluded.updated_at""",
            (bot_id, json.dumps(book_payload), now_iso()),
        )
        self.conn.commit()

    def record_snapshot(
        self, bot_id, mode, symbol, price_source, best_bid, best_ask, mid_price, spread,
        range_lower, range_upper, active_buys, locked_sells, errors,
        completed_sells, realized_pnl_quote,
        quote_free=None, quote_locked=None, base_free=None, base_locked=None,
    ):
        self.conn.execute(
            """INSERT INTO bot_snapshots (
                bot_id, mode, symbol, price_source, best_bid, best_ask, mid_price, spread,
                range_lower, range_upper, active_buys, locked_sells, errors,
                completed_sells, realized_pnl_quote,
                quote_free, quote_locked, base_free, base_locked, created_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                bot_id, mode, symbol, price_source, str(best_bid), str(best_ask), str(mid_price),
                str(spread), str(range_lower), str(range_upper), int(active_buys),
                int(locked_sells), int(errors), int(completed_sells), str(realized_pnl_quote),
                str(quote_free) if quote_free is not None else None,
                str(quote_locked) if quote_locked is not None else None,
                str(base_free) if base_free is not None else None,
                str(base_locked) if base_locked is not None else None,
                now_iso(),
            ),
        )
        self.conn.execute(
            """DELETE FROM bot_snapshots
               WHERE bot_id=? AND id NOT IN (
                 SELECT id FROM bot_snapshots WHERE bot_id=? ORDER BY id DESC LIMIT 260
               )""",
            (bot_id, bot_id),
        )
        self.conn.commit()

    def pending_commands(self) -> list:
        return [
            dict(r)
            for r in self.conn.execute("SELECT * FROM bot_commands WHERE status='PENDING' ORDER BY id ASC").fetchall()
        ]

    def finish_command(self, cmd_id: int, status: str, result: str):
        self.conn.execute(
            "UPDATE bot_commands SET status=?, result=?, updated_at=? WHERE id=?",
            (status, result, now_iso(), cmd_id),
        )
        self.conn.commit()

    def wipe_bot_runtime_data(self, bot_id: str):
        for tbl in ("subgrids", "paper_orders", "paper_wallets", "trade_history", "bot_snapshots", "bot_orderbooks"):
            self.conn.execute(f"DELETE FROM {tbl} WHERE bot_id=?", (bot_id,))
        self.conn.commit()

    def delete_bot_all(self, bot_id: str):
        self.wipe_bot_runtime_data(bot_id)
        self.conn.execute("DELETE FROM bots WHERE bot_id=?", (bot_id,))
        self.conn.commit()


# ---------------------------------------------------------------------------
# Per-Bot Paper Exchange (Order-Book Driven)
# ---------------------------------------------------------------------------
class BotPaperExchange:
    def __init__(self, store: MultiStore, bot: dict, step: Decimal):
        self.store = store
        self.bot_id = bot["bot_id"]
        self.base_asset = bot["base_asset"]
        self.quote_asset = bot["quote_asset"]
        self.buy_fee_rate = D(bot["buy_fee_rate"])
        self.sell_fee_rate = D(bot["sell_fee_rate"])
        self.fee_mode = bot["fee_mode"]
        self.initial_quote = D(bot["paper_initial_quote"])
        self.step = step
        self._ensure_wallet()

    def _ensure_wallet(self):
        cnt = self.store.conn.execute(
            "SELECT COUNT(*) AS n FROM paper_wallets WHERE bot_id=?", (self.bot_id,)
        ).fetchone()["n"]
        if cnt == 0:
            self.store.conn.execute(
                "INSERT INTO paper_wallets (bot_id, asset, free, locked) VALUES (?, ?, ?, '0')",
                (self.bot_id, self.quote_asset, str(self.initial_quote)),
            )
            self.store.conn.execute(
                "INSERT INTO paper_wallets (bot_id, asset, free, locked) VALUES (?, ?, '0', '0')",
                (self.bot_id, self.base_asset),
            )
            self.store.conn.commit()

    def wallet(self) -> dict:
        rows = self.store.conn.execute(
            "SELECT * FROM paper_wallets WHERE bot_id=?", (self.bot_id,)
        ).fetchall()
        return {r["asset"]: {"free": D(r["free"]), "locked": D(r["locked"])} for r in rows}

    def _update_wallet(self, asset: str, free_delta: Decimal, locked_delta: Decimal):
        w = self.wallet()[asset]
        nf = max(D(0), w["free"] + free_delta)
        nl = max(D(0), w["locked"] + locked_delta)
        self.store.conn.execute(
            "UPDATE paper_wallets SET free=?, locked=? WHERE bot_id=? AND asset=?",
            (str(nf), str(nl), self.bot_id, asset),
        )

    def _row_to_order(self, r) -> dict:
        fills = []
        if D(r["executed_qty"]) > 0:
            fills.append({
                "price": r["price"],
                "quantity": r["executed_qty"],
                "sum": r["executed_sum"],
                "fee": r["fee_amount"],
                "feeAsset": r["fee_asset"],
                "isBuyer": r["side"] == "BUY",
            })
        return {
            "clientOrderId": r["client_order_id"],
            "side": r["side"],
            "price": r["price"],
            "origQty": r["quantity"],
            "executedQty": r["executed_qty"],
            "executedSum": r["executed_sum"],
            "executedPrice": r["price"] if D(r["executed_qty"]) > 0 else "0",
            "status": r["status"],
            "active": bool(r["active"]),
            "fills": fills,
        }

    def create_limit(self, side: str, price: Decimal, quantity: Decimal, client_id: str) -> dict:
        w = self.wallet()
        if side == "BUY":
            needed = price * quantity
            if self.fee_mode == "QUOTE":
                needed *= (D(1) + self.buy_fee_rate)
            if w[self.quote_asset]["free"] < needed:
                raise RuntimeError(f"Insufficient paper {self.quote_asset}")
            self._update_wallet(self.quote_asset, -needed, +needed)
        else:
            if w[self.base_asset]["free"] < quantity:
                raise RuntimeError(f"Insufficient paper {self.base_asset}")
            self._update_wallet(self.base_asset, -quantity, +quantity)

        ts = now_iso()
        self.store.conn.execute(
            """INSERT INTO paper_orders (
                bot_id, client_order_id, side, price, quantity, executed_qty, executed_sum,
                fee_amount, fee_asset, status, active, created_at, updated_at
            ) VALUES (?,?,?,?,?, '0','0','0','', 'NEW', 1, ?, ?)""",
            (self.bot_id, client_id, side, str(price), str(quantity), ts, ts),
        )
        self.store.conn.commit()
        return self.get_order(client_id)

    def match_against_order_book(self, book: dict):
        rows = self.store.conn.execute(
            "SELECT * FROM paper_orders WHERE bot_id=? AND active=1", (self.bot_id,)
        ).fetchall()
        if not rows:
            return
        best_ask = book["best_ask"]
        best_bid = book["best_bid"]

        for r in rows:
            side = r["side"]
            limit_price = D(r["price"])
            orig_qty = D(r["quantity"])
            prev_exec = D(r["executed_qty"])
            remaining = orig_qty - prev_exec
            if remaining <= 0:
                continue

            if side == "BUY" and best_ask <= limit_price:
                avail = sum((lv["quantity"] for lv in book["asks"] if lv["price"] <= limit_price), D(0))
                fill_qty = floor_step(min(remaining, avail), self.step)
                if fill_qty <= 0:
                    continue
                fill_price = min(limit_price, best_ask)
                fill_sum = fill_qty * fill_price

                if self.fee_mode == "BASE_ON_BUY":
                    fee = fill_qty * self.buy_fee_rate
                    fee_asset = self.base_asset
                    reserved = fill_qty * limit_price
                    self._update_wallet(self.quote_asset, +(reserved - fill_sum), -reserved)
                    self._update_wallet(self.base_asset, +(fill_qty - fee), D(0))
                else:
                    fee = fill_sum * self.buy_fee_rate
                    fee_asset = self.quote_asset
                    reserved = fill_qty * limit_price * (D(1) + self.buy_fee_rate)
                    self._update_wallet(self.quote_asset, +(reserved - fill_sum - fee), -reserved)
                    self._update_wallet(self.base_asset, +fill_qty, D(0))

                new_exec = prev_exec + fill_qty
                new_sum = D(r["executed_sum"]) + fill_sum
                new_fee = D(r["fee_amount"]) + fee
                done = (orig_qty - new_exec) < self.step
                self.store.conn.execute(
                    """UPDATE paper_orders
                       SET executed_qty=?, executed_sum=?, fee_amount=?, fee_asset=?,
                           status=?, active=?, updated_at=?
                       WHERE bot_id=? AND client_order_id=?""",
                    (
                        str(new_exec), str(new_sum), str(new_fee), fee_asset,
                        "FILLED" if done else "PARTIALLY_FILLED", 0 if done else 1,
                        now_iso(), self.bot_id, r["client_order_id"],
                    ),
                )
                self.store.conn.commit()
                log.info("[%s][PAPER FILL] BUY %s qty=%s @ %s", self.bot_id, r["client_order_id"], fill_qty, fill_price)

            elif side == "SELL" and best_bid >= limit_price:
                avail = sum((lv["quantity"] for lv in book["bids"] if lv["price"] >= limit_price), D(0))
                fill_qty = floor_step(min(remaining, avail), self.step)
                if fill_qty <= 0:
                    continue
                fill_price = max(limit_price, best_bid)
                fill_sum = fill_qty * fill_price
                fee = fill_sum * self.sell_fee_rate
                self._update_wallet(self.base_asset, D(0), -fill_qty)
                self._update_wallet(self.quote_asset, +(fill_sum - fee), D(0))

                new_exec = prev_exec + fill_qty
                new_sum = D(r["executed_sum"]) + fill_sum
                new_fee = D(r["fee_amount"]) + fee
                done = (orig_qty - new_exec) < self.step
                self.store.conn.execute(
                    """UPDATE paper_orders
                       SET executed_qty=?, executed_sum=?, fee_amount=?, fee_asset=?,
                           status=?, active=?, updated_at=?
                       WHERE bot_id=? AND client_order_id=?""",
                    (
                        str(new_exec), str(new_sum), str(new_fee), self.quote_asset,
                        "FILLED" if done else "PARTIALLY_FILLED", 0 if done else 1,
                        now_iso(), self.bot_id, r["client_order_id"],
                    ),
                )
                self.store.conn.commit()
                log.info("[%s][PAPER FILL] SELL %s qty=%s @ %s", self.bot_id, r["client_order_id"], fill_qty, fill_price)

    def open_orders(self) -> dict:
        rows = self.store.conn.execute(
            "SELECT * FROM paper_orders WHERE bot_id=? AND active=1", (self.bot_id,)
        ).fetchall()
        return {r["client_order_id"]: self._row_to_order(r) for r in rows}

    def get_order(self, client_order_id: str) -> dict:
        r = self.store.conn.execute(
            "SELECT * FROM paper_orders WHERE bot_id=? AND client_order_id=?",
            (self.bot_id, client_order_id),
        ).fetchone()
        if not r:
            raise RuntimeError(f"Paper order not found: {client_order_id}")
        return self._row_to_order(r)

    def cancel_order(self, client_order_id: str):
        r = self.store.conn.execute(
            "SELECT * FROM paper_orders WHERE bot_id=? AND client_order_id=?",
            (self.bot_id, client_order_id),
        ).fetchone()
        if not r or not r["active"]:
            return
        remaining = D(r["quantity"]) - D(r["executed_qty"])
        if remaining > 0:
            if r["side"] == "BUY":
                refund = remaining * D(r["price"])
                if self.fee_mode == "QUOTE":
                    refund *= (D(1) + self.buy_fee_rate)
                self._update_wallet(self.quote_asset, +refund, -refund)
            else:
                self._update_wallet(self.base_asset, +remaining, -remaining)
        self.store.conn.execute(
            "UPDATE paper_orders SET status='CANCELED', active=0, updated_at=? WHERE bot_id=? AND client_order_id=?",
            (now_iso(), self.bot_id, client_order_id),
        )
        self.store.conn.commit()


# ---------------------------------------------------------------------------
# Multi-Grid Engine v6 (Phase 1 + Phase 2 + Phase 3 Complete)
# ---------------------------------------------------------------------------
class MultiGridEngine:
    def __init__(self):
        self.api = WallexAPI(API_KEY)
        self.store = MultiStore(DB_PATH)
        self.markets = {}
        self.account_fees = {}
        self._last_markets_sync = 0.0
        self._last_balances_sync = 0.0
        self._last_tg_poll = 0.0
        self._tg_offset = 0
        self._reconciled_bots = set()

        self._sync_markets_and_fees(force=True)
        self.store.seed_default_bot_if_empty()
        self._sync_live_balances(force=True)
        log.info(
            "Wallex Multi-Grid Engine v6 ready | api_key=%s | markets=%s | bots=%s",
            "CONNECTED" if bool(API_KEY) else "NONE",
            len(self.markets),
            len(self.store.all_bots()),
        )

    def _tg_creds(self):
        pr = self.store.get_portfolio_risk()
        tk = (pr.get("telegram_token") or TELEGRAM_BOT_TOKEN).strip()
        cid = (pr.get("telegram_chat_id") or TELEGRAM_CHAT_ID).strip()
        return tk, cid

    def _notify(self, text: str):
        tk, cid = self._tg_creds()
        if tk and cid:
            send_telegram(text, tk, cid)

    def _poll_telegram_commands(self):
        """Interactive two-way Telegram bot: /status, /balances, /pause <id>, /resume <id>, /stopall."""
        tk, cid = self._tg_creds()
        if not tk or not cid:
            return
        now = time.monotonic()
        if (now - self._last_tg_poll) < 6:
            return
        self._last_tg_poll = now
        try:
            url = f"https://api.telegram.org/bot{tk}/getUpdates?timeout=0&offset={self._tg_offset}"
            raw = urllib.request.urlopen(url, timeout=6).read().decode("utf-8")
            updates = json.loads(raw).get("result", [])
            for upd in updates:
                self._tg_offset = max(self._tg_offset, int(upd["update_id"]) + 1)
                msg = upd.get("message") or {}
                if str((msg.get("chat") or {}).get("id", "")) != str(cid):
                    continue
                txt = str(msg.get("text") or "").strip()
                if not txt.startswith("/"):
                    continue
                parts = txt.split()
                cmd = parts[0].lower()
                if cmd == "/status":
                    lines = ["📊 وضعیت ربات‌های والکس گرید:"]
                    for b in self.store.all_bots():
                        ab, ls, er = self.store.counts_for_bot(b["bot_id"])
                        _, pnl = self.store.realized_pnl_summary(b["bot_id"])
                        lines.append(
                            f"• {b['bot_id']} ({b['symbol']} | {b['mode']} | {b['status']}): "
                            f"Buys={ab}, Sells={ls}, PnL={pnl:+.4f} {b['quote_asset']}"
                        )
                    self._notify("\n".join(lines))
                elif cmd == "/balances":
                    usdt = self.store.get_live_free("USDT")
                    tmn = self.store.get_live_free("TMN")
                    self._notify(f"💰 موجودی آزاد والکس:\nUSDT: {usdt:.2f}\nTMN: {tmn:,.0f}")
                elif cmd == "/pause" and len(parts) > 1:
                    self.store.set_bot_status(parts[1], "PAUSED")
                    self.store.add_audit(parts[1], "TELEGRAM_PAUSE", "Paused via Telegram")
                    self._notify(f"⏸ ربات {parts[1]} متوقف موقت شد.")
                elif cmd == "/resume" and len(parts) > 1:
                    self.store.set_bot_status(parts[1], "RUNNING")
                    self.store.add_audit(parts[1], "TELEGRAM_RESUME", "Resumed via Telegram")
                    self._notify(f"▶️ ربات {parts[1]} دوباره فعال شد.")
                elif cmd == "/stopall":
                    self._global_emergency_stop("Telegram /stopall")
                    self._notify("🛑 توقف اضطراری کل سبد اجرا شد.")
        except Exception:
            log.debug("Telegram poll skipped", exc_info=True)

    def _sync_markets_and_fees(self, force: bool = False):
        now = time.monotonic()
        if not force and (now - self._last_markets_sync) < 300:
            return
        try:
            self.markets = self.api.all_markets()
            self._last_markets_sync = now
            catalog = {}
            for sym, info in self.markets.items():
                qa = info.get("quoteAsset", "")
                if qa not in ("USDT", "TMN"):
                    continue
                stats = info.get("stats") or {}
                catalog[sym] = {
                    "symbol": sym,
                    "baseAsset": info.get("baseAsset", ""),
                    "quoteAsset": qa,
                    "faName": info.get("faName", sym),
                    "tickSize": int(info.get("tickSize", 2)),
                    "stepSize": int(info.get("stepSize", 8)),
                    "minQty": str(info.get("minQty", "0")),
                    "minNotional": str(info.get("minNotional", "0")),
                    "lastPrice": str(stats.get("lastPrice", "0")),
                    "vol24h": str(stats.get("24h_quoteVolume", "0")),
                    "curated": sym in CURATED_USDT_PAIRS or sym in CURATED_TMN_PAIRS,
                }
            self.store.set_meta("markets_catalog", json.dumps(catalog, ensure_ascii=False))
        except Exception:
            log.exception("Failed syncing Wallex /v1/markets")

        if API_KEY:
            try:
                self.account_fees = self.api.fees()
                self.store.set_meta("account_fees", json.dumps({
                    s: {"maker": str(v["maker"]), "taker": str(v["taker"])}
                    for s, v in self.account_fees.items()
                }))
            except Exception:
                log.exception("Failed syncing Wallex /v1/account/fee")

    def _sync_live_balances(self, force: bool = False):
        if not API_KEY:
            return
        now = time.monotonic()
        if not force and (now - self._last_balances_sync) < 12:
            return
        try:
            bals = self.api.balances()
            self.store.save_live_balances(bals)
            self._last_balances_sync = now
        except Exception:
            log.exception("Failed syncing Wallex /v1/account/balances")

    def _bot_tag(self, bot_id: str) -> str:
        return (re.sub(r"[^A-Za-z0-9]", "", bot_id).upper()[:8]) or "BOT"

    def _market_spec(self, symbol: str):
        m = self.markets.get(symbol)
        if not m:
            raise RuntimeError(f"Market {symbol} not found on Wallex")
        tick_prec = int(m.get("tickSize", 2))
        step_prec = int(m.get("stepSize", 8))
        return {
            "tick_prec": tick_prec,
            "step_prec": step_prec,
            "tick": D(1).scaleb(-tick_prec),
            "step": D(1).scaleb(-step_prec),
            "min_qty": D(m.get("minQty", "0")),
            "min_notional": D(m.get("minNotional", "0")),
        }

    @staticmethod
    def order_is_active(order: dict) -> bool:
        return bool(order.get("active")) and order.get("status") not in (
            "FILLED", "CANCELED", "REJECTED", "EXPIRED"
        )

    def _global_emergency_stop(self, source: str):
        total_canceled = 0
        for b in self.store.all_bots():
            self.store.set_bot_status(b["bot_id"], "PAUSED")
            total_canceled += self._cancel_all_open_buys(b)
        self.store.add_audit(None, "GLOBAL_EMERGENCY_STOP", f"{source}: paused all bots, canceled {total_canceled} buys")
        log.warning("GLOBAL EMERGENCY STOP (%s): canceled %s buys", source, total_canceled)
        return total_canceled

    def _process_commands(self):
        for cmd in self.store.pending_commands():
            cid, bot_id, action = cmd["id"], cmd["bot_id"], cmd["action"]
            try:
                if action == "GLOBAL_EMERGENCY_STOP":
                    n = self._global_emergency_stop("Dashboard Kill Switch")
                    self._notify(f"🛑 توقف اضطراری کل سبد: {n} سفارش خرید باز لغو شد.")
                    self.store.finish_command(cid, "DONE", f"Paused all bots; canceled {n} buys")
                    continue

                bot = self.store.get_bot(bot_id)
                if not bot:
                    self.store.finish_command(cid, "DONE", "Bot not found")
                    continue

                if action in ("EMERGENCY_STOP", "CANCEL_ALL_BUYS"):
                    if action == "EMERGENCY_STOP":
                        self.store.set_bot_status(bot_id, "PAUSED")
                    canceled = self._cancel_all_open_buys(bot)
                    msg = f"{action}: canceled {canceled} open buys"
                    self.store.add_audit(bot_id, action, msg)
                    if bot["telegram_alerts"]:
                        self._notify(f"🛑 [{bot_id}] {msg}")
                    self.store.finish_command(cid, "DONE", msg)
                elif action == "RECONCILE":
                    self._reconciled_bots.discard(bot_id)
                    self._reconcile_live_bot(bot)
                    self.store.add_audit(bot_id, "RECONCILE", "Reconciled with Wallex exchange")
                    self.store.finish_command(cid, "DONE", "Reconciled")
                elif action == "RESET_PAPER":
                    if bot["mode"] != "PAPER":
                        self.store.finish_command(cid, "ERROR", "Only allowed in PAPER mode")
                    else:
                        self.store.wipe_bot_runtime_data(bot_id)
                        self.store.set_bot_error(bot_id, None)
                        self.store.add_audit(bot_id, "RESET_PAPER", "Paper bot reset to initial balance")
                        self.store.finish_command(cid, "DONE", "Paper reset")
                elif action == "DELETE_BOT":
                    self._cancel_all_open_buys(bot)
                    self.store.delete_bot_all(bot_id)
                    self.store.add_audit(bot_id, "DELETE_BOT", f"Deleted bot {bot['symbol']}")
                    self.store.finish_command(cid, "DONE", "Deleted")
                else:
                    self.store.finish_command(cid, "ERROR", f"Unknown action: {action}")
            except Exception as exc:
                log.exception("Command %s failed for %s", action, bot_id)
                self.store.finish_command(cid, "ERROR", str(exc)[:250])

    def _cancel_all_open_buys(self, bot: dict) -> int:
        spec = self._market_spec(bot["symbol"])
        paper = BotPaperExchange(self.store, bot, spec["step"]) if bot["mode"] == "PAPER" else None
        canceled = 0
        for g in self.store.bot_subgrids(bot["bot_id"]):
            if g["state"] in ("BUY_PENDING", "BUY_SUBMITTING") and g.get("buy_id"):
                try:
                    if paper:
                        paper.cancel_order(g["buy_id"])
                    else:
                        self.api.cancel_order(g["buy_id"])
                    order = paper.get_order(g["buy_id"]) if paper else self.api.get_order(g["buy_id"])
                    if D(order.get("executedQty", "0")) > 0:
                        self._create_sell_for_fills(bot, spec, paper, g, order)
                    else:
                        self.store.save_subgrid(
                            bot["bot_id"], g["grid_id"], g["subgrid_index"], g["main_grid_index"],
                            g["limit_price"], "READY", buy_id=None, buy_created_at=None,
                            committed_quote="0", note="Canceled by command",
                        )
                    canceled += 1
                except Exception:
                    log.exception("[%s] Cancel buy failed: %s", bot["bot_id"], g["buy_id"])
        return canceled

    def _reconcile_live_bot(self, bot: dict):
        if bot["mode"] != "LIVE":
            return
        bot_id = bot["bot_id"]
        spec = self._market_spec(bot["symbol"])
        open_map = self.api.open_orders(bot["symbol"])
        for g in self.store.bot_subgrids(bot_id):
            if g["state"] == "BUY_SUBMITTING" and g.get("buy_id"):
                if g["buy_id"] in open_map:
                    self.store.save_subgrid(
                        bot_id, g["grid_id"], g["subgrid_index"], g["main_grid_index"],
                        g["limit_price"], "BUY_PENDING", note="Reconciled open buy",
                    )
                else:
                    try:
                        order = self.api.get_order(g["buy_id"])
                        if order.get("clientOrderId"):
                            self._handle_closed_buy(bot, spec, None, g, order)
                        else:
                            self.store.save_subgrid(
                                bot_id, g["grid_id"], g["subgrid_index"], g["main_grid_index"],
                                g["limit_price"], "READY", buy_id=None, committed_quote="0",
                                note="Not found on exchange; unlocked",
                            )
                    except Exception:
                        log.warning("[%s] Reconcile skipped for %s", bot_id, g["buy_id"])
        self._reconciled_bots.add(bot_id)

    def _compute_net_bought(self, bot: dict, order: dict, executed_qty: Decimal, executed_sum: Decimal):
        fills = order.get("fills") or []
        base_fee, quote_fee = D(0), D(0)
        if fills:
            for f in fills:
                fv = D(f.get("fee", "0"))
                fa = str(f.get("feeAsset", "")).upper()
                if fa == bot["base_asset"]:
                    base_fee += fv
                elif fa == bot["quote_asset"]:
                    quote_fee += fv
        else:
            if bot["fee_mode"] == "BASE_ON_BUY":
                base_fee = executed_qty * D(bot["buy_fee_rate"])
            else:
                quote_fee = executed_sum * D(bot["buy_fee_rate"])
        return max(D(0), executed_qty - base_fee), base_fee, quote_fee

    def _handle_closed_buy(self, bot: dict, spec: dict, paper, g: dict, order: dict):
        if D(order.get("executedQty", "0")) <= 0:
            self.store.save_subgrid(
                bot["bot_id"], g["grid_id"], g["subgrid_index"], g["main_grid_index"],
                g["limit_price"], "READY", buy_id=None, buy_created_at=None,
                committed_quote="0", note="Buy canceled with zero fill",
            )
            return
        self._create_sell_for_fills(bot, spec, paper, g, order)

    def _create_sell_for_fills(self, bot: dict, spec: dict, paper, g: dict, order: dict):
        bot_id = bot["bot_id"]
        executed_qty = D(order.get("executedQty", "0"))
        executed_sum = D(order.get("executedSum", "0"))
        avg_buy = executed_sum / executed_qty if executed_sum > 0 else D(order.get("executedPrice", "0"))
        if avg_buy <= 0:
            self.store.save_subgrid(
                bot_id, g["grid_id"], g["subgrid_index"], g["main_grid_index"],
                g["limit_price"], "ERROR", note="Cannot determine avg buy price",
            )
            return

        net_base, base_fee, quote_fee = self._compute_net_bought(bot, order, executed_qty, executed_sum)
        total_cost = executed_sum + quote_fee
        sell_fee_rate = D(bot["sell_fee_rate"])
        sell_mode = bot.get("sell_target_mode") or "PCT"

        if sell_mode == "STEPS":
            n_steps = max(1, int(bot.get("sell_target_steps") or 2))
            if (bot.get("grid_type") or "ARITHMETIC") == "GEOMETRIC":
                step_ratio = D(1) + D(bot.get("geo_step_pct") or "0.5") / D(100)
                target_sell = ceil_step(avg_buy * (step_ratio ** n_steps), spec["tick"])
            else:
                target_sell = ceil_step(avg_buy + D(bot["subgrid_size"]) * D(n_steps), spec["tick"])
            sell_qty = floor_step(net_base, spec["step"])
        else:
            profit_pct = D(bot["target_net_profit_pct"])
            desired_net = total_cost * (D(1) + profit_pct / D(100))
            if (bot.get("profit_asset_mode") or "QUOTE") == "BASE":
                # Keep profit in base coin: sell only enough base to recover original cost + sell fee
                target_sell = ceil_step(desired_net / (net_base * (D(1) - sell_fee_rate)), spec["tick"])
                recover_qty = total_cost / (target_sell * (D(1) - sell_fee_rate))
                sell_qty = floor_step(min(net_base, recover_qty), spec["step"])
            else:
                sell_qty = floor_step(net_base, spec["step"])
                if sell_qty <= 0:
                    sell_qty = D(0)
                target_sell = ceil_step(desired_net / (sell_qty * (D(1) - sell_fee_rate)), spec["tick"]) if sell_qty > 0 else D(0)

        if sell_qty < spec["min_qty"] or sell_qty * target_sell < spec["min_notional"]:
            self.store.save_subgrid(
                bot_id, g["grid_id"], g["subgrid_index"], g["main_grid_index"],
                g["limit_price"], "ERROR", buy_avg_price=str(avg_buy),
                bought_qty=str(executed_qty), net_bought_qty=str(net_base),
                buy_quote_spent=str(total_cost), committed_quote=str(total_cost),
                note="Sell qty/notional below Wallex minimum; locked",
            )
            return

        self.store.record_trade(
            bot_id, bot["mode"], bot["symbol"], g["grid_id"], g["cycle_no"], "BUY",
            avg_buy, executed_qty, executed_sum,
            base_fee if base_fee > 0 else quote_fee,
            bot["base_asset"] if base_fee > 0 else bot["quote_asset"],
            bot["quote_asset"],
        )

        tag = self._bot_tag(bot_id)
        sell_cid = f"G{tag}-S-{g['subgrid_index']}-{g['cycle_no']}"
        price_str = fmt_dec(target_sell, spec["tick_prec"])
        qty_str = fmt_dec(sell_qty, spec["step_prec"])

        try:
            so = paper.create_limit("SELL", target_sell, sell_qty, sell_cid) if paper else self.api.create_limit(
                bot["symbol"], "SELL", price_str, qty_str, sell_cid
            )
            ret_sid = so.get("clientOrderId", sell_cid)
            self.store.save_subgrid(
                bot_id, g["grid_id"], g["subgrid_index"], g["main_grid_index"],
                g["limit_price"], "SELL_PENDING", sell_id=ret_sid,
                buy_avg_price=str(avg_buy), bought_qty=str(executed_qty),
                net_bought_qty=str(net_base), buy_quote_spent=str(total_cost),
                sell_qty=str(sell_qty), sell_price=str(target_sell),
                committed_quote=str(total_cost), note="Locked until sell fills",
            )
            log.info("[%s][%s] LOCKED %s -> SELL @ %s qty=%s", bot_id, bot["mode"], g["grid_id"], price_str, qty_str)
            if bot["telegram_alerts"]:
                self._notify(f"🟢 [{bot['mode']}] {bot['symbol']} خرید @ {avg_buy:.2f}\n🔒 فروش ثبت شد @ {price_str}")
        except Exception as exc:
            self.store.save_subgrid(
                bot_id, g["grid_id"], g["subgrid_index"], g["main_grid_index"],
                g["limit_price"], "ERROR", buy_avg_price=str(avg_buy),
                bought_qty=str(executed_qty), net_bought_qty=str(net_base),
                buy_quote_spent=str(total_cost), committed_quote=str(total_cost),
                note=f"Sell failed: {str(exc)[:140]}",
            )
            log.exception("[%s] Failed placing SELL for %s", bot_id, g["grid_id"])
            if bot["telegram_alerts"]:
                self._notify(f"🚨 [{bot['mode']}] خطای ثبت فروش {bot['symbol']}: {exc}")

    def _candidate_levels(self, bot: dict, lower: Decimal, upper: Decimal, spec: dict) -> list:
        """
        Return list of (subgrid_index, level_price, depth_step) ordered from closest to current price downward.
        Supports both ARITHMETIC (fixed quote step) and GEOMETRIC (percentage step).
        """
        gtype = (bot.get("grid_type") or "ARITHMETIC").upper()
        anchor = D(bot["grid_anchor"])
        if gtype == "GEOMETRIC":
            pct = float(D(bot.get("geo_step_pct") or "0.5")) / 100.0
            ratio = 1.0 + max(0.0005, pct)
            base_ref = float(anchor) if anchor > 0 else 1.0
            lo_f = max(float(spec["tick"]), float(lower))
            up_f = max(lo_f, float(upper))
            first_idx = math.ceil(math.log(lo_f / base_ref) / math.log(ratio))
            last_idx = math.floor(math.log(up_f / base_ref) / math.log(ratio))
            out = []
            for depth, idx in enumerate(range(last_idx, first_idx - 1, -1)):
                lvl = floor_step(D(base_ref * (ratio ** idx)), spec["tick"])
                if lower <= lvl <= upper and lvl > 0:
                    out.append((idx, lvl, depth))
            return out
        else:
            sub_size = D(bot["subgrid_size"])
            first_idx = int(((lower - anchor) / sub_size).to_integral_value(rounding=ROUND_UP))
            last_idx = int(((upper - anchor) / sub_size).to_integral_value(rounding=ROUND_DOWN))
            out = []
            for depth, idx in enumerate(range(last_idx, first_idx - 1, -1)):
                lvl = floor_step(anchor + D(idx) * sub_size, spec["tick"])
                if lower <= lvl <= upper and lvl > 0:
                    out.append((idx, lvl, depth))
            return out

    def _check_circuit_breakers(self, bot: dict, book: dict) -> str:
        """Return reason string if a safety circuit breaker trips, else None."""
        bid = book["best_bid"]
        spread = book["spread"]
        max_sp_pct = D(bot.get("max_spread_pct") or "0")
        if max_sp_pct > 0 and bid > 0:
            sp_pct = (spread / bid) * D(100)
            if sp_pct > max_sp_pct:
                return f"اسپرد غیرعادی ({sp_pct:.2f}% > {max_sp_pct}%)"

        crash_pct = D(bot.get("crash_guard_drop_pct") or "0")
        if crash_pct > 0 and bid > 0:
            hi_1h = self.store.recent_high_bid(bot["bot_id"], 3600)
            if hi_1h > 0:
                drop = ((hi_1h - bid) / hi_1h) * D(100)
                if drop >= crash_pct:
                    return f"فیلتر ریزش تند ({drop:.2f}% افت در ۱ ساعت ≥ {crash_pct}%)"
        return None

    def _run_bot_once(self, bot: dict):
        bot_id = bot["bot_id"]
        symbol = bot["symbol"]
        mode = bot["mode"]
        spec = self._market_spec(symbol)

        book = self.api.order_book(symbol)
        ps = bot["price_source"]
        cur_price = book["best_bid"] if ps == "BID" else (book["best_ask"] if ps == "ASK" else book["mid_price"])

        main_size = D(bot["main_grid_size"])
        cap_main = D(bot["capital_per_main_grid"])
        sub_size = D(bot["subgrid_size"])
        anchor = D(bot["grid_anchor"])
        win_ratio = D(bot["window_ratio"])
        sub_count = max(D(1), main_size / sub_size)
        base_cap_sub = cap_main / sub_count

        # Auto-compound: scale per-subgrid capital proportionally to realized profit
        n_sells, total_pnl = self.store.realized_pnl_summary(bot_id)
        if bot.get("auto_compound") and total_pnl > 0 and cap_main > 0:
            compound_mult = D(1) + (total_pnl / cap_main)
            cap_main_eff = cap_main * compound_mult
            base_cap_sub = base_cap_sub * compound_mult
        else:
            cap_main_eff = cap_main

        lower = cur_price - (main_size * win_ratio)
        upper = cur_price

        self.store.save_orderbook(bot_id, {
            "best_bid": str(book["best_bid"]),
            "best_ask": str(book["best_ask"]),
            "mid_price": str(book["mid_price"]),
            "spread": str(book["spread"]),
            "asks": [{"price": str(a["price"]), "quantity": str(a["quantity"]), "total": str(a["price"] * a["quantity"])} for a in book["asks"][:8]],
            "bids": [{"price": str(b["price"]), "quantity": str(b["quantity"]), "total": str(b["price"] * b["quantity"])} for b in book["bids"][:8]],
            "updated_at": now_iso(),
        })

        paper = BotPaperExchange(self.store, bot, spec["step"]) if mode == "PAPER" else None
        if mode == "LIVE" and bot_id not in self._reconciled_bots:
            self._reconcile_live_bot(bot)
        if mode == "PAPER":
            paper.match_against_order_book(book)

        open_map = paper.open_orders() if mode == "PAPER" else self.api.open_orders(symbol)

        # Manage existing active/locked orders (runs even if PAUSED or breaker tripped!)
        for g in self.store.bot_subgrids(bot_id):
            st = g["state"]
            if st == "BUY_PENDING" and g.get("buy_id"):
                buy_id = g["buy_id"]
                oprice = D(g["limit_price"])
                outside = oprice < lower or oprice > upper
                if buy_id in open_map and not outside:
                    continue
                if buy_id in open_map and outside:
                    try:
                        if paper:
                            paper.cancel_order(buy_id)
                        else:
                            self.api.cancel_order(buy_id)
                    except Exception:
                        log.exception("[%s] Cancel failed: %s", bot_id, buy_id)
                        continue
                try:
                    order = paper.get_order(buy_id) if paper else self.api.get_order(buy_id)
                except Exception:
                    continue
                if not self.order_is_active(order):
                    self._handle_closed_buy(bot, spec, paper, g, order)

            elif st == "SELL_PENDING" and g.get("sell_id"):
                sell_id = g["sell_id"]
                if sell_id in open_map:
                    continue
                try:
                    order = paper.get_order(sell_id) if paper else self.api.get_order(sell_id)
                except Exception:
                    continue
                executed = D(order.get("executedQty", "0"))
                exec_sum = D(order.get("executedSum", "0"))
                expected = D(g["sell_qty"] or "0")
                ostatus = order.get("status")
                if ostatus == "FILLED" or (not order.get("active") and expected > 0 and executed >= expected - spec["step"]):
                    fills = order.get("fills") or []
                    sell_fee = sum((D(f.get("fee", "0")) for f in fills), D(0)) if fills else exec_sum * D(bot["sell_fee_rate"])
                    pnl = (exec_sum - sell_fee) - D(g["buy_quote_spent"] or "0")
                    avg_sell = exec_sum / executed if executed > 0 else D(g["sell_price"] or "0")
                    self.store.record_trade(
                        bot_id, mode, symbol, g["grid_id"], g["cycle_no"], "SELL",
                        avg_sell, executed, exec_sum, sell_fee, bot["quote_asset"],
                        bot["quote_asset"], realized_pnl_quote=pnl,
                    )
                    self.store.save_subgrid(
                        bot_id, g["grid_id"], g["subgrid_index"], g["main_grid_index"],
                        g["limit_price"], "COMPLETED", buy_id=None, sell_id=None,
                        committed_quote="0", note=f"Sell filled; PnL={pnl:+.4f}",
                    )
                    log.info("[%s][%s] UNLOCKED %s | PnL %+.4f %s", bot_id, mode, g["grid_id"], pnl, bot["quote_asset"])
                    if bot["telegram_alerts"]:
                        self._notify(f"💰 [{mode}] {symbol} فروش @ {avg_sell:.2f}\nسود خالص: {pnl:+.4f} {bot['quote_asset']}")
                elif not self.order_is_active(order):
                    self.store.save_subgrid(
                        bot_id, g["grid_id"], g["subgrid_index"], g["main_grid_index"],
                        g["limit_price"], "ERROR", note=f"Sell incomplete ({ostatus})",
                    )

        # Circuit breakers check before staging new buys
        breaker = self._check_circuit_breakers(bot, book)
        if breaker != bot.get("circuit_breaker_reason"):
            self.store.set_circuit_breaker(bot_id, breaker)
            if breaker:
                self.store.add_audit(bot_id, "CIRCUIT_BREAKER", breaker)
                if bot["telegram_alerts"]:
                    self._notify(f"⚠️ [{bot_id}] خرید جدید موقتاً متوقف شد: {breaker}")

        # Stage new LIMIT BUYs
        active_buys, locked_sells, err_cnt = self.store.counts_for_bot(bot_id)
        if bot["status"] == "RUNNING" and not breaker:
            prisk = self.store.get_portfolio_risk()
            max_locked = bot.get("max_locked_sells")
            floor_p = D(bot["min_price_floor"]) if bot.get("min_price_floor") else None
            ceil_p = D(bot["max_price_ceiling"]) if bot.get("max_price_ceiling") else None
            max_budget = D(bot["max_bot_budget"]) if bot.get("max_bot_budget") else None
            weight_step = D(bot.get("order_weight_step") or "0") / D(100)

            # Portfolio-level caps for LIVE bots
            port_cap_key = "max_total_usdt_budget" if bot["quote_asset"] == "USDT" else "max_total_tmn_budget"
            port_cap = D(prisk.get(port_cap_key)) if prisk.get(port_cap_key) else None
            port_committed = self.store.total_committed_by_quote_live(bot["quote_asset"]) if mode == "LIVE" else D(0)

            base_exp_map = prisk.get("max_base_exposure") or {}
            max_base_cap = D(base_exp_map.get(bot["base_asset"])) if base_exp_map.get(bot["base_asset"]) else None
            cur_base_exp = self.store.total_base_held_across_live(bot["base_asset"]) if (mode == "LIVE" and max_base_cap) else D(0)

            if max_locked is None or locked_sells < int(max_locked):
                created = 0
                max_active = int(bot["max_active_buys"])
                max_new = int(bot["max_new_per_cycle"])
                live_free_q = self.store.get_live_free(bot["quote_asset"]) if mode == "LIVE" else None
                bot_committed = self.store.total_committed_for_bot(bot_id)

                for idx, level, depth in self._candidate_levels(bot, lower, upper, spec):
                    if created >= max_new or active_buys >= max_active:
                        break
                    if floor_p is not None and level < floor_p:
                        continue
                    if ceil_p is not None and level > ceil_p:
                        continue

                    grid_id = f"{symbol}:{idx}"
                    existing = self.store.get_subgrid(bot_id, grid_id)
                    if existing and existing["state"] in ("BUY_SUBMITTING", "BUY_PENDING", "SELL_PENDING", "ERROR"):
                        continue

                    # Optional weighted sizing: deeper subgrids scale up gently
                    weight_mult = min(D("3.0"), D(1) + weight_step * D(min(depth, 50)))
                    cap_this = base_cap_sub * weight_mult

                    main_idx = int(((level - anchor) / main_size).to_integral_value(rounding=ROUND_DOWN))
                    if self.store.committed_for_main_grid(bot_id, main_idx) + cap_this > cap_main_eff:
                        continue

                    qty = floor_step(cap_this / level, spec["step"])
                    if qty * level < spec["min_notional"] and cap_this >= spec["min_notional"]:
                        qty = ceil_step(spec["min_notional"] / level, spec["step"])
                    notional = qty * level
                    if qty < spec["min_qty"] or notional < spec["min_notional"]:
                        continue

                    if max_budget is not None and bot_committed + notional > max_budget:
                        break
                    if mode == "LIVE":
                        if port_cap is not None and port_committed + notional > port_cap:
                            break
                        if max_base_cap is not None and cur_base_exp + qty > max_base_cap:
                            break
                        if live_free_q is not None and live_free_q < notional:
                            break

                    next_cycle = (int(existing["cycle_no"]) + 1) if existing else 1
                    buy_cid = f"G{self._bot_tag(bot_id)}-B-{idx}-{next_cycle}"
                    price_str = fmt_dec(level, spec["tick_prec"])
                    qty_str = fmt_dec(qty, spec["step_prec"])

                    self.store.save_subgrid(
                        bot_id, grid_id, idx, main_idx, price_str, "BUY_SUBMITTING",
                        cycle_no=next_cycle, buy_id=buy_cid, sell_id=None,
                        buy_created_at=now_iso(), committed_quote=str(notional),
                        note="Submitting buy",
                    )
                    try:
                        if paper:
                            o = paper.create_limit("BUY", level, qty, buy_cid)
                        else:
                            o = self.api.create_limit(symbol, "BUY", price_str, qty_str, buy_cid)
                            if live_free_q is not None:
                                live_free_q -= notional
                            port_committed += notional
                        self.store.save_subgrid(
                            bot_id, grid_id, idx, main_idx, price_str, "BUY_PENDING",
                            cycle_no=next_cycle, buy_id=o.get("clientOrderId", buy_cid),
                            buy_created_at=now_iso(), committed_quote=str(notional),
                            note="Limit buy active",
                        )
                        created += 1
                        active_buys += 1
                        bot_committed += notional
                    except Exception as exc:
                        if paper:
                            self.store.save_subgrid(
                                bot_id, grid_id, idx, main_idx, price_str, "READY",
                                cycle_no=next_cycle, buy_id=None, committed_quote="0",
                                note=f"Paper skipped: {str(exc)[:90]}",
                            )
                            break
                        log.exception("[%s] LIVE buy error for %s", bot_id, grid_id)
                        self.store.set_bot_error(bot_id, str(exc)[:200])
                        break

        # Snapshot telemetry
        active_buys, locked_sells, err_cnt = self.store.counts_for_bot(bot_id)
        n_sells, total_pnl = self.store.realized_pnl_summary(bot_id)
        if paper:
            w = paper.wallet()
            q_free, q_locked = w[bot["quote_asset"]]["free"], w[bot["quote_asset"]]["locked"]
            b_free, b_locked = w[bot["base_asset"]]["free"], w[bot["base_asset"]]["locked"]
        else:
            budget = D(bot["max_bot_budget"]) if bot.get("max_bot_budget") else self.store.get_live_free(bot["quote_asset"])
            committed = self.store.total_committed_for_bot(bot_id)
            q_locked = committed
            q_free = max(D(0), budget - committed)
            b_free = D(0)
            b_locked = self.store.total_base_held_by_bot(bot_id)

        self.store.record_snapshot(
            bot_id, mode, symbol, ps,
            book["best_bid"], book["best_ask"], book["mid_price"], book["spread"],
            lower, upper, active_buys, locked_sells, err_cnt,
            n_sells, total_pnl, q_free, q_locked, b_free, b_locked,
        )
        self.store.set_bot_error(bot_id, None)

    def once(self):
        self._sync_markets_and_fees(force=False)
        self._sync_live_balances(force=False)
        self._poll_telegram_commands()
        self._process_commands()

        for bot in self.store.all_bots():
            if bot["status"] == "STOPPED":
                continue
            try:
                self._run_bot_once(bot)
            except Exception as exc:
                log.exception("Bot %s cycle error", bot["bot_id"])
                self.store.set_bot_error(bot["bot_id"], str(exc)[:220])

        self.store.set_meta("heartbeat", now_iso())

    def run(self, max_cycles: int = 0):
        lock = ProcessLock(LOCK_PATH)
        lock.acquire()
        cycle = 0
        try:
            while True:
                cycle += 1
                try:
                    self.once()
                except Exception:
                    log.exception("Engine cycle #%s error", cycle)
                if max_cycles > 0 and cycle >= max_cycles:
                    break
                time.sleep(POLL_SECONDS)
        except KeyboardInterrupt:
            log.info("Engine interrupted.")
        finally:
            lock.release()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Wallex Multi-Grid Bot Engine v6")
    parser.add_argument("--cycles", type=int, default=0)
    args = parser.parse_args()
    MultiGridEngine().run(max_cycles=args.cycles)
