import os
import sys
import time
import json
import sqlite3
import logging
import argparse
from decimal import Decimal, ROUND_DOWN, ROUND_UP
from datetime import datetime, timezone

from logging.handlers import RotatingFileHandler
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

LOG_PATH = os.getenv("LOG_PATH", "wallex_grid_v4.log")
_handlers = [logging.StreamHandler()]
try:
    _handlers.append(RotatingFileHandler(LOG_PATH, maxBytes=2_000_000, backupCount=3, encoding="utf-8"))
except OSError:
    pass
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=_handlers,
)
log = logging.getLogger("wallex-grid-v4")


def D(value) -> Decimal:
    return Decimal(str(value))


def env_decimal(name: str, default) -> Decimal:
    return D(os.getenv(name, str(default)))


def floor_step(value: Decimal, step: Decimal) -> Decimal:
    return (value / step).to_integral_value(rounding=ROUND_DOWN) * step


def ceil_step(value: Decimal, step: Decimal) -> Decimal:
    return (value / step).to_integral_value(rounding=ROUND_UP) * step


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
BOT_MODE = os.getenv("BOT_MODE", "PAPER").strip().upper()
if BOT_MODE not in ("PAPER", "LIVE"):
    raise SystemExit("BOT_MODE must be PAPER or LIVE")

API_KEY = os.getenv("WALLEX_API_KEY", "").strip()
BASE_URL = os.getenv("WALLEX_BASE_URL", "https://api.wallex.ir").rstrip("/")
SYMBOL = os.getenv("SYMBOL", "BTCUSDT").strip().upper()
DISABLE_SYSTEM_PROXY = os.getenv("DISABLE_SYSTEM_PROXY", "true").lower() in ("1", "true", "yes")
ORDERBOOK_PRICE_SOURCE = os.getenv("ORDERBOOK_PRICE_SOURCE", "BID").strip().upper()
if ORDERBOOK_PRICE_SOURCE not in ("BID", "MID", "ASK"):
    raise SystemExit("ORDERBOOK_PRICE_SOURCE must be BID, MID, or ASK")

MAIN_GRID_SIZE = env_decimal("MAIN_GRID_SIZE", 10000)
CAPITAL_PER_MAIN_GRID = env_decimal("CAPITAL_PER_MAIN_GRID", 1000)
GRID_ANCHOR = env_decimal("GRID_ANCHOR", 0)

_raw_subgrid = os.getenv("SUBGRID_SIZE", "100").strip().lower()
if _raw_subgrid == "auto":
    SUBGRID_SIZE = MAIN_GRID_SIZE / CAPITAL_PER_MAIN_GRID
else:
    SUBGRID_SIZE = D(_raw_subgrid)

SUBGRID_COUNT = MAIN_GRID_SIZE / SUBGRID_SIZE
if SUBGRID_COUNT != SUBGRID_COUNT.to_integral_value():
    raise SystemExit("MAIN_GRID_SIZE must be evenly divisible by SUBGRID_SIZE")
SUBGRID_COUNT = int(SUBGRID_COUNT)
CAPITAL_PER_SUBGRID = CAPITAL_PER_MAIN_GRID / D(SUBGRID_COUNT)

TARGET_NET_PROFIT_PCT = env_decimal("TARGET_NET_PROFIT_PCT", "1.0")
BUY_FEE_RATE = env_decimal("BUY_FEE_RATE", "0.0025")
SELL_FEE_RATE = env_decimal("SELL_FEE_RATE", "0.0025")
FEE_MODE = os.getenv("FEE_MODE", "BASE_ON_BUY").strip().upper()
if FEE_MODE not in ("BASE_ON_BUY", "QUOTE"):
    raise SystemExit("FEE_MODE must be BASE_ON_BUY or QUOTE")

PAPER_INITIAL_USDT = env_decimal("PAPER_INITIAL_USDT", "2000")

POLL_SECONDS = float(os.getenv("POLL_SECONDS", "3"))
BUY_ORDER_TIMEOUT_SECONDS = int(os.getenv("BUY_ORDER_TIMEOUT_SECONDS", "0"))
MAX_ACTIVE_BUY_ORDERS = int(os.getenv("MAX_ACTIVE_BUY_ORDERS", "50"))
MAX_NEW_ORDERS_PER_CYCLE = int(os.getenv("MAX_NEW_ORDERS_PER_CYCLE", "5"))
HTTP_TIMEOUT_SECONDS = int(os.getenv("HTTP_TIMEOUT_SECONDS", "15"))
DB_PATH = os.getenv("DB_PATH", "wallex_grid_v4.sqlite3")
LOCK_PATH = os.getenv("LOCK_PATH", "wallex_grid_v4.lock")

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

if BOT_MODE == "LIVE" and not API_KEY:
    raise SystemExit("WALLEX_API_KEY is required when BOT_MODE=LIVE")
if MAIN_GRID_SIZE <= 0 or CAPITAL_PER_MAIN_GRID <= 0 or SUBGRID_SIZE <= 0 or TARGET_NET_PROFIT_PCT <= 0:
    raise SystemExit("Grid sizes, capital, and target profit must be positive")
if not (0 <= BUY_FEE_RATE < 1 and 0 <= SELL_FEE_RATE < 1):
    raise SystemExit("Fee rates must be between 0 and 1")
if POLL_SECONDS <= 0 or MAX_ACTIVE_BUY_ORDERS < 1 or MAX_NEW_ORDERS_PER_CYCLE < 1:
    raise SystemExit("Polling and order limits must be positive")


# ---------------------------------------------------------------------------
# Single-instance process lock (cross-platform: Windows + Linux)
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
            # Check if stale PID
            stale = False
            try:
                with open(self.path, "r", encoding="utf-8") as f:
                    pid_str = f.readline().strip()
                if pid_str.isdigit():
                    pid = int(pid_str)
                    if not self._pid_alive(pid):
                        stale = True
            except Exception:
                stale = False

            if stale:
                log.warning("Removing stale lock file %s", self.path)
                os.remove(self.path)
                self.acquire()
            else:
                raise SystemExit(
                    f"Another bot instance appears to be running (lock file exists: {self.path})."
                )

    @staticmethod
    def _pid_alive(pid: int) -> bool:
        if pid <= 0:
            return False
        if os.name == "nt":
            try:
                import ctypes
                kernel32 = ctypes.windll.kernel32
                handle = kernel32.OpenProcess(0x1000, False, pid)
                if handle:
                    kernel32.CloseHandle(handle)
                    return True
                return False
            except Exception:
                return True
        else:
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
# Optional Telegram Notifier
# ---------------------------------------------------------------------------
def notify_telegram(text: str):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        return
    try:
        data = json.dumps({"chat_id": TELEGRAM_CHAT_ID, "text": text}).encode("utf-8")
        req = urllib.request.Request(
            f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage",
            data=data,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        urllib.request.urlopen(req, timeout=8).read()
    except Exception:
        log.debug("Telegram notification failed", exc_info=True)


# ---------------------------------------------------------------------------
# Wallex Public + Private HTTP Client (stdlib urllib, no proxy issues)
# ---------------------------------------------------------------------------
class WallexAPI:
    def __init__(self):
        if DISABLE_SYSTEM_PROXY:
            self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        else:
            self.opener = urllib.request.build_opener()

    def request(self, method: str, path: str, params=None, body=None, private: bool = False):
        url = BASE_URL + path
        if params:
            url += "?" + urllib.parse.urlencode(params)
        headers = {
            "Content-Type": "application/json",
            "User-Agent": "WallexGridBot/4.0",
        }
        if private:
            headers["x-api-key"] = API_KEY
        data = json.dumps(body).encode("utf-8") if body is not None else None
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with self.opener.open(req, timeout=HTTP_TIMEOUT_SECONDS) as resp:
                raw = resp.read().decode("utf-8")
        except urllib.error.HTTPError as e:
            err_body = e.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"Wallex HTTP {e.code} on {method} {path}: {err_body}") from e
        payload = json.loads(raw)
        if payload.get("success") is False:
            raise RuntimeError(f"Wallex API error: {payload}")
        return payload.get("result", payload)

    def market(self) -> dict:
        result = self.request("GET", "/v1/markets")
        symbols = result.get("symbols", {})
        if SYMBOL not in symbols:
            raise RuntimeError(f"Symbol {SYMBOL} not found in Wallex /v1/markets")
        return symbols[SYMBOL]

    def order_book(self) -> dict:
        """Fetch live order book (bids & asks) from Wallex /v1/depth."""
        result = self.request("GET", "/v1/depth", params={"symbol": SYMBOL})
        asks = result.get("ask") or []
        bids = result.get("bid") or []
        if not asks or not bids:
            raise RuntimeError(f"Empty order book returned for {SYMBOL}")
        # Ensure asks sorted ascending, bids sorted descending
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

    def open_orders(self) -> dict:
        """Fetch all open orders in a single bulk API call (prevents rate-limit bans)."""
        result = self.request(
            "GET", "/v1/account/openOrders", params={"symbol": SYMBOL}, private=True
        )
        orders_list = []
        if isinstance(result, dict):
            if "orders" in result and isinstance(result["orders"], list):
                orders_list = result["orders"]
            else:
                for val in result.values():
                    if isinstance(val, list):
                        orders_list.extend(val)
        elif isinstance(result, list):
            orders_list = result
        return {o["clientOrderId"]: o for o in orders_list if o.get("clientOrderId")}

    def create_limit(self, side: str, price: Decimal, quantity: Decimal, client_id: str) -> dict:
        return self.request(
            "POST",
            "/v1/account/orders",
            body={
                "symbol": SYMBOL,
                "type": "LIMIT",
                "side": side,
                "price": str(price),
                "quantity": str(quantity),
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
# Persistent SQLite Store (Subgrids + Paper Wallet + Paper Orders + Trades)
# ---------------------------------------------------------------------------
class Store:
    def __init__(self, db_path: str):
        self.conn = sqlite3.connect(db_path, timeout=30)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA busy_timeout=30000")
        self._init_schema()

    def _init_schema(self):
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS subgrids (
                grid_id TEXT PRIMARY KEY,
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
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS paper_wallet (
                asset TEXT PRIMARY KEY,
                free TEXT NOT NULL,
                locked TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS paper_orders (
                client_order_id TEXT PRIMARY KEY,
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
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS trade_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                mode TEXT NOT NULL,
                grid_id TEXT NOT NULL,
                cycle_no INTEGER NOT NULL,
                side TEXT NOT NULL,
                price TEXT NOT NULL,
                quantity TEXT NOT NULL,
                quote_total TEXT NOT NULL,
                fee_amount TEXT NOT NULL,
                fee_asset TEXT NOT NULL,
                realized_pnl_usdt TEXT,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS bot_snapshots (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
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
                realized_pnl_usdt TEXT NOT NULL,
                usdt_free TEXT,
                usdt_locked TEXT,
                btc_free TEXT,
                btc_locked TEXT,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS bot_meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            """
        )
        self.conn.commit()

    def set_meta(self, key: str, value: str):
        self.conn.execute(
            """INSERT INTO bot_meta (key, value, updated_at) VALUES (?, ?, ?)
               ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at""",
            (key, str(value), now_iso()),
        )
        self.conn.commit()

    def record_snapshot(
        self, mode, symbol, price_source, best_bid, best_ask, mid_price, spread,
        range_lower, range_upper, active_buys, locked_sells, errors,
        completed_sells, realized_pnl_usdt,
        usdt_free=None, usdt_locked=None, btc_free=None, btc_locked=None,
    ):
        self.conn.execute(
            """INSERT INTO bot_snapshots (
                mode, symbol, price_source, best_bid, best_ask, mid_price, spread,
                range_lower, range_upper, active_buys, locked_sells, errors,
                completed_sells, realized_pnl_usdt,
                usdt_free, usdt_locked, btc_free, btc_locked, created_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                mode, symbol, price_source, str(best_bid), str(best_ask), str(mid_price),
                str(spread), str(range_lower), str(range_upper), int(active_buys),
                int(locked_sells), int(errors), int(completed_sells), str(realized_pnl_usdt),
                str(usdt_free) if usdt_free is not None else None,
                str(usdt_locked) if usdt_locked is not None else None,
                str(btc_free) if btc_free is not None else None,
                str(btc_locked) if btc_locked is not None else None,
                now_iso(),
            ),
        )
        # Keep DB compact: retain latest 2000 snapshots
        self.conn.execute(
            "DELETE FROM bot_snapshots WHERE id NOT IN (SELECT id FROM bot_snapshots ORDER BY id DESC LIMIT 2000)"
        )
        self.conn.commit()

    # --- Subgrid operations ---
    def get_subgrid(self, grid_id: str):
        row = self.conn.execute("SELECT * FROM subgrids WHERE grid_id=?", (grid_id,)).fetchone()
        return dict(row) if row else None

    def all_subgrids(self):
        return [dict(r) for r in self.conn.execute("SELECT * FROM subgrids").fetchall()]

    def active_buy_count(self) -> int:
        row = self.conn.execute(
            "SELECT COUNT(*) AS n FROM subgrids WHERE state IN ('BUY_SUBMITTING','BUY_PENDING')"
        ).fetchone()
        return int(row["n"])

    def locked_sell_count(self) -> int:
        row = self.conn.execute(
            "SELECT COUNT(*) AS n FROM subgrids WHERE state='SELL_PENDING'"
        ).fetchone()
        return int(row["n"])

    def error_count(self) -> int:
        row = self.conn.execute(
            "SELECT COUNT(*) AS n FROM subgrids WHERE state='ERROR'"
        ).fetchone()
        return int(row["n"])

    def committed_for_main_grid(self, main_index: int) -> Decimal:
        rows = self.conn.execute(
            """SELECT committed_quote FROM subgrids
               WHERE main_grid_index=?
                 AND state IN ('BUY_SUBMITTING','BUY_PENDING','SELL_PENDING','ERROR')""",
            (main_index,),
        ).fetchall()
        total = D(0)
        for r in rows:
            total += D(r["committed_quote"] or "0")
        return total

    def save_subgrid(self, grid_id, sub_index, main_index, limit_price, state, **kwargs):
        old = self.get_subgrid(grid_id) or {}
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
                grid_id, subgrid_index, main_grid_index, limit_price, state, cycle_no,
                buy_id, sell_id, buy_created_at, buy_avg_price, bought_qty, net_bought_qty,
                buy_quote_spent, sell_qty, sell_price, committed_quote, note, updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(grid_id) DO UPDATE SET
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
                grid_id, sub_index, main_index, str(limit_price), state, int(vals["cycle_no"]),
                vals["buy_id"], vals["sell_id"], vals["buy_created_at"], vals["buy_avg_price"],
                vals["bought_qty"], vals["net_bought_qty"], vals["buy_quote_spent"],
                vals["sell_qty"], vals["sell_price"], str(vals["committed_quote"]),
                vals["note"], now_iso(),
            ),
        )
        self.conn.commit()

    def record_trade(
        self, mode, grid_id, cycle_no, side, price, quantity, quote_total,
        fee_amount, fee_asset, realized_pnl_usdt=None
    ):
        self.conn.execute(
            """INSERT INTO trade_history (
                mode, grid_id, cycle_no, side, price, quantity, quote_total,
                fee_amount, fee_asset, realized_pnl_usdt, created_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
            (
                mode, grid_id, int(cycle_no), side, str(price), str(quantity),
                str(quote_total), str(fee_amount), fee_asset,
                str(realized_pnl_usdt) if realized_pnl_usdt is not None else None,
                now_iso(),
            ),
        )
        self.conn.commit()

    def realized_pnl_summary(self):
        rows = self.conn.execute(
            "SELECT realized_pnl_usdt FROM trade_history WHERE realized_pnl_usdt IS NOT NULL"
        ).fetchall()
        total = D(0)
        for r in rows:
            total += D(r["realized_pnl_usdt"])
        return len(rows), total


# ---------------------------------------------------------------------------
# Realistic Order-Book-Driven Paper Exchange
# ---------------------------------------------------------------------------
class PaperExchange:
    """
    Simulates Wallex Limit orders against LIVE Wallex Order Book (/v1/depth):
      - LIMIT BUY at price P fills only when live best_ask <= P (respecting ask volume).
      - LIMIT SELL at price P fills only when live best_bid >= P (respecting bid volume).
    """

    def __init__(self, store: Store, base_asset: str, quote_asset: str, step: Decimal):
        self.store = store
        self.base_asset = base_asset
        self.quote_asset = quote_asset
        self.step = step
        self._init_wallet()

    def _init_wallet(self):
        cur = self.store.conn.execute("SELECT COUNT(*) AS n FROM paper_wallet").fetchone()
        if int(cur["n"]) == 0:
            self.store.conn.execute(
                "INSERT INTO paper_wallet (asset, free, locked) VALUES (?, ?, '0')",
                (self.quote_asset, str(PAPER_INITIAL_USDT)),
            )
            self.store.conn.execute(
                "INSERT INTO paper_wallet (asset, free, locked) VALUES (?, '0', '0')",
                (self.base_asset,),
            )
            self.store.conn.commit()

    def wallet(self) -> dict:
        rows = self.store.conn.execute("SELECT * FROM paper_wallet").fetchall()
        return {
            r["asset"]: {"free": D(r["free"]), "locked": D(r["locked"])}
            for r in rows
        }

    def _update_wallet(self, asset: str, free_delta: Decimal, locked_delta: Decimal):
        w = self.wallet()[asset]
        new_free = w["free"] + free_delta
        new_locked = w["locked"] + locked_delta
        if new_free < D("-0.00000001") or new_locked < D("-0.00000001"):
            raise RuntimeError(
                f"Paper wallet underflow for {asset}: free={new_free}, locked={new_locked}"
            )
        new_free = max(D(0), new_free)
        new_locked = max(D(0), new_locked)
        self.store.conn.execute(
            "UPDATE paper_wallet SET free=?, locked=? WHERE asset=?",
            (str(new_free), str(new_locked), asset),
        )

    def _row_to_order_dict(self, r) -> dict:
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
        existing = self.store.conn.execute(
            "SELECT * FROM paper_orders WHERE client_order_id=?", (client_id,)
        ).fetchone()
        if existing:
            raise RuntimeError(f"Duplicate paper client_id: {client_id}")

        w = self.wallet()
        if side == "BUY":
            needed_quote = price * quantity
            if FEE_MODE == "QUOTE":
                needed_quote = needed_quote * (D(1) + BUY_FEE_RATE)
            if w[self.quote_asset]["free"] < needed_quote:
                raise RuntimeError(
                    f"Insufficient paper {self.quote_asset}: need {needed_quote:.4f}, "
                    f"free {w[self.quote_asset]['free']:.4f}"
                )
            self._update_wallet(self.quote_asset, -needed_quote, +needed_quote)
        else:
            if w[self.base_asset]["free"] < quantity:
                raise RuntimeError(
                    f"Insufficient paper {self.base_asset}: need {quantity}, "
                    f"free {w[self.base_asset]['free']}"
                )
            self._update_wallet(self.base_asset, -quantity, +quantity)

        ts = now_iso()
        self.store.conn.execute(
            """INSERT INTO paper_orders (
                client_order_id, side, price, quantity, executed_qty, executed_sum,
                fee_amount, fee_asset, status, active, created_at, updated_at
            ) VALUES (?,?,?,?,'0','0','0','', 'NEW', 1, ?, ?)""",
            (client_id, side, str(price), str(quantity), ts, ts),
        )
        self.store.conn.commit()
        return self.get_order(client_id)

    def match_against_order_book(self, book: dict):
        """
        Match active paper orders against real live Wallex order book levels.
        """
        rows = self.store.conn.execute(
            "SELECT * FROM paper_orders WHERE active=1"
        ).fetchall()
        if not rows:
            return

        best_ask = book["best_ask"]
        best_bid = book["best_bid"]

        for r in rows:
            side = r["side"]
            limit_price = D(r["price"])
            orig_qty = D(r["quantity"])
            prev_exec_qty = D(r["executed_qty"])
            remaining = orig_qty - prev_exec_qty
            if remaining <= 0:
                continue

            if side == "BUY" and best_ask <= limit_price:
                # Calculate available ask liquidity at or below limit_price
                avail_qty = sum(
                    (lvl["quantity"] for lvl in book["asks"] if lvl["price"] <= limit_price),
                    D(0),
                )
                fill_qty = floor_step(min(remaining, avail_qty), self.step)
                if fill_qty <= 0:
                    continue
                fill_price = min(limit_price, best_ask)
                fill_sum = fill_qty * fill_price

                if FEE_MODE == "BASE_ON_BUY":
                    fee = fill_qty * BUY_FEE_RATE
                    fee_asset = self.base_asset
                    net_base = fill_qty - fee
                    reserved_for_fill = fill_qty * limit_price
                    refund_quote = reserved_for_fill - fill_sum
                    self._update_wallet(self.quote_asset, +refund_quote, -reserved_for_fill)
                    self._update_wallet(self.base_asset, +net_base, D(0))
                else:
                    fee = fill_sum * BUY_FEE_RATE
                    fee_asset = self.quote_asset
                    reserved_for_fill = fill_qty * limit_price * (D(1) + BUY_FEE_RATE)
                    actual_cost = fill_sum + fee
                    refund_quote = reserved_for_fill - actual_cost
                    self._update_wallet(self.quote_asset, +refund_quote, -reserved_for_fill)
                    self._update_wallet(self.base_asset, +fill_qty, D(0))

                new_exec_qty = prev_exec_qty + fill_qty
                new_exec_sum = D(r["executed_sum"]) + fill_sum
                new_fee = D(r["fee_amount"]) + fee
                fully_filled = (orig_qty - new_exec_qty) < self.step
                new_status = "FILLED" if fully_filled else "PARTIALLY_FILLED"
                new_active = 0 if fully_filled else 1

                self.store.conn.execute(
                    """UPDATE paper_orders
                       SET executed_qty=?, executed_sum=?, fee_amount=?, fee_asset=?,
                           status=?, active=?, updated_at=?
                       WHERE client_order_id=?""",
                    (
                        str(new_exec_qty), str(new_exec_sum), str(new_fee), fee_asset,
                        new_status, new_active, now_iso(), r["client_order_id"],
                    ),
                )
                self.store.conn.commit()
                log.info(
                    "[PAPER FILL] BUY %s qty=%s @ %s (best_ask=%s) fee=%s %s status=%s",
                    r["client_order_id"], fill_qty, fill_price, best_ask,
                    f"{fee:.8f}", fee_asset, new_status,
                )

            elif side == "SELL" and best_bid >= limit_price:
                avail_qty = sum(
                    (lvl["quantity"] for lvl in book["bids"] if lvl["price"] >= limit_price),
                    D(0),
                )
                fill_qty = floor_step(min(remaining, avail_qty), self.step)
                if fill_qty <= 0:
                    continue
                fill_price = max(limit_price, best_bid)
                fill_sum = fill_qty * fill_price
                fee = fill_sum * SELL_FEE_RATE
                fee_asset = self.quote_asset
                net_quote = fill_sum - fee

                self._update_wallet(self.base_asset, D(0), -fill_qty)
                self._update_wallet(self.quote_asset, +net_quote, D(0))

                new_exec_qty = prev_exec_qty + fill_qty
                new_exec_sum = D(r["executed_sum"]) + fill_sum
                new_fee = D(r["fee_amount"]) + fee
                fully_filled = (orig_qty - new_exec_qty) < self.step
                new_status = "FILLED" if fully_filled else "PARTIALLY_FILLED"
                new_active = 0 if fully_filled else 1

                self.store.conn.execute(
                    """UPDATE paper_orders
                       SET executed_qty=?, executed_sum=?, fee_amount=?, fee_asset=?,
                           status=?, active=?, updated_at=?
                       WHERE client_order_id=?""",
                    (
                        str(new_exec_qty), str(new_exec_sum), str(new_fee), fee_asset,
                        new_status, new_active, now_iso(), r["client_order_id"],
                    ),
                )
                self.store.conn.commit()
                log.info(
                    "[PAPER FILL] SELL %s qty=%s @ %s (best_bid=%s) fee=%s %s status=%s",
                    r["client_order_id"], fill_qty, fill_price, best_bid,
                    f"{fee:.6f}", fee_asset, new_status,
                )

    def open_orders(self) -> dict:
        rows = self.store.conn.execute("SELECT * FROM paper_orders WHERE active=1").fetchall()
        return {r["client_order_id"]: self._row_to_order_dict(r) for r in rows}

    def get_order(self, client_order_id: str) -> dict:
        r = self.store.conn.execute(
            "SELECT * FROM paper_orders WHERE client_order_id=?", (client_order_id,)
        ).fetchone()
        if not r:
            raise RuntimeError(f"Paper order not found: {client_order_id}")
        return self._row_to_order_dict(r)

    def cancel_order(self, client_order_id: str):
        r = self.store.conn.execute(
            "SELECT * FROM paper_orders WHERE client_order_id=?", (client_order_id,)
        ).fetchone()
        if not r or not r["active"]:
            return

        remaining = D(r["quantity"]) - D(r["executed_qty"])
        if remaining > 0:
            if r["side"] == "BUY":
                refund = remaining * D(r["price"])
                if FEE_MODE == "QUOTE":
                    refund = refund * (D(1) + BUY_FEE_RATE)
                self._update_wallet(self.quote_asset, +refund, -refund)
            else:
                self._update_wallet(self.base_asset, +remaining, -remaining)

        self.store.conn.execute(
            "UPDATE paper_orders SET status='CANCELED', active=0, updated_at=? WHERE client_order_id=?",
            (now_iso(), client_order_id),
        )
        self.store.conn.commit()


# ---------------------------------------------------------------------------
# Main Dynamic Grid Bot Engine
# ---------------------------------------------------------------------------
class GridBot:
    def __init__(self):
        self.api = WallexAPI()
        self.store = Store(DB_PATH)
        self.market = self.api.market()
        self.base_asset = self.market.get("baseAsset", "BTC")
        self.quote_asset = self.market.get("quoteAsset", "USDT")
        self.tick = D(1).scaleb(-int(self.market["tickSize"]))
        self.step = D(1).scaleb(-int(self.market["stepSize"]))
        self.min_qty = D(self.market.get("minQty", 0))
        self.min_notional = D(self.market.get("minNotional", 0))

        self.paper = (
            PaperExchange(self.store, self.base_asset, self.quote_asset, self.step)
            if BOT_MODE == "PAPER"
            else None
        )

        # Save static config metadata for live dashboard
        self.store.set_meta("config", json.dumps({
            "mode": BOT_MODE,
            "symbol": SYMBOL,
            "base_asset": self.base_asset,
            "quote_asset": self.quote_asset,
            "price_source": ORDERBOOK_PRICE_SOURCE,
            "main_grid_size": str(MAIN_GRID_SIZE),
            "capital_per_main_grid": str(CAPITAL_PER_MAIN_GRID),
            "subgrid_size": str(SUBGRID_SIZE),
            "subgrid_count": SUBGRID_COUNT,
            "capital_per_subgrid": str(CAPITAL_PER_SUBGRID),
            "target_net_profit_pct": str(TARGET_NET_PROFIT_PCT),
            "buy_fee_rate": str(BUY_FEE_RATE),
            "sell_fee_rate": str(SELL_FEE_RATE),
            "fee_mode": FEE_MODE,
            "poll_seconds": POLL_SECONDS,
            "paper_initial_usdt": str(PAPER_INITIAL_USDT),
        }))

        log.info(
            "Started Wallex Grid Bot v4 | mode=%s | symbol=%s | price_source=ORDERBOOK_%s",
            BOT_MODE, SYMBOL, ORDERBOOK_PRICE_SOURCE,
        )
        log.info(
            "Grid config: main_grid=%s %s | capital/main_grid=%s %s | subgrid_size=%s %s | "
            "subgrids/main=%s | capital/subgrid=%s %s | fee_mode=%s",
            MAIN_GRID_SIZE, self.quote_asset, CAPITAL_PER_MAIN_GRID, self.quote_asset,
            SUBGRID_SIZE, self.quote_asset, SUBGRID_COUNT, CAPITAL_PER_SUBGRID,
            self.quote_asset, FEE_MODE,
        )
        log.info(
            "Market limits (%s): tick=%s | step=%s | minQty=%s | minNotional=%s %s",
            SYMBOL, self.tick, self.step, self.min_qty, self.min_notional, self.quote_asset,
        )
        if CAPITAL_PER_SUBGRID < self.min_notional:
            log.error(
                "CRITICAL: CAPITAL_PER_SUBGRID (%s) < Wallex minNotional (%s). "
                "Increase SUBGRID_SIZE or CAPITAL_PER_MAIN_GRID.",
                CAPITAL_PER_SUBGRID, self.min_notional,
            )

    # --- Exchange abstraction (PAPER vs LIVE) ---
    def fetch_order_book(self) -> dict:
        return self.api.order_book()

    def reference_price_from_book(self, book: dict) -> Decimal:
        if ORDERBOOK_PRICE_SOURCE == "BID":
            return book["best_bid"]
        if ORDERBOOK_PRICE_SOURCE == "ASK":
            return book["best_ask"]
        return book["mid_price"]

    def get_open_orders_map(self) -> dict:
        if BOT_MODE == "PAPER":
            return self.paper.open_orders()
        return self.api.open_orders()

    def submit_limit(self, side: str, price: Decimal, quantity: Decimal, client_id: str) -> dict:
        if BOT_MODE == "PAPER":
            return self.paper.create_limit(side, price, quantity, client_id)
        return self.api.create_limit(side, price, quantity, client_id)

    def get_order(self, client_id: str) -> dict:
        if BOT_MODE == "PAPER":
            return self.paper.get_order(client_id)
        return self.api.get_order(client_id)

    def cancel_order(self, client_id: str):
        if BOT_MODE == "PAPER":
            self.paper.cancel_order(client_id)
        else:
            self.api.cancel_order(client_id)

    # --- Grid math ---
    def grid_indices(self, price: Decimal):
        index = int(((price - GRID_ANCHOR) / SUBGRID_SIZE).to_integral_value(rounding=ROUND_DOWN))
        level = GRID_ANCHOR + D(index) * SUBGRID_SIZE
        main_index = int(((level - GRID_ANCHOR) / MAIN_GRID_SIZE).to_integral_value(rounding=ROUND_DOWN))
        return index, main_index, level

    def make_grid_id(self, index: int) -> str:
        return f"{SYMBOL}:{index}"

    def buy_client_id(self, index: int, cycle_no: int) -> str:
        return f"GB-{SYMBOL}-{index}-{cycle_no}"

    def sell_client_id(self, index: int, cycle_no: int) -> str:
        return f"GS-{SYMBOL}-{index}-{cycle_no}"

    def range_bounds(self, current_price: Decimal):
        return current_price - (MAIN_GRID_SIZE / D(2)), current_price

    def candidate_levels(self, lower: Decimal, upper: Decimal):
        first = int(((lower - GRID_ANCHOR) / SUBGRID_SIZE).to_integral_value(rounding=ROUND_UP))
        last = int(((upper - GRID_ANCHOR) / SUBGRID_SIZE).to_integral_value(rounding=ROUND_DOWN))
        return range(last, first - 1, -1)

    @staticmethod
    def order_is_active(order: dict) -> bool:
        return bool(order.get("active")) and order.get("status") not in (
            "FILLED", "CANCELED", "REJECTED", "EXPIRED"
        )

    # --- Order lifecycle ---
    def place_buy(self, index: int, level: Decimal) -> bool:
        grid_id = self.make_grid_id(index)
        existing = self.store.get_subgrid(grid_id)
        if existing and existing["state"] in ("BUY_SUBMITTING", "BUY_PENDING", "SELL_PENDING", "ERROR"):
            return False

        next_cycle = (int(existing["cycle_no"]) + 1) if existing else 1
        client_id = self.buy_client_id(index, next_cycle)
        _, main_index, _ = self.grid_indices(level)
        price = floor_step(level, self.tick)
        quantity = floor_step(CAPITAL_PER_SUBGRID / price, self.step)
        # If CAPITAL_PER_SUBGRID == minNotional (e.g. 1 USDT), floor_step yields 0.9999 < 1.
        # Bump by 1 satoshi (ceil_step) so exact $1 subgrid orders satisfy Wallex minNotional=1.
        if quantity * price < self.min_notional and CAPITAL_PER_SUBGRID >= self.min_notional:
            quantity = ceil_step(self.min_notional / price, self.step)
        if quantity < self.min_qty or quantity * price < self.min_notional:
            log.warning(
                "Skip %s: notional=%s < minNotional=%s or qty=%s < minQty=%s",
                grid_id, quantity * price, self.min_notional, quantity, self.min_qty,
            )
            return False
        self.store.save_subgrid(
            grid_id, index, main_index, price, "BUY_SUBMITTING",
            cycle_no=next_cycle, buy_id=client_id, sell_id=None,
            buy_created_at=now_iso(), committed_quote=str(CAPITAL_PER_SUBGRID),
            note="Buy submission reserved",
        )
        try:
            order = self.submit_limit("BUY", price, quantity, client_id)
            returned_id = order.get("clientOrderId", client_id)
            self.store.save_subgrid(
                grid_id, index, main_index, price, "BUY_PENDING",
                cycle_no=next_cycle, buy_id=returned_id,
                buy_created_at=now_iso(), committed_quote=str(CAPITAL_PER_SUBGRID),
                note="Limit buy active",
            )
            log.info(
                "[%s] BUY placed %s (cycle #%s): price=%s qty=%s (~%s %s)",
                BOT_MODE, grid_id, next_cycle, price, quantity,
                f"{price * quantity:.2f}", self.quote_asset,
            )
            return True
        except Exception as exc:
            if BOT_MODE == "PAPER":
                # In paper mode we know deterministically the order was not created
                self.store.save_subgrid(
                    grid_id, index, main_index, price, "READY",
                    cycle_no=next_cycle, buy_id=None, committed_quote="0",
                    note=f"Paper buy skipped: {exc}",
                )
                log.warning("[PAPER] Could not place buy %s: %s", grid_id, exc)
            else:
                log.exception("Live buy uncertain for %s; keeping BUY_SUBMITTING for recovery", grid_id)
            return False

    def _compute_net_bought_and_fees(self, order: dict, executed_qty: Decimal, executed_sum: Decimal):
        """
        Inspect fills to detect actual feeAsset (BTC vs USDT).
        Falls back to FEE_MODE if fills array is absent.
        """
        fills = order.get("fills") or []
        base_fee = D(0)
        quote_fee = D(0)

        if fills:
            for f in fills:
                fee_val = D(f.get("fee", "0"))
                asset = str(f.get("feeAsset", "")).upper()
                if asset == self.base_asset:
                    base_fee += fee_val
                elif asset == self.quote_asset:
                    quote_fee += fee_val
        else:
            if FEE_MODE == "BASE_ON_BUY":
                base_fee = executed_qty * BUY_FEE_RATE
            else:
                quote_fee = executed_sum * BUY_FEE_RATE

        net_base_qty = max(D(0), executed_qty - base_fee)
        return net_base_qty, base_fee, quote_fee

    def create_sell_for_fills(self, grid: dict):
        order = self.get_order(grid["buy_id"])
        executed_qty = D(order.get("executedQty", "0"))
        executed_sum = D(order.get("executedSum", "0"))

        if executed_qty <= 0:
            if not self.order_is_active(order):
                self.store.save_subgrid(
                    grid["grid_id"], grid["subgrid_index"], grid["main_grid_index"],
                    grid["limit_price"], "READY", buy_id=None, buy_created_at=None,
                    committed_quote="0", note="Buy canceled with zero fill; unlocked",
                )
            return

        avg_buy_price = executed_sum / executed_qty if executed_sum > 0 else D(order.get("executedPrice", "0"))
        if avg_buy_price <= 0:
            self.store.save_subgrid(
                grid["grid_id"], grid["subgrid_index"], grid["main_grid_index"],
                grid["limit_price"], "ERROR", note="Cannot determine average buy price",
            )
            return

        net_base_qty, base_fee, quote_fee = self._compute_net_bought_and_fees(
            order, executed_qty, executed_sum
        )
        sell_quantity = floor_step(net_base_qty, self.step)

        # Total USDT cost = executed_sum + quote_fee
        # We want: sell_quantity * target_sell_price * (1 - SELL_FEE_RATE) >= total_cost * (1 + profit)
        total_cost = executed_sum + quote_fee
        desired_net_proceeds = total_cost * (D(1) + TARGET_NET_PROFIT_PCT / D(100))

        if sell_quantity < self.min_qty:
            self.store.save_subgrid(
                grid["grid_id"], grid["subgrid_index"], grid["main_grid_index"],
                grid["limit_price"], "ERROR", buy_avg_price=str(avg_buy_price),
                bought_qty=str(executed_qty), net_bought_qty=str(net_base_qty),
                buy_quote_spent=str(total_cost), committed_quote=str(total_cost),
                note="Net bought quantity below minQty; locked for manual review",
            )
            notify_telegram(f"⚠️ ERROR {grid['grid_id']}: net qty below minQty")
            return

        target_sell_price = desired_net_proceeds / (sell_quantity * (D(1) - SELL_FEE_RATE))
        target_sell_price = ceil_step(target_sell_price, self.tick)

        if sell_quantity * target_sell_price < self.min_notional:
            self.store.save_subgrid(
                grid["grid_id"], grid["subgrid_index"], grid["main_grid_index"],
                grid["limit_price"], "ERROR", buy_avg_price=str(avg_buy_price),
                bought_qty=str(executed_qty), net_bought_qty=str(net_base_qty),
                buy_quote_spent=str(total_cost), committed_quote=str(total_cost),
                note="Sell notional below minNotional; locked for manual review",
            )
            notify_telegram(f"⚠️ ERROR {grid['grid_id']}: sell notional below minNotional")
            return

        # Record the completed buy trade
        self.store.record_trade(
            BOT_MODE, grid["grid_id"], grid["cycle_no"], "BUY",
            avg_buy_price, executed_qty, executed_sum,
            base_fee if base_fee > 0 else quote_fee,
            self.base_asset if base_fee > 0 else self.quote_asset,
        )

        sell_client_id = self.sell_client_id(grid["subgrid_index"], grid["cycle_no"])
        try:
            sell_order = self.submit_limit("SELL", target_sell_price, sell_quantity, sell_client_id)
            sell_id = sell_order.get("clientOrderId", sell_client_id)
            self.store.save_subgrid(
                grid["grid_id"], grid["subgrid_index"], grid["main_grid_index"],
                grid["limit_price"], "SELL_PENDING", sell_id=sell_id,
                buy_avg_price=str(avg_buy_price), bought_qty=str(executed_qty),
                net_bought_qty=str(net_base_qty), buy_quote_spent=str(total_cost),
                sell_qty=str(sell_quantity), sell_price=str(target_sell_price),
                committed_quote=str(total_cost),
                note="Locked until sell fills",
            )
            log.info(
                "[%s] LOCKED %s -> SELL placed @ %s qty=%s (bought @ %s)",
                BOT_MODE, grid["grid_id"], target_sell_price, sell_quantity, f"{avg_buy_price:.2f}",
            )
            notify_telegram(
                f"🟢 [{BOT_MODE}] BUY filled {grid['grid_id']} @ {avg_buy_price:.2f}\n"
                f"🔒 SELL placed @ {target_sell_price} (qty {sell_quantity})"
            )
        except Exception:
            self.store.save_subgrid(
                grid["grid_id"], grid["subgrid_index"], grid["main_grid_index"],
                grid["limit_price"], "ERROR", buy_avg_price=str(avg_buy_price),
                bought_qty=str(executed_qty), net_bought_qty=str(net_base_qty),
                buy_quote_spent=str(total_cost), committed_quote=str(total_cost),
                note="Sell placement failed; locked for manual reconciliation",
            )
            log.exception("Failed to submit sell for %s; locked in ERROR", grid["grid_id"])
            notify_telegram(f"🚨 [{BOT_MODE}] SELL placement failed for {grid['grid_id']}")

    def manage_buy(self, grid: dict, lower: Decimal, upper: Decimal, open_map: dict):
        buy_id = grid["buy_id"]
        order_price = D(grid["limit_price"])
        outside = order_price < lower or order_price > upper

        timed_out = False
        if BUY_ORDER_TIMEOUT_SECONDS > 0 and grid.get("buy_created_at"):
            age = (datetime.now(timezone.utc) - datetime.fromisoformat(grid["buy_created_at"])).total_seconds()
            timed_out = age >= BUY_ORDER_TIMEOUT_SECONDS

        # Fast path: if still open in bulk openOrders and inside range, zero extra HTTP calls!
        if buy_id in open_map and not outside and not timed_out:
            return

        # Either disappeared from open_map (filled/canceled) OR needs cancellation
        if buy_id in open_map and (outside or timed_out):
            reason = "outside floating range" if outside else "timeout"
            log.info("[%s] Cancel BUY %s (%s)", BOT_MODE, grid["grid_id"], reason)
            try:
                self.cancel_order(buy_id)
            except Exception:
                log.exception("Cancel failed for %s; keeping lock", grid["grid_id"])
                return

        # Re-fetch exact order status to handle fills or partial fills that raced with cancel
        try:
            order = self.get_order(buy_id)
        except Exception:
            log.exception("Failed to fetch buy order %s; keeping lock", buy_id)
            return

        if not self.order_is_active(order):
            self.create_sell_for_fills(grid)

    def manage_sell(self, grid: dict, open_map: dict):
        sell_id = grid["sell_id"]
        # Fast path: still open in bulk openOrders => zero extra HTTP calls!
        if sell_id in open_map:
            return

        try:
            order = self.get_order(sell_id)
        except Exception:
            log.exception("Failed to fetch sell order %s; keeping lock", sell_id)
            return

        executed = D(order.get("executedQty", "0"))
        executed_sum = D(order.get("executedSum", "0"))
        expected = D(grid["sell_qty"] or "0")
        status = order.get("status")

        if status == "FILLED" or (not order.get("active") and expected > 0 and executed >= expected - self.step):
            sell_fee = executed_sum * SELL_FEE_RATE
            fills = order.get("fills") or []
            if fills:
                sell_fee = sum((D(f.get("fee", "0")) for f in fills), D(0))

            net_proceeds = executed_sum - sell_fee
            buy_cost = D(grid["buy_quote_spent"] or "0")
            pnl = net_proceeds - buy_cost
            avg_sell = executed_sum / executed if executed > 0 else D(grid["sell_price"] or "0")

            self.store.record_trade(
                BOT_MODE, grid["grid_id"], grid["cycle_no"], "SELL",
                avg_sell, executed, executed_sum, sell_fee, self.quote_asset,
                realized_pnl_usdt=pnl,
            )
            self.store.save_subgrid(
                grid["grid_id"], grid["subgrid_index"], grid["main_grid_index"],
                grid["limit_price"], "COMPLETED", buy_id=None, sell_id=None,
                committed_quote="0", note=f"Sell filled; net PnL={pnl:.4f} {self.quote_asset}",
            )
            log.info(
                "[%s] UNLOCKED %s | SELL filled @ %s | Net PnL: +%s %s",
                BOT_MODE, grid["grid_id"], f"{avg_sell:.2f}", f"{pnl:.4f}", self.quote_asset,
            )
            notify_telegram(
                f"💰 [{BOT_MODE}] SELL filled {grid['grid_id']} @ {avg_sell:.2f}\n"
                f"Net PnL: +{pnl:.4f} {self.quote_asset} | Subgrid unlocked"
            )
        elif not self.order_is_active(order):
            self.store.save_subgrid(
                grid["grid_id"], grid["subgrid_index"], grid["main_grid_index"],
                grid["limit_price"], "ERROR",
                note=f"Sell ended incomplete (status={status}, exec={executed}/{expected})",
            )
            log.error("Sell incomplete for %s; locked in ERROR", grid["grid_id"])
            notify_telegram(f"⚠️ [{BOT_MODE}] Sell incomplete for {grid['grid_id']}")

    def recover_submitting(self, grid: dict):
        try:
            order = self.get_order(grid["buy_id"])
        except Exception:
            log.exception("Cannot recover BUY_SUBMITTING %s; keeping lock", grid["grid_id"])
            return
        if order.get("clientOrderId"):
            self.store.save_subgrid(
                grid["grid_id"], grid["subgrid_index"], grid["main_grid_index"],
                grid["limit_price"], "BUY_PENDING", buy_id=order["clientOrderId"],
                note="Recovered buy order after restart",
            )
        else:
            self.store.save_subgrid(
                grid["grid_id"], grid["subgrid_index"], grid["main_grid_index"],
                grid["limit_price"], "ERROR", note="Uncertain buy submission; manual check",
            )

    def once(self):
        # 1. Read LIVE Order Book (never lastPrice!)
        book = self.fetch_order_book()
        current_price = self.reference_price_from_book(book)
        lower, upper = self.range_bounds(current_price)

        # Persist top-of-book ladder (8 asks + 8 bids) for live dashboard without extra API load
        self.store.set_meta("orderbook", json.dumps({
            "best_bid": str(book["best_bid"]),
            "best_ask": str(book["best_ask"]),
            "mid_price": str(book["mid_price"]),
            "spread": str(book["spread"]),
            "asks": [
                {"price": str(a["price"]), "quantity": str(a["quantity"]), "total": str(a["price"] * a["quantity"])}
                for a in book["asks"][:8]
            ],
            "bids": [
                {"price": str(b["price"]), "quantity": str(b["quantity"]), "total": str(b["price"] * b["quantity"])}
                for b in book["bids"][:8]
            ],
            "updated_at": now_iso(),
        }))

        # 2. In PAPER mode, match open paper orders against the live order book first
        if BOT_MODE == "PAPER":
            self.paper.match_against_order_book(book)

        # 3. Single bulk fetch of open orders (avoids rate-limit spam)
        open_map = self.get_open_orders_map()

        # 4. Manage existing subgrids
        for grid in self.store.all_subgrids():
            st = grid["state"]
            if st == "BUY_SUBMITTING":
                self.recover_submitting(grid)
            elif st == "BUY_PENDING":
                self.manage_buy(grid, lower, upper, open_map)
            elif st == "SELL_PENDING":
                self.manage_sell(grid, open_map)

        # 5. Stage new LIMIT BUY orders inside the floating window
        sample_price = floor_step(max(lower, self.tick), self.tick)
        sample_qty = floor_step(CAPITAL_PER_SUBGRID / sample_price, self.step) if sample_price > 0 else D(0)
        if sample_price > 0 and sample_qty * sample_price < self.min_notional and CAPITAL_PER_SUBGRID >= self.min_notional:
            sample_qty = ceil_step(self.min_notional / sample_price, self.step)
        if sample_qty < self.min_qty or sample_qty * sample_price < self.min_notional:
            log.warning(
                "No new buys staged: CAPITAL_PER_SUBGRID=%s cannot satisfy minNotional=%s",
                CAPITAL_PER_SUBGRID, self.min_notional,
            )
        else:
            active_buys = self.store.active_buy_count()
            created = 0
            for index in self.candidate_levels(lower, upper):
                if created >= MAX_NEW_ORDERS_PER_CYCLE or active_buys >= MAX_ACTIVE_BUY_ORDERS:
                    break
                level = floor_step(GRID_ANCHOR + D(index) * SUBGRID_SIZE, self.tick)
                if level < lower or level > upper or level <= 0:
                    continue
                _, main_index, _ = self.grid_indices(level)
                grid_id = self.make_grid_id(index)
                existing = self.store.get_subgrid(grid_id)
                if existing and existing["state"] in ("BUY_SUBMITTING", "BUY_PENDING", "SELL_PENDING", "ERROR"):
                    continue
                committed = self.store.committed_for_main_grid(main_index)
                if committed + CAPITAL_PER_SUBGRID > CAPITAL_PER_MAIN_GRID:
                    continue
                if self.place_buy(index, level):
                    created += 1
                    active_buys += 1

        # 6. Status summary log + dashboard snapshot
        n_sells, total_pnl = self.store.realized_pnl_summary()
        active_buys_now = self.store.active_buy_count()
        locked_sells_now = self.store.locked_sell_count()
        errors_now = self.store.error_count()
        extra = ""
        usdt_free = usdt_locked = btc_free = btc_locked = None
        if BOT_MODE == "PAPER":
            w = self.paper.wallet()
            usdt_free = w[self.quote_asset]["free"]
            usdt_locked = w[self.quote_asset]["locked"]
            btc_free = w[self.base_asset]["free"]
            btc_locked = w[self.base_asset]["locked"]
            extra = (
                f" | PaperWallet: {usdt_free:.2f} free / "
                f"{usdt_locked:.2f} locked {self.quote_asset}, "
                f"{btc_free:.6f} free / "
                f"{btc_locked:.6f} locked {self.base_asset}"
            )
        self.store.record_snapshot(
            BOT_MODE, SYMBOL, ORDERBOOK_PRICE_SOURCE,
            book["best_bid"], book["best_ask"], book["mid_price"], book["spread"],
            lower, upper, active_buys_now, locked_sells_now, errors_now,
            n_sells, total_pnl, usdt_free, usdt_locked, btc_free, btc_locked,
        )
        log.info(
            "Book: bid=%s ask=%s spread=%s | Range=[%s, %s] | Buys=%s LockedSells=%s Errors=%s | "
            "Completed=%s PnL=%+.4f %s%s",
            book["best_bid"], book["best_ask"], book["spread"],
            lower, upper, active_buys_now, locked_sells_now, errors_now,
            n_sells, total_pnl, self.quote_asset, extra,
        )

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
                    log.exception("Cycle #%s error; will retry", cycle)
                if max_cycles > 0 and cycle >= max_cycles:
                    log.info("Reached max_cycles=%s; exiting cleanly.", max_cycles)
                    break
                time.sleep(POLL_SECONDS)
        except KeyboardInterrupt:
            log.info("Interrupted by user; shutting down cleanly.")
        finally:
            lock.release()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Wallex Dynamic Grid Bot v4")
    parser.add_argument(
        "--cycles",
        type=int,
        default=0,
        help="Run N cycles and exit (0 = run forever). Useful for smoke tests.",
    )
    args = parser.parse_args()
    GridBot().run(max_cycles=args.cycles)
