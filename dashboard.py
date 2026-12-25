import os
import re
import json
import hmac
import time
import hashlib
import sqlite3
import logging
from decimal import Decimal
from datetime import datetime, timezone
from http import cookies
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse, parse_qs

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("wallex-dashboard-v5")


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

HOST = os.getenv("DASHBOARD_HOST", "0.0.0.0")
PORT = int(os.getenv("DASHBOARD_PORT", "8085"))
DB_PATH = os.getenv("DB_PATH", "wallex_grid_v5.sqlite3")
LOG_PATH = os.getenv("LOG_PATH", "wallex_grid_v5.log")
API_KEY_CONFIGURED = bool(os.getenv("WALLEX_API_KEY", "").strip())
DASHBOARD_PASSWORD = os.getenv("DASHBOARD_PASSWORD", "").strip()
AUTH_SECRET = os.getenv(
    "DASHBOARD_SECRET",
    hashlib.sha256(f"wg5:{DASHBOARD_PASSWORD}".encode()).hexdigest(),
)
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
HTML_PATH = os.path.join(BASE_DIR, "dashboard.html")
COOKIE_NAME = "wg5_session"

CURATED_USDT_PAIRS = [
    "BTCUSDT", "ETHUSDT", "XRPUSDT", "SOLUSDT", "DOGEUSDT",
    "TRXUSDT", "BNBUSDT", "XAUTUSDT", "PEPEUSDT", "ZECUSDT", "ARBUSDT",
]
CURATED_TMN_PAIRS = [
    "USDTTMN", "BTCTMN", "ETHTMN", "XRPTMN", "SOLTMN", "DOGETMN",
    "TRXTMN", "BNBTMN", "XAUTTMN", "PEPETMN", "ZECTMN", "ARBTMN",
]


def D(val) -> Decimal:
    return Decimal(str(val))


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def make_session_token() -> str:
    return hmac.new(AUTH_SECRET.encode("utf-8"), b"wallex-grid-auth-v5", hashlib.sha256).hexdigest()


def is_authenticated(handler: BaseHTTPRequestHandler) -> bool:
    if not DASHBOARD_PASSWORD:
        return True
    raw_cookie = handler.headers.get("Cookie", "")
    if not raw_cookie:
        return False
    jar = cookies.SimpleCookie()
    try:
        jar.load(raw_cookie)
    except Exception:
        return False
    morsel = jar.get(COOKIE_NAME)
    if not morsel:
        return False
    return hmac.compare_digest(morsel.value, make_session_token())


def open_db(readonly: bool = True):
    if not os.path.exists(DB_PATH):
        return None
    if readonly:
        uri = f"file:{os.path.abspath(DB_PATH)}?mode=ro"
        conn = sqlite3.connect(uri, uri=True, timeout=10)
    else:
        conn = sqlite3.connect(DB_PATH, timeout=20)
        conn.execute("PRAGMA busy_timeout=20000")
    conn.row_factory = sqlite3.Row
    return conn


def tail_log(path: str, max_lines: int = 120) -> list:
    if not os.path.exists(path):
        return []
    try:
        with open(path, "r", encoding="utf-8", errors="replace") as f:
            lines = f.readlines()
        return [ln.rstrip("\r\n") for ln in lines[-max_lines:]]
    except Exception:
        return []


def get_meta_json(conn, key: str, default):
    try:
        row = conn.execute("SELECT value FROM engine_meta WHERE key=?", (key,)).fetchone()
        return json.loads(row["value"]) if row else default
    except Exception:
        return default


def read_overview() -> dict:
    conn = open_db(readonly=True)
    if conn is None:
        return {
            "ready": False,
            "engine_online": False,
            "age_seconds": None,
            "api_connected": API_KEY_CONFIGURED,
            "live_balances": {},
            "bots": [],
            "markets": {},
            "account_fees": {},
            "curated_usdt": CURATED_USDT_PAIRS,
            "curated_tmn": CURATED_TMN_PAIRS,
        }
    try:
        hb_row = conn.execute("SELECT value FROM engine_meta WHERE key='heartbeat'").fetchone()
        age_seconds = None
        engine_online = False
        if hb_row:
            try:
                ts = datetime.fromisoformat(hb_row["value"])
                age_seconds = max(0, int((datetime.now(timezone.utc) - ts).total_seconds()))
                engine_online = age_seconds <= 25
            except Exception:
                pass

        bals = {}
        try:
            for r in conn.execute("SELECT * FROM live_balances").fetchall():
                bals[r["asset"]] = {
                    "total": r["total"],
                    "locked": r["locked"],
                    "free": r["free"],
                    "updated_at": r["updated_at"],
                }
        except sqlite3.OperationalError:
            pass

        bots = []
        for b in conn.execute("SELECT * FROM bots ORDER BY created_at ASC").fetchall():
            bd = dict(b)
            snap = conn.execute(
                "SELECT * FROM bot_snapshots WHERE bot_id=? ORDER BY id DESC LIMIT 1",
                (bd["bot_id"],),
            ).fetchone()
            bd["latest"] = dict(snap) if snap else None
            bots.append(bd)

        return {
            "ready": True,
            "engine_online": engine_online,
            "age_seconds": age_seconds,
            "api_connected": API_KEY_CONFIGURED,
            "live_balances": bals,
            "bots": bots,
            "markets": get_meta_json(conn, "markets_catalog", {}),
            "account_fees": get_meta_json(conn, "account_fees", {}),
            "curated_usdt": CURATED_USDT_PAIRS,
            "curated_tmn": CURATED_TMN_PAIRS,
        }
    finally:
        conn.close()


def read_bot_detail(bot_id: str) -> dict:
    conn = open_db(readonly=True)
    if conn is None:
        return {"error": "db_not_ready"}
    try:
        b = conn.execute("SELECT * FROM bots WHERE bot_id=?", (bot_id,)).fetchone()
        if not b:
            return {"error": "bot_not_found"}
        bot = dict(b)

        snaps = conn.execute(
            "SELECT * FROM bot_snapshots WHERE bot_id=? ORDER BY id DESC LIMIT 240",
            (bot_id,),
        ).fetchall()
        latest = dict(snaps[0]) if snaps else None
        history = [dict(r) for r in reversed(snaps)]

        ob_row = conn.execute("SELECT payload FROM bot_orderbooks WHERE bot_id=?", (bot_id,)).fetchone()
        orderbook = json.loads(ob_row["payload"]) if ob_row else None

        subgrids = [
            dict(r)
            for r in conn.execute(
                """SELECT * FROM subgrids WHERE bot_id=?
                   ORDER BY
                     CASE state
                       WHEN 'ERROR' THEN 0
                       WHEN 'SELL_PENDING' THEN 1
                       WHEN 'BUY_PENDING' THEN 2
                       WHEN 'BUY_SUBMITTING' THEN 3
                       WHEN 'COMPLETED' THEN 4
                       ELSE 5
                     END,
                     CAST(limit_price AS REAL) DESC
                   LIMIT 600""",
                (bot_id,),
            ).fetchall()
        ]

        trades = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM trade_history WHERE bot_id=? ORDER BY id DESC LIMIT 100",
                (bot_id,),
            ).fetchall()
        ]

        wallet = {}
        if bot["mode"] == "PAPER":
            for r in conn.execute("SELECT * FROM paper_wallets WHERE bot_id=?", (bot_id,)).fetchall():
                wallet[r["asset"]] = {"free": r["free"], "locked": r["locked"]}
        else:
            for asset in (bot["quote_asset"], bot["base_asset"]):
                r = conn.execute("SELECT * FROM live_balances WHERE asset=?", (asset,)).fetchone()
                if r:
                    wallet[asset] = {"free": r["free"], "locked": r["locked"], "total": r["total"]}

        return {
            "bot": bot,
            "latest": latest,
            "history": history,
            "orderbook": orderbook,
            "subgrids": subgrids,
            "trades": trades,
            "wallet": wallet,
            "logs": tail_log(LOG_PATH, 120),
        }
    finally:
        conn.close()


def create_bot_from_payload(p: dict):
    conn = open_db(readonly=False)
    if conn is None:
        return 503, {"error": "دیتابیس موتور هنوز آماده نیست"}
    try:
        markets = get_meta_json(conn, "markets_catalog", {})
        fees = get_meta_json(conn, "account_fees", {})

        symbol = str(p.get("symbol", "")).strip().upper()
        if symbol not in markets:
            return 400, {"error": f"بازار {symbol} در والکس یافت نشد"}
        m = markets[symbol]
        base_asset = m["baseAsset"]
        quote_asset = m["quoteAsset"]
        min_notional = D(m["minNotional"])

        mode = str(p.get("mode", "PAPER")).strip().upper()
        if mode not in ("PAPER", "LIVE"):
            return 400, {"error": "حالت اجرا باید PAPER یا LIVE باشد"}
        if mode == "LIVE" and not API_KEY_CONFIGURED:
            return 400, {"error": "کلید API واقعی روی سرور تنظیم نشده است"}

        try:
            main_grid_size = D(p["main_grid_size"])
            capital_per_main = D(p["capital_per_main_grid"])
            subgrid_size = D(p["subgrid_size"])
            target_profit = D(p.get("target_net_profit_pct", "1.0"))
            window_ratio = D(p.get("window_ratio", "0.5"))
        except Exception:
            return 400, {"error": "مقادیر عددی نامعتبر هستند"}

        if main_grid_size <= 0 or capital_per_main <= 0 or subgrid_size <= 0 or target_profit <= 0:
            return 400, {"error": "اندازه گرید، بودجه، فاصله زیرگرید و سود هدف باید بزرگ‌تر از صفر باشند"}
        if not (D("0.05") <= window_ratio <= D("1.0")):
            return 400, {"error": "نسبت پنجره شناور باید بین ۵٪ تا ۱۰۰٪ باشد"}

        sub_count = main_grid_size / subgrid_size
        if sub_count != sub_count.to_integral_value() or sub_count < 1:
            return 400, {"error": "اندازه گرید اصلی باید به فاصله زیرگرید بخش‌پذیر باشد"}

        cap_sub = capital_per_main / sub_count
        if cap_sub < min_notional:
            return 400, {
                "error": f"سهم هر پله ({cap_sub:.4f} {quote_asset}) کمتر از حداقل سفارش والکس ({min_notional} {quote_asset}) است"
            }

        default_fee = fees.get(symbol, {}).get("maker", "0.001" if quote_asset == "USDT" else "0.0025")
        buy_fee = D(p.get("buy_fee_rate") if p.get("buy_fee_rate") not in (None, "") else default_fee)
        sell_fee = D(p.get("sell_fee_rate") if p.get("sell_fee_rate") not in (None, "") else default_fee)
        if not (D(0) <= buy_fee < D("0.1") and D(0) <= sell_fee < D("0.1")):
            return 400, {"error": "نرخ کارمزد نامعتبر است"}

        min_budget = p.get("max_bot_budget")
        max_bot_budget = str(D(min_budget)) if min_budget not in (None, "") else None
        if mode == "LIVE":
            if max_bot_budget is None or D(max_bot_budget) < min_notional:
                return 400, {"error": f"در حالت واقعی (LIVE) تعیین سقف بودجه ربات (حداقل {min_notional} {quote_asset}) الزامی است"}

        min_floor = str(D(p["min_price_floor"])) if p.get("min_price_floor") not in (None, "") else None
        max_ceil = str(D(p["max_price_ceiling"])) if p.get("max_price_ceiling") not in (None, "") else None
        if min_floor and max_ceil and D(min_floor) >= D(max_ceil):
            return 400, {"error": "کف قیمت باید کمتر از سقف قیمت باشد"}

        price_source = str(p.get("price_source", "BID")).strip().upper()
        if price_source not in ("BID", "MID", "ASK"):
            price_source = "BID"

        fee_mode = str(p.get("fee_mode", "BASE_ON_BUY")).strip().upper()
        if fee_mode not in ("BASE_ON_BUY", "QUOTE"):
            fee_mode = "BASE_ON_BUY"

        max_active_buys = max(1, min(500, int(p.get("max_active_buys") or (50 if mode == "LIVE" else 500))))
        max_locked_sells = int(p["max_locked_sells"]) if p.get("max_locked_sells") not in (None, "") else None
        max_new_per_cycle = max(1, min(30, int(p.get("max_new_per_cycle") or (3 if mode == "LIVE" else 15))))
        paper_initial = str(D(p.get("paper_initial_quote") or capital_per_main))
        grid_anchor = str(D(p.get("grid_anchor") or "0"))
        telegram_alerts = 1 if p.get("telegram_alerts", True) else 0

        slug_base = re.sub(r"[^a-z0-9]+", "-", f"{symbol.lower()}-{mode.lower()}").strip("-")
        bot_id = f"{slug_base}-{int(time.time()) % 10000}"
        name = str(p.get("name") or f"{base_asset}/{quote_asset} ({'واقعی' if mode == 'LIVE' else 'کاغذی'})").strip()[:60]
        ts = now_iso()

        conn.execute(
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
                bot_id, name, symbol, base_asset, quote_asset, mode, "RUNNING",
                str(main_grid_size), str(capital_per_main), str(subgrid_size), grid_anchor,
                str(window_ratio), price_source, str(target_profit),
                str(buy_fee), str(sell_fee), fee_mode,
                min_floor, max_ceil, max_bot_budget,
                max_active_buys, max_locked_sells, max_new_per_cycle,
                paper_initial, telegram_alerts, ts, ts,
            ),
        )
        conn.commit()
        return 201, {"ok": True, "bot_id": bot_id}
    finally:
        conn.close()


def update_bot_from_payload(p: dict):
    conn = open_db(readonly=False)
    if conn is None:
        return 503, {"error": "دیتابیس آماده نیست"}
    try:
        bot_id = str(p.get("bot_id", "")).strip()
        row = conn.execute("SELECT * FROM bots WHERE bot_id=?", (bot_id,)).fetchone()
        if not row:
            return 404, {"error": "ربات یافت نشد"}

        updates = {}
        if "status" in p and p["status"] in ("RUNNING", "PAUSED", "STOPPED"):
            updates["status"] = p["status"]
        if "name" in p and str(p["name"]).strip():
            updates["name"] = str(p["name"]).strip()[:60]
        if "target_net_profit_pct" in p and p["target_net_profit_pct"] not in (None, ""):
            v = D(p["target_net_profit_pct"])
            if v <= 0:
                return 400, {"error": "درصد سود باید مثبت باشد"}
            updates["target_net_profit_pct"] = str(v)
        if "window_ratio" in p and p["window_ratio"] not in (None, ""):
            v = D(p["window_ratio"])
            if not (D("0.05") <= v <= D("1.0")):
                return 400, {"error": "نسبت پنجره باید بین ۵٪ تا ۱۰۰٪ باشد"}
            updates["window_ratio"] = str(v)
        if "price_source" in p and p["price_source"] in ("BID", "MID", "ASK"):
            updates["price_source"] = p["price_source"]
        if "min_price_floor" in p:
            updates["min_price_floor"] = str(D(p["min_price_floor"])) if p["min_price_floor"] not in (None, "") else None
        if "max_price_ceiling" in p:
            updates["max_price_ceiling"] = str(D(p["max_price_ceiling"])) if p["max_price_ceiling"] not in (None, "") else None
        if "max_bot_budget" in p:
            updates["max_bot_budget"] = str(D(p["max_bot_budget"])) if p["max_bot_budget"] not in (None, "") else None
        if "max_active_buys" in p and p["max_active_buys"] not in (None, ""):
            updates["max_active_buys"] = max(1, min(500, int(p["max_active_buys"])))
        if "max_locked_sells" in p:
            updates["max_locked_sells"] = int(p["max_locked_sells"]) if p["max_locked_sells"] not in (None, "") else None
        if "telegram_alerts" in p:
            updates["telegram_alerts"] = 1 if p["telegram_alerts"] else 0

        if not updates:
            return 400, {"error": "تغییری ارسال نشده است"}

        updates["updated_at"] = now_iso()
        cols = ", ".join(f"{k}=?" for k in updates.keys())
        conn.execute(f"UPDATE bots SET {cols} WHERE bot_id=?", (*updates.values(), bot_id))
        conn.commit()
        return 200, {"ok": True}
    finally:
        conn.close()


def queue_command(p: dict):
    conn = open_db(readonly=False)
    if conn is None:
        return 503, {"error": "دیتابیس آماده نیست"}
    try:
        bot_id = str(p.get("bot_id", "")).strip()
        action = str(p.get("action", "")).strip().upper()
        if action not in ("EMERGENCY_STOP", "CANCEL_ALL_BUYS", "RECONCILE", "RESET_PAPER", "DELETE_BOT"):
            return 400, {"error": "دستور نامعتبر است"}
        row = conn.execute("SELECT bot_id FROM bots WHERE bot_id=?", (bot_id,)).fetchone()
        if not row:
            return 404, {"error": "ربات یافت نشد"}
        ts = now_iso()
        conn.execute(
            "INSERT INTO bot_commands (bot_id, action, payload, status, created_at, updated_at) VALUES (?,?,?,?,?,?)",
            (bot_id, action, json.dumps(p.get("payload") or {}), "PENDING", ts, ts),
        )
        conn.commit()
        return 200, {"ok": True, "queued": action}
    finally:
        conn.close()


class DashboardHandler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        line = args[0] if args else ""
        if "/api/overview" in line or "/api/bot" in line:
            return
        log.info("%s - %s", self.address_string(), fmt % args)

    def _send_json(self, code: int, data: dict, extra_headers=None):
        body = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        if extra_headers:
            for k, v in extra_headers:
                self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def _read_json_body(self):
        length = int(self.headers.get("Content-Length", "0") or 0)
        raw = self.rfile.read(min(length, 32768))
        return json.loads(raw.decode("utf-8"))

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path

        if path in ("/", "/index.html"):
            try:
                with open(HTML_PATH, "rb") as f:
                    html = f.read()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(html)))
                self.end_headers()
                self.wfile.write(html)
            except FileNotFoundError:
                self._send_json(500, {"error": "dashboard.html not found"})
            return

        if path == "/api/auth":
            self._send_json(200, {
                "authenticated": is_authenticated(self),
                "password_enabled": bool(DASHBOARD_PASSWORD),
            })
            return

        if not is_authenticated(self):
            self._send_json(401, {"error": "unauthorized"})
            return

        if path == "/api/overview":
            self._send_json(200, read_overview())
            return

        if path == "/api/bot":
            qs = parse_qs(parsed.query)
            bot_id = (qs.get("id") or [""])[0].strip()
            if not bot_id:
                self._send_json(400, {"error": "missing_bot_id"})
                return
            self._send_json(200, read_bot_detail(bot_id))
            return

        self._send_json(404, {"error": "not_found"})

    def do_POST(self):
        parsed = urlparse(self.path)
        path = parsed.path

        if path == "/api/login":
            try:
                payload = self._read_json_body()
            except Exception:
                self._send_json(400, {"error": "invalid_json"})
                return
            pwd = str(payload.get("password", ""))
            if not DASHBOARD_PASSWORD or hmac.compare_digest(pwd, DASHBOARD_PASSWORD):
                token = make_session_token()
                ck = f"{COOKIE_NAME}={token}; Path=/; HttpOnly; SameSite=Lax; Max-Age=2592000"
                self._send_json(200, {"ok": True}, extra_headers=[("Set-Cookie", ck)])
            else:
                self._send_json(401, {"ok": False, "error": "رمز عبور نادرست است"})
            return

        if path == "/api/logout":
            ck = f"{COOKIE_NAME}=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0"
            self._send_json(200, {"ok": True}, extra_headers=[("Set-Cookie", ck)])
            return

        if not is_authenticated(self):
            self._send_json(401, {"error": "unauthorized"})
            return

        try:
            payload = self._read_json_body()
        except Exception:
            self._send_json(400, {"error": "invalid_json"})
            return

        if path == "/api/bots":
            code, res = create_bot_from_payload(payload)
            self._send_json(code, res)
            return

        if path == "/api/bots/update":
            code, res = update_bot_from_payload(payload)
            self._send_json(code, res)
            return

        if path == "/api/bots/command":
            code, res = queue_command(payload)
            self._send_json(code, res)
            return

        self._send_json(404, {"error": "not_found"})


if __name__ == "__main__":
    server = ThreadingHTTPServer((HOST, PORT), DashboardHandler)
    log.info("Wallex Multi-Grid Dashboard v5 listening on http://%s:%s (DB: %s)", HOST, PORT, DB_PATH)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        log.info("Dashboard stopped.")
