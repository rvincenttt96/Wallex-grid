import os
import re
import io
import csv
import json
import hmac
import math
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
log = logging.getLogger("wallex-dashboard-v6")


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
    hashlib.sha256(f"wg6:{DASHBOARD_PASSWORD}".encode()).hexdigest(),
)
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
HTML_PATH = os.path.join(BASE_DIR, "dashboard.html")
COOKIE_NAME = "wg6_session"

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
    return hmac.new(AUTH_SECRET.encode("utf-8"), b"wallex-grid-auth-v6", hashlib.sha256).hexdigest()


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


def add_audit(conn, bot_id, action: str, details: str):
    try:
        conn.execute(
            "INSERT INTO audit_log (bot_id, action, details, created_at) VALUES (?,?,?,?)",
            (bot_id, action, details[:400], now_iso()),
        )
    except sqlite3.OperationalError:
        pass


def compute_bot_analytics(conn, bot: dict, latest: dict) -> dict:
    created_at = bot.get("created_at")
    age_hours = 0.0
    if created_at:
        try:
            age_hours = max(0.05, (datetime.now(timezone.utc) - datetime.fromisoformat(created_at)).total_seconds() / 3600.0)
        except Exception:
            age_hours = 0.1
    age_days = max(age_hours / 24.0, 1.0 / 24.0)

    t_cnt = conn.execute("SELECT COUNT(*) AS n FROM trade_history WHERE bot_id=?", (bot["bot_id"],)).fetchone()["n"]
    pnl = float(latest.get("realized_pnl_quote") or 0) if latest else 0.0
    cap_ref = float(bot.get("paper_initial_quote") if bot["mode"] == "PAPER" else (bot.get("max_bot_budget") or bot.get("capital_per_main_grid") or 1))
    cap_ref = max(cap_ref, 1e-6)
    locked = float(latest.get("quote_locked") or 0) if latest else 0.0

    # Annualized APR (capped for tiny initial uptime to avoid misleading spikes)
    eff_days = max(age_days, 0.25)
    apr_pct = (pnl / cap_ref) * (365.0 / eff_days) * 100.0
    cap_eff_pct = (pnl / max(locked, 1e-6)) * 100.0 if locked > 0 else 0.0
    trades_per_day = t_cnt / max(age_days, 0.1)

    return {
        "age_hours": round(age_hours, 2),
        "total_trades": int(t_cnt),
        "trades_per_day": round(trades_per_day, 2),
        "apr_pct": round(apr_pct, 2),
        "capital_efficiency_pct": round(cap_eff_pct, 3),
    }


def read_overview() -> dict:
    conn = open_db(readonly=True)
    if conn is None:
        return {
            "ready": False,
            "engine_online": False,
            "age_seconds": None,
            "api_connected": API_KEY_CONFIGURED,
            "live_balances": {},
            "portfolio_risk": {},
            "bots": [],
            "audit_log": [],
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
            bd["analytics"] = compute_bot_analytics(conn, bd, bd["latest"])
            bots.append(bd)

        audits = []
        try:
            audits = [dict(r) for r in conn.execute("SELECT * FROM audit_log ORDER BY id DESC LIMIT 60").fetchall()]
        except sqlite3.OperationalError:
            pass

        pr = get_meta_json(conn, "portfolio_risk", {})
        # Never leak raw telegram bot token in full; indicate configured status
        pr_safe = dict(pr)
        pr_safe["telegram_configured"] = bool(pr.get("telegram_token") and pr.get("telegram_chat_id"))
        if pr_safe.get("telegram_token"):
            tk = str(pr_safe["telegram_token"])
            pr_safe["telegram_token_masked"] = (tk[:6] + "..." + tk[-4:]) if len(tk) > 12 else "***"
        else:
            pr_safe["telegram_token_masked"] = ""
        pr_safe.pop("telegram_token", None)

        return {
            "ready": True,
            "engine_online": engine_online,
            "age_seconds": age_seconds,
            "api_connected": API_KEY_CONFIGURED,
            "live_balances": bals,
            "portfolio_risk": pr_safe,
            "bots": bots,
            "audit_log": audits,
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
            "SELECT * FROM bot_snapshots WHERE bot_id=? ORDER BY id DESC LIMIT 240", (bot_id,)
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
                       WHEN 'ERROR' THEN 0 WHEN 'SELL_PENDING' THEN 1
                       WHEN 'BUY_PENDING' THEN 2 WHEN 'BUY_SUBMITTING' THEN 3
                       WHEN 'COMPLETED' THEN 4 ELSE 5
                     END,
                     CAST(limit_price AS REAL) DESC
                   LIMIT 600""",
                (bot_id,),
            ).fetchall()
        ]

        trades = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM trade_history WHERE bot_id=? ORDER BY id DESC LIMIT 120", (bot_id,)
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
            "analytics": compute_bot_analytics(conn, bot, latest),
            "history": history,
            "orderbook": orderbook,
            "subgrids": subgrids,
            "trades": trades,
            "wallet": wallet,
            "logs": tail_log(LOG_PATH, 120),
        }
    finally:
        conn.close()


def export_trades_csv(bot_id: str = "") -> bytes:
    conn = open_db(readonly=True)
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow([
        "id", "created_at", "bot_id", "mode", "symbol", "grid_id", "cycle_no",
        "side", "price", "quantity", "quote_total", "fee_amount", "fee_asset",
        "realized_pnl_quote", "quote_asset",
    ])
    if conn is not None:
        try:
            if bot_id:
                rows = conn.execute(
                    "SELECT * FROM trade_history WHERE bot_id=? ORDER BY id DESC", (bot_id,)
                ).fetchall()
            else:
                rows = conn.execute("SELECT * FROM trade_history ORDER BY id DESC").fetchall()
            for r in rows:
                writer.writerow([
                    r["id"], r["created_at"], r["bot_id"], r["mode"], r["symbol"],
                    r["grid_id"], r["cycle_no"], r["side"], r["price"], r["quantity"],
                    r["quote_total"], r["fee_amount"], r["fee_asset"],
                    r["realized_pnl_quote"] or "", r["quote_asset"],
                ])
        finally:
            conn.close()
    # UTF-8 with BOM so Excel renders Persian/headers cleanly
    return ("\ufeff" + buf.getvalue()).encode("utf-8")


def _insert_bot_record(conn, markets: dict, fees: dict, p: dict):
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
        return 400, {"error": "اندازه گرید، بودجه، فاصله زیرگرید و سود هدف باید مثبت باشند"}
    if not (D("0.05") <= window_ratio <= D("1.0")):
        return 400, {"error": "نسبت پنجره شناور باید بین ۵٪ تا ۱۰۰٪ باشد"}

    grid_type = str(p.get("grid_type", "ARITHMETIC")).strip().upper()
    if grid_type not in ("ARITHMETIC", "GEOMETRIC"):
        grid_type = "ARITHMETIC"
    geo_step_pct = D(p.get("geo_step_pct") or "0.5")
    if grid_type == "GEOMETRIC" and not (D("0.05") <= geo_step_pct <= D("20")):
        return 400, {"error": "درصد فاصله هندسی باید بین ۰.۰۵٪ تا ۲۰٪ باشد"}

    sub_count = main_grid_size / subgrid_size
    if grid_type == "ARITHMETIC" and (sub_count != sub_count.to_integral_value() or sub_count < 1):
        return 400, {"error": "اندازه گرید اصلی باید به فاصله زیرگرید بخش‌پذیر باشد"}

    cap_sub = capital_per_main / max(D(1), sub_count)
    if cap_sub < min_notional:
        return 400, {"error": f"سهم هر پله ({cap_sub:.4f} {quote_asset}) کمتر از حداقل سفارش والکس ({min_notional} {quote_asset}) است"}

    default_fee = fees.get(symbol, {}).get("maker", "0.001" if quote_asset == "USDT" else "0.0025")
    buy_fee = D(p.get("buy_fee_rate") if p.get("buy_fee_rate") not in (None, "") else default_fee)
    sell_fee = D(p.get("sell_fee_rate") if p.get("sell_fee_rate") not in (None, "") else default_fee)

    min_budget = p.get("max_bot_budget")
    max_bot_budget = str(D(min_budget)) if min_budget not in (None, "") else None
    if mode == "LIVE" and (max_bot_budget is None or D(max_bot_budget) < min_notional):
        return 400, {"error": f"در حالت واقعی تعیین سقف بودجه (حداقل {min_notional} {quote_asset}) الزامی است"}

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

    sell_target_mode = str(p.get("sell_target_mode", "PCT")).strip().upper()
    if sell_target_mode not in ("PCT", "STEPS"):
        sell_target_mode = "PCT"
    sell_target_steps = max(1, min(50, int(p.get("sell_target_steps") or 2)))
    order_weight_step = str(max(D(0), min(D("20"), D(p.get("order_weight_step") or "0"))))
    auto_compound = 1 if p.get("auto_compound") else 0
    profit_asset_mode = str(p.get("profit_asset_mode", "QUOTE")).strip().upper()
    if profit_asset_mode not in ("QUOTE", "BASE"):
        profit_asset_mode = "QUOTE"
    max_spread_pct = str(max(D(0), D(p.get("max_spread_pct") if p.get("max_spread_pct") not in (None, "") else "2.5")))
    crash_guard_drop_pct = str(max(D(0), D(p.get("crash_guard_drop_pct") or "0")))

    max_active_buys = max(1, min(500, int(p.get("max_active_buys") or (50 if mode == "LIVE" else 200))))
    max_locked_sells = int(p["max_locked_sells"]) if p.get("max_locked_sells") not in (None, "") else None
    max_new_per_cycle = max(1, min(30, int(p.get("max_new_per_cycle") or (3 if mode == "LIVE" else 10))))
    paper_initial = str(D(p.get("paper_initial_quote") or capital_per_main))
    grid_anchor = str(D(p.get("grid_anchor") or "0"))
    telegram_alerts = 1 if p.get("telegram_alerts", True) else 0

    slug_base = re.sub(r"[^a-z0-9]+", "-", f"{symbol.lower()}-{mode.lower()}").strip("-")
    bot_id = f"{slug_base}-{int(time.time() * 100) % 100000}"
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
            paper_initial_quote, telegram_alerts,
            grid_type, geo_step_pct, sell_target_mode, sell_target_steps,
            order_weight_step, auto_compound, profit_asset_mode,
            max_spread_pct, crash_guard_drop_pct,
            created_at, updated_at
        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (
            bot_id, name, symbol, base_asset, quote_asset, mode, "RUNNING",
            str(main_grid_size), str(capital_per_main), str(subgrid_size), grid_anchor,
            str(window_ratio), price_source, str(target_profit),
            str(buy_fee), str(sell_fee), fee_mode,
            min_floor, max_ceil, max_bot_budget,
            max_active_buys, max_locked_sells, max_new_per_cycle,
            paper_initial, telegram_alerts,
            grid_type, str(geo_step_pct), sell_target_mode, sell_target_steps,
            order_weight_step, auto_compound, profit_asset_mode,
            max_spread_pct, crash_guard_drop_pct,
            ts, ts,
        ),
    )
    add_audit(conn, bot_id, "CREATE_BOT", f"Created {symbol} ({mode}, {grid_type}, profit={target_profit}%)")
    return 201, {"ok": True, "bot_id": bot_id}


def create_bot_from_payload(p: dict):
    conn = open_db(readonly=False)
    if conn is None:
        return 503, {"error": "دیتابیس آماده نیست"}
    try:
        markets = get_meta_json(conn, "markets_catalog", {})
        fees = get_meta_json(conn, "account_fees", {})
        code, res = _insert_bot_record(conn, markets, fees, p)
        if code == 201:
            conn.commit()
        return code, res
    finally:
        conn.close()


def _smart_preset_for_symbol(sym: str, m: dict, fees: dict, budget_override=None, profit_pct="1.0") -> dict:
    qa = m["quoteAsset"]
    lp = float(m.get("lastPrice") or 0)
    min_n = float(m.get("minNotional") or (50000 if qa == "TMN" else 1))
    maker_fee = fees.get(sym, {}).get("maker", "0.0025" if qa == "TMN" else "0.001")

    if sym == "BTCUSDT":
        main_g, cap_m, sub_g = 10000, 1000, 10
    elif sym == "USDTTMN":
        main_g, cap_m, sub_g = 10000, 10000000, 100
    elif qa == "TMN":
        step_pow = 10 ** max(0, int(math.floor(math.log10(max(lp, 1000)))) - 1)
        main_g = max(10000, int(round((lp * 0.2) / step_pow) * step_pow))
        sub_g = max(1, main_g // 50)
        cap_m = int(budget_override) if budget_override else max(int(min_n * 50), 5000000)
    else:
        raw_m = max(lp * 0.2, 1e-6)
        mag = 10 ** math.floor(math.log10(raw_m))
        main_g = float(f"{max(1, round(raw_m / mag)) * mag:.6g}")
        sub_g = float(f"{main_g / 50:.6g}")
        cap_m = float(budget_override) if budget_override else 100.0

    return {
        "symbol": sym,
        "mode": "PAPER",
        "name": f"{m['baseAsset']}/{qa} (کاغذی)",
        "main_grid_size": str(main_g),
        "capital_per_main_grid": str(cap_m),
        "subgrid_size": str(sub_g),
        "target_net_profit_pct": str(profit_pct),
        "buy_fee_rate": str(maker_fee),
        "sell_fee_rate": str(maker_fee),
        "max_bot_budget": str(cap_m),
        "paper_initial_quote": str(cap_m),
        "max_active_buys": 50,
        "max_new_per_cycle": 10,
        "grid_type": "GEOMETRIC" if lp < 1 and qa == "USDT" else "ARITHMETIC",
        "geo_step_pct": "0.5",
        "max_spread_pct": "2.5",
        "crash_guard_drop_pct": "5",
    }


def batch_create_bots(p: dict):
    conn = open_db(readonly=False)
    if conn is None:
        return 503, {"error": "دیتابیس آماده نیست"}
    try:
        markets = get_meta_json(conn, "markets_catalog", {})
        fees = get_meta_json(conn, "account_fees", {})
        symbols = [str(s).strip().upper() for s in (p.get("symbols") or []) if str(s).strip()]
        if not symbols:
            return 400, {"error": "حداقل یک ارز انتخاب کنید"}

        existing_syms = {
            (r["symbol"], r["mode"])
            for r in conn.execute("SELECT symbol, mode FROM bots").fetchall()
        }
        budget_override = p.get("budget_per_bot") or None
        profit_pct = p.get("target_net_profit_pct") or "1.0"
        created, skipped = [], []

        for sym in symbols[:15]:
            if sym not in markets:
                skipped.append(f"{sym} (ناموجود)")
                continue
            if (sym, "PAPER") in existing_syms:
                skipped.append(f"{sym} (قبلاً وجود دارد)")
                continue
            cfg = _smart_preset_for_symbol(sym, markets[sym], fees, budget_override, profit_pct)
            code, res = _insert_bot_record(conn, markets, fees, cfg)
            if code == 201:
                created.append(res["bot_id"])
                existing_syms.add((sym, "PAPER"))
            else:
                skipped.append(f"{sym} ({res.get('error', 'خطا')})")

        conn.commit()
        return 200, {"ok": True, "created": created, "skipped": skipped}
    finally:
        conn.close()


def clone_bot(p: dict):
    conn = open_db(readonly=False)
    if conn is None:
        return 503, {"error": "دیتابیس آماده نیست"}
    try:
        src_id = str(p.get("bot_id", "")).strip()
        row = conn.execute("SELECT * FROM bots WHERE bot_id=?", (src_id,)).fetchone()
        if not row:
            return 404, {"error": "ربات مبدأ یافت نشد"}
        src = dict(row)
        markets = get_meta_json(conn, "markets_catalog", {})
        fees = get_meta_json(conn, "account_fees", {})
        src["name"] = f"{src['name']} (کپی)"[:60]
        src["mode"] = str(p.get("mode") or "PAPER").upper()
        code, res = _insert_bot_record(conn, markets, fees, src)
        if code == 201:
            add_audit(conn, res["bot_id"], "CLONE_BOT", f"Cloned from {src_id}")
            conn.commit()
        return code, res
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
        for k in ("status", "price_source", "sell_target_mode", "profit_asset_mode"):
            if k in p and p[k]:
                updates[k] = str(p[k]).upper()
        if "name" in p and str(p["name"]).strip():
            updates["name"] = str(p["name"]).strip()[:60]
        for dk in (
            "target_net_profit_pct", "window_ratio", "order_weight_step",
            "max_spread_pct", "crash_guard_drop_pct",
        ):
            if dk in p and p[dk] not in (None, ""):
                updates[dk] = str(D(p[dk]))
        for nullable_dk in ("min_price_floor", "max_price_ceiling", "max_bot_budget"):
            if nullable_dk in p:
                updates[nullable_dk] = str(D(p[nullable_dk])) if p[nullable_dk] not in (None, "") else None
        if "max_active_buys" in p and p["max_active_buys"] not in (None, ""):
            updates["max_active_buys"] = max(1, min(500, int(p["max_active_buys"])))
        if "max_locked_sells" in p:
            updates["max_locked_sells"] = int(p["max_locked_sells"]) if p["max_locked_sells"] not in (None, "") else None
        if "sell_target_steps" in p and p["sell_target_steps"] not in (None, ""):
            updates["sell_target_steps"] = max(1, min(50, int(p["sell_target_steps"])))
        if "auto_compound" in p:
            updates["auto_compound"] = 1 if p["auto_compound"] else 0
        if "telegram_alerts" in p:
            updates["telegram_alerts"] = 1 if p["telegram_alerts"] else 0

        if not updates:
            return 400, {"error": "تغییری ارسال نشده است"}

        summary = ", ".join(f"{k}={v}" for k, v in updates.items())
        updates["updated_at"] = now_iso()
        cols = ", ".join(f"{k}=?" for k in updates.keys())
        conn.execute(f"UPDATE bots SET {cols} WHERE bot_id=?", (*updates.values(), bot_id))
        add_audit(conn, bot_id, "UPDATE_BOT", summary)
        conn.commit()
        return 200, {"ok": True}
    finally:
        conn.close()


def update_portfolio_risk(p: dict):
    conn = open_db(readonly=False)
    if conn is None:
        return 503, {"error": "دیتابیس آماده نیست"}
    try:
        cur = get_meta_json(conn, "portfolio_risk", {})
        for k in ("max_total_usdt_budget", "max_total_tmn_budget", "telegram_chat_id"):
            if k in p:
                cur[k] = str(p[k]).strip() if p[k] not in (None, "") else ""
        if p.get("telegram_token") and str(p["telegram_token"]).strip():
            cur["telegram_token"] = str(p["telegram_token"]).strip()
        if "max_base_exposure" in p and isinstance(p["max_base_exposure"], dict):
            cleaned = {}
            for asset, val in p["max_base_exposure"].items():
                if val not in (None, "") and D(val) > 0:
                    cleaned[str(asset).upper()] = str(D(val))
            cur["max_base_exposure"] = cleaned

        conn.execute(
            """INSERT INTO engine_meta (key, value, updated_at) VALUES ('portfolio_risk', ?, ?)
               ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at""",
            (json.dumps(cur), now_iso()),
        )
        add_audit(
            conn, None, "PORTFOLIO_RISK",
            f"USDT_cap={cur.get('max_total_usdt_budget') or '∞'}, TMN_cap={cur.get('max_total_tmn_budget') or '∞'}",
        )
        conn.commit()
        return 200, {"ok": True}
    finally:
        conn.close()


def queue_command(p: dict):
    conn = open_db(readonly=False)
    if conn is None:
        return 503, {"error": "دیتابیس آماده نیست"}
    try:
        bot_id = str(p.get("bot_id", "ALL")).strip()
        action = str(p.get("action", "")).strip().upper()
        valid = ("EMERGENCY_STOP", "CANCEL_ALL_BUYS", "RECONCILE", "RESET_PAPER", "DELETE_BOT", "GLOBAL_EMERGENCY_STOP")
        if action not in valid:
            return 400, {"error": "دستور نامعتبر است"}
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
        return json.loads(self.rfile.read(min(length, 65536)).decode("utf-8"))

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
            bot_id = (parse_qs(parsed.query).get("id") or [""])[0].strip()
            if not bot_id:
                self._send_json(400, {"error": "missing_bot_id"})
                return
            self._send_json(200, read_bot_detail(bot_id))
            return

        if path == "/api/export/trades":
            bot_id = (parse_qs(parsed.query).get("bot_id") or [""])[0].strip()
            csv_bytes = export_trades_csv(bot_id)
            fname = f"wallex_trades_{bot_id or 'all'}.csv"
            self.send_response(200)
            self.send_header("Content-Type", "text/csv; charset=utf-8")
            self.send_header("Content-Disposition", f'attachment; filename="{fname}"')
            self.send_header("Content-Length", str(len(csv_bytes)))
            self.end_headers()
            self.wfile.write(csv_bytes)
            return

        self._send_json(404, {"error": "not_found"})

    def do_POST(self):
        path = urlparse(self.path).path

        if path == "/api/login":
            try:
                payload = self._read_json_body()
            except Exception:
                self._send_json(400, {"error": "invalid_json"})
                return
            pwd = str(payload.get("password", ""))
            if not DASHBOARD_PASSWORD or hmac.compare_digest(pwd, DASHBOARD_PASSWORD):
                ck = f"{COOKIE_NAME}={make_session_token()}; Path=/; HttpOnly; SameSite=Lax; Max-Age=2592000"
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
            self._send_json(*create_bot_from_payload(payload))
        elif path == "/api/bots/batch":
            self._send_json(*batch_create_bots(payload))
        elif path == "/api/bots/clone":
            self._send_json(*clone_bot(payload))
        elif path == "/api/bots/update":
            self._send_json(*update_bot_from_payload(payload))
        elif path == "/api/bots/command":
            self._send_json(*queue_command(payload))
        elif path == "/api/portfolio/risk":
            self._send_json(*update_portfolio_risk(payload))
        elif path == "/api/portfolio/kill":
            self._send_json(*queue_command({"bot_id": "ALL", "action": "GLOBAL_EMERGENCY_STOP"}))
        else:
            self._send_json(404, {"error": "not_found"})


if __name__ == "__main__":
    server = ThreadingHTTPServer((HOST, PORT), DashboardHandler)
    log.info("Wallex Multi-Grid Dashboard v6 listening on http://%s:%s (DB: %s)", HOST, PORT, DB_PATH)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        log.info("Dashboard stopped.")
