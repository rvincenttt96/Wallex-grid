import os
import json
import hmac
import hashlib
import sqlite3
import logging
from datetime import datetime, timezone
from http import cookies
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("wallex-dashboard")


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
DB_PATH = os.getenv("DB_PATH", "wallex_grid_v4.sqlite3")
LOG_PATH = os.getenv("LOG_PATH", "wallex_grid_v4.log")
DASHBOARD_PASSWORD = os.getenv("DASHBOARD_PASSWORD", "").strip()
AUTH_SECRET = os.getenv("DASHBOARD_SECRET", hashlib.sha256(f"wg4:{DASHBOARD_PASSWORD}".encode()).hexdigest())
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
HTML_PATH = os.path.join(BASE_DIR, "dashboard.html")
COOKIE_NAME = "wg_session"


def make_session_token() -> str:
    return hmac.new(AUTH_SECRET.encode("utf-8"), b"wallex-grid-auth-v4", hashlib.sha256).hexdigest()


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


def open_db_readonly():
    if not os.path.exists(DB_PATH):
        return None
    uri = f"file:{os.path.abspath(DB_PATH)}?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=5)
    conn.row_factory = sqlite3.Row
    return conn


def tail_log(path: str, max_lines: int = 80) -> list:
    if not os.path.exists(path):
        return []
    try:
        with open(path, "r", encoding="utf-8", errors="replace") as f:
            lines = f.readlines()
        return [ln.rstrip("\r\n") for ln in lines[-max_lines:]]
    except Exception:
        return []


def read_dashboard_state() -> dict:
    conn = open_db_readonly()
    if conn is None:
        return {
            "ready": False,
            "online": False,
            "age_seconds": None,
            "config": {},
            "latest": None,
            "history": [],
            "subgrids": [],
            "trades": [],
            "wallet": {},
            "logs": tail_log(LOG_PATH, 60),
            "server_time": datetime.now(timezone.utc).isoformat(),
        }

    try:
        config = {}
        orderbook = None
        try:
            rows = conn.execute("SELECT key, value FROM bot_meta WHERE key IN ('config', 'orderbook')").fetchall()
            for row in rows:
                if row["key"] == "config":
                    config = json.loads(row["value"])
                elif row["key"] == "orderbook":
                    orderbook = json.loads(row["value"])
        except sqlite3.OperationalError:
            pass

        latest = None
        history = []
        try:
            snaps = conn.execute(
                "SELECT * FROM bot_snapshots ORDER BY id DESC LIMIT 300"
            ).fetchall()
            if snaps:
                latest = dict(snaps[0])
                history = [dict(r) for r in reversed(snaps)]
        except sqlite3.OperationalError:
            pass

        online = False
        age_seconds = None
        if latest and latest.get("created_at"):
            try:
                ts = datetime.fromisoformat(latest["created_at"])
                age_seconds = max(0, int((datetime.now(timezone.utc) - ts).total_seconds()))
                poll_s = float(config.get("poll_seconds", 3))
                online = age_seconds <= max(20, int(poll_s * 5))
            except Exception:
                pass

        subgrids = []
        try:
            rows = conn.execute(
                """SELECT * FROM subgrids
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
                   LIMIT 600"""
            ).fetchall()
            subgrids = [dict(r) for r in rows]
        except sqlite3.OperationalError:
            pass

        trades = []
        try:
            rows = conn.execute(
                "SELECT * FROM trade_history ORDER BY id DESC LIMIT 80"
            ).fetchall()
            trades = [dict(r) for r in rows]
        except sqlite3.OperationalError:
            pass

        wallet = {}
        try:
            rows = conn.execute("SELECT * FROM paper_wallet").fetchall()
            for r in rows:
                wallet[r["asset"]] = {"free": r["free"], "locked": r["locked"]}
        except sqlite3.OperationalError:
            pass

        return {
            "ready": True,
            "online": online,
            "age_seconds": age_seconds,
            "config": config,
            "orderbook": orderbook,
            "latest": latest,
            "history": history,
            "subgrids": subgrids,
            "trades": trades,
            "wallet": wallet,
            "logs": tail_log(LOG_PATH, 100),
            "server_time": datetime.now(timezone.utc).isoformat(),
        }
    finally:
        conn.close()


class DashboardHandler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        # Quiet normal polling logs
        if "/api/state" in (args[0] if args else ""):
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

    def _send_html(self, html_bytes: bytes):
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(html_bytes)))
        self.end_headers()
        self.wfile.write(html_bytes)

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path

        if path == "/" or path == "/index.html":
            try:
                with open(HTML_PATH, "rb") as f:
                    self._send_html(f.read())
            except FileNotFoundError:
                self._send_json(500, {"error": "dashboard.html not found"})
            return

        if path == "/api/auth":
            self._send_json(200, {
                "authenticated": is_authenticated(self),
                "password_enabled": bool(DASHBOARD_PASSWORD),
            })
            return

        if path == "/api/state":
            if not is_authenticated(self):
                self._send_json(401, {"error": "unauthorized"})
                return
            self._send_json(200, read_dashboard_state())
            return

        self._send_json(404, {"error": "not_found"})

    def do_POST(self):
        parsed = urlparse(self.path)
        path = parsed.path

        if path == "/api/login":
            length = int(self.headers.get("Content-Length", "0") or 0)
            raw = self.rfile.read(min(length, 4096))
            try:
                payload = json.loads(raw.decode("utf-8"))
            except Exception:
                self._send_json(400, {"error": "invalid_json"})
                return

            pwd = str(payload.get("password", ""))
            if not DASHBOARD_PASSWORD or hmac.compare_digest(pwd, DASHBOARD_PASSWORD):
                token = make_session_token()
                cookie_val = f"{COOKIE_NAME}={token}; Path=/; HttpOnly; SameSite=Lax; Max-Age=2592000"
                self._send_json(200, {"ok": True}, extra_headers=[("Set-Cookie", cookie_val)])
            else:
                self._send_json(401, {"ok": False, "error": "رمز عبور نادرست است"})
            return

        if path == "/api/logout":
            cookie_val = f"{COOKIE_NAME}=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0"
            self._send_json(200, {"ok": True}, extra_headers=[("Set-Cookie", cookie_val)])
            return

        self._send_json(404, {"error": "not_found"})


if __name__ == "__main__":
    server = ThreadingHTTPServer((HOST, PORT), DashboardHandler)
    log.info("Wallex Grid Dashboard listening on http://%s:%s (DB: %s)", HOST, PORT, DB_PATH)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        log.info("Dashboard stopped.")
