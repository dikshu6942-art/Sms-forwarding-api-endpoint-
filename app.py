"""
SMS Forwarder server: 6 phones ke SMS ek jagah.

- Har phone ka apna device token (owner page pe milega)
- Har SMS pe device ka naam save hota hai
- /owner pe live SMS, device filter aur Refresh
- OWNER_PASSWORD env variable se password set hota hai (na ho to startup pe print)
"""

import html
import json
import os
import secrets
import sqlite3
import time
from urllib.parse import quote

from flask import Flask, request, jsonify, g, session, redirect, url_for, Response

app = Flask(__name__)
DB_PATH = "sms.db"
DEVICE_NAMES = ["Phone 1", "Phone 2", "Phone 3", "Phone 4", "Phone 5", "Phone 6"]
MSG_COLS = "id, device, sender, body, received_at"


@app.after_request
def add_cors_headers(resp):
    resp.headers["Access-Control-Allow-Origin"] = "*"
    resp.headers["Access-Control-Allow-Headers"] = "Content-Type"
    return resp


# ---------------- DB ----------------

def get_db():
    if "db" not in g:
        g.db = sqlite3.connect(DB_PATH)
        g.db.row_factory = sqlite3.Row
    return g.db


@app.teardown_appcontext
def close_db(_exc):
    db = g.pop("db", None)
    if db is not None:
        db.close()


def init_db():
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""CREATE TABLE IF NOT EXISTS messages (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        device TEXT, sender TEXT, body TEXT, received_at INTEGER)""")
    cols = [r[1] for r in conn.execute("PRAGMA table_info(messages)")]
    if "device" not in cols:
        conn.execute("ALTER TABLE messages ADD COLUMN device TEXT")
    conn.execute("UPDATE messages SET device='Phone 1' WHERE device IS NULL")

    conn.execute("""CREATE TABLE IF NOT EXISTS devices (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT UNIQUE NOT NULL,
        token TEXT UNIQUE NOT NULL)""")
    conn.execute("CREATE TABLE IF NOT EXISTS config (key TEXT PRIMARY KEY, value TEXT)")

    def ensure(key, make):
        if conn.execute("SELECT 1 FROM config WHERE key=?", (key,)).fetchone() is None:
            conn.execute("INSERT INTO config (key, value) VALUES (?, ?)", (key, make()))

    ensure("api_key", lambda: secrets.token_hex(16))
    ensure("owner_password", lambda: secrets.token_hex(4))
    ensure("flask_secret", lambda: secrets.token_hex(32))

    # Har naam ka device bana do agar pehle se nahi hai.
    # Purana device_token (agar tha) Phone 1 ko milega, taaki existing phone chalta rahe.
    old = conn.execute("SELECT value FROM config WHERE key='device_token'").fetchone()
    for name in DEVICE_NAMES:
        if conn.execute("SELECT 1 FROM devices WHERE name=?", (name,)).fetchone() is None:
            token = old[0] if (name == "Phone 1" and old and not conn.execute(
                "SELECT 1 FROM devices WHERE token=?", (old[0],)).fetchone()) else secrets.token_hex(16)
            conn.execute("INSERT INTO devices (name, token) VALUES (?, ?)", (name, token))

    conn.commit()
    conn.close()


def cfg(key):
    row = get_db().execute("SELECT value FROM config WHERE key=?", (key,)).fetchone()
    return row["value"] if row else None


def set_cfg(key, value):
    db = get_db()
    db.execute(
        "INSERT INTO config (key, value) VALUES (?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (key, value),
    )
    db.commit()


def owner_password():
    # env variable ho to wahi use hoga, warna DB wala
    return os.environ.get("OWNER_PASSWORD") or cfg("owner_password")


def fetch_after(last_id, device=None):
    sql = f"SELECT {MSG_COLS} FROM messages WHERE id > ?"
    params = [last_id]
    if device:
        sql += " AND device = ?"
        params.append(device)
    sql += " ORDER BY id ASC"
    return get_db().execute(sql, params).fetchall()


# ---------------- Phone -> Server ----------------

@app.route("/")
def home():
    return "SMS Forwarder server is running."


@app.route("/sms/ingest", methods=["POST"])
def ingest_sms():
    token = request.headers.get("X-Device-Token", "")
    dev = get_db().execute("SELECT name FROM devices WHERE token=?", (token,)).fetchone()
    if dev is None:
        return jsonify({"error": "invalid device token"}), 403

    data = request.get_json(force=True, silent=True) or {}
    db = get_db()
    db.execute(
        "INSERT INTO messages (device, sender, body, received_at) VALUES (?, ?, ?, ?)",
        (dev["name"], data.get("sender", "unknown"), data.get("body", ""), int(time.time())),
    )
    db.commit()
    return jsonify({"status": "stored", "device": dev["name"]}), 201


# ---------------- Bot / dashboard API ----------------

@app.route("/sms", methods=["GET"])
def get_sms():
    """
    /sms?key=KEY                  -> latest 50 (sab devices)
    /sms?key=KEY&device=Phone 2   -> sirf Phone 2
    /sms?key=KEY&since_id=123     -> id 123 ke baad ke naye
    """
    if request.args.get("key") != cfg("api_key"):
        return jsonify({"error": "invalid api key"}), 403

    device = request.args.get("device")
    since_id = request.args.get("since_id")
    sql = f"SELECT {MSG_COLS} FROM messages WHERE 1=1"
    params = []
    if since_id is not None:
        sql += " AND id > ?"
        params.append(int(since_id))
    if device:
        sql += " AND device = ?"
        params.append(device)
    if since_id is not None:
        sql += " ORDER BY id ASC"
    else:
        sql += " ORDER BY id DESC LIMIT ?"
        params.append(int(request.args.get("limit", 50)))

    rows = get_db().execute(sql, params).fetchall()
    return jsonify([dict(r) for r in rows])


@app.route("/sms/live", methods=["GET"])
def live_sms():
    """Live stream (SSE). device=... dene pe sirf us phone ke naye SMS."""
    if request.args.get("key") != cfg("api_key"):
        return jsonify({"error": "invalid api key"}), 403
    device = request.args.get("device") or None

    def stream():
        with app.app_context():
            row = get_db().execute("SELECT MAX(id) AS m FROM messages").fetchone()
            last_id = row["m"] or 0

        yield "event: connected\ndata: ok\n\n"

        while True:
            with app.app_context():
                rows = fetch_after(last_id, device)
            for r in rows:
                last_id = r["id"]
                yield f"data: {json.dumps(dict(r))}\n\n"
            yield ": ping\n\n"
            time.sleep(1)

    return Response(stream(), mimetype="text/event-stream",
                    headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


# ---------------- Owner panel ----------------

CSS = """
*{box-sizing:border-box}
body{font-family:-apple-system,Segoe UI,Roboto,sans-serif;background:#fff;color:#111;margin:0;padding:32px 16px}
.wrap{max-width:780px;margin:0 auto}
h1{font-size:22px;margin:0 0 4px}
.sub{color:#777;font-size:13px;margin-bottom:22px}
.section{font-weight:600;margin:26px 0 10px;font-size:15px}
.card{border:1px solid #e5e5e5;border-radius:12px;padding:16px;margin-bottom:12px}
.name{font-weight:600;font-size:15px;margin-bottom:6px}
.label{color:#666;font-size:13px;margin-bottom:4px}
code{display:block;background:#0b1a0f;color:#39ff7a;padding:10px 12px;border-radius:8px;
font-size:12px;word-break:break-all;margin:8px 0}
button{background:#111;color:#fff;border:0;border-radius:8px;padding:8px 14px;cursor:pointer;font-size:13px}
button.ghost{background:#fff;color:#111;border:1px solid #ccc}
select{padding:8px 10px;border:1px solid #ccc;border-radius:8px;font-size:13px;background:#fff}
.row{display:flex;gap:10px;align-items:center;flex-wrap:wrap;margin-bottom:12px}
#status{font-size:13px;color:#777}
#feed .msg{border-left:3px solid #39ff7a;background:#f7fdf9;border-radius:8px;padding:10px 12px;margin-bottom:10px}
#feed .mh{font-size:12px;color:#555;margin-bottom:6px}
#feed .mb{white-space:pre-wrap;font-size:14px;line-height:1.5}
#feed .empty{color:#999;text-align:center;padding:20px}
"""

OWNER_PAGE = """<!doctype html><html><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Owner Panel</title><style>__CSS__</style></head><body><div class="wrap">
<h1>Owner Panel</h1>
<div class="sub">__COUNT__ devices</div>

<div class="section">Live SMS</div>
<div class="card">
  <div class="row">
    <select id="filter">__OPTIONS__</select>
    <span id="status">connecting...</span>
    <button id="refresh" class="ghost">Refresh</button>
  </div>
  <div id="feed"></div>
</div>

<div class="section">Devices</div>
__CARDS__

<div class="section">API key</div>
<div class="card">
  <div class="label">Dashboard aur bot ke liye</div>
  <code>__API_KEY__</code>
  <form method="post" action="/owner/regenerate/api_key">
    <button type="submit" class="ghost">Naya API key banao</button>
  </form>
</div>

<div class="section">Live endpoints</div>
__LINKS__

<form method="post" action="/owner/logout">
  <button type="submit" class="ghost">Logout</button>
</form>
</div>
<script>__JS__</script>
</body></html>"""

OWNER_JS = """
const SERVER = "__BASE__";
const KEY = "__KEY__";
const msgs = new Map();
let es = null;
const feed = document.getElementById("feed");
const statusEl = document.getElementById("status");
const filterEl = document.getElementById("filter");

function render() {
  const f = filterEl.value;
  const list = [...msgs.values()].filter(m => !f || m.device === f).sort((a, b) => b.id - a.id);
  feed.innerHTML = "";
  if (!list.length) {
    feed.innerHTML = '<div class="empty">Abhi koi SMS nahi</div>';
    return;
  }
  for (const m of list) {
    const d = document.createElement("div");
    d.className = "msg";
    const h = document.createElement("div");
    h.className = "mh";
    h.textContent = "[" + m.device + "] " + m.sender + " · " + new Date(m.received_at * 1000).toLocaleString();
    const b = document.createElement("div");
    b.className = "mb";
    b.textContent = m.body;
    d.append(h, b);
    feed.append(d);
  }
}

async function load() {
  const f = filterEl.value;
  let url = SERVER + "/sms?key=" + encodeURIComponent(KEY) + "&limit=100";
  if (f) url += "&device=" + encodeURIComponent(f);
  const r = await fetch(url);
  (await r.json()).forEach(m => msgs.set(m.id, m));
  render();
}

function connect() {
  if (es) es.close();
  const f = filterEl.value;
  let url = SERVER + "/sms/live?key=" + encodeURIComponent(KEY);
  if (f) url += "&device=" + encodeURIComponent(f);
  statusEl.textContent = "connecting...";
  es = new EventSource(url);
  es.addEventListener("connected", () => statusEl.textContent = "● live");
  es.onmessage = (e) => {
    const m = JSON.parse(e.data);
    msgs.set(m.id, m);
    render();
  };
  es.onerror = () => statusEl.textContent = "reconnecting...";
}

async function refresh() {
  msgs.clear();
  await load();
  connect();
}

filterEl.onchange = refresh;
document.getElementById("refresh").onclick = refresh;
refresh();
"""

LOGIN_PAGE = """<!doctype html><html><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Owner Login</title><style>__CSS__</style></head><body><div class="wrap" style="max-width:340px;margin-top:80px">
<h1>Owner Login</h1>
<form method="post" action="/owner/login">
<input type="password" name="password" placeholder="Owner password"
 style="width:100%;padding:10px;border:1px solid #ccc;border-radius:8px;box-sizing:border-box">
<button type="submit" style="margin-top:10px;width:100%">Login</button>
</form></div></body></html>"""


def owner_logged_in():
    return session.get("owner_ok") is True


@app.route("/owner", methods=["GET"])
def owner_page():
    if not owner_logged_in():
        return LOGIN_PAGE.replace("__CSS__", CSS)

    base = request.host_url.rstrip("/")
    api_key = cfg("api_key")
    devices = get_db().execute("SELECT id, name, token FROM devices ORDER BY id").fetchall()

    options = '<option value="">Sab devices</option>'
    cards = ""
    links = ""
    for d in devices:
        name = html.escape(d["name"])
        options += f'<option value="{name}">{name}</option>'
        cards += (
            '<div class="card">'
            f'<div class="name">{name}</div>'
            '<div class="label">Device token (phone app me paste karo)</div>'
            f'<code>{d["token"]}</code>'
            f'<form method="post" action="/owner/device/{d["id"]}/regen">'
            '<button type="submit" class="ghost">Naya token banao</button></form>'
            '</div>'
        )
        live = f'{base}/sms/live?key={api_key}&device={quote(d["name"])}'
        links += f'<div class="card"><div class="name">{name}</div><code>{live}</code></div>'

    js = OWNER_JS.replace("__BASE__", base).replace("__KEY__", api_key)
    return (OWNER_PAGE
            .replace("__CSS__", CSS)
            .replace("__COUNT__", str(len(devices)))
            .replace("__OPTIONS__", options)
            .replace("__CARDS__", cards)
            .replace("__API_KEY__", api_key)
            .replace("__LINKS__", links)
            .replace("__JS__", js))


@app.route("/owner/login", methods=["POST"])
def owner_login():
    if request.form.get("password") == owner_password():
        session["owner_ok"] = True
    return redirect(url_for("owner_page"))


@app.route("/owner/logout", methods=["POST"])
def owner_logout():
    session.clear()
    return redirect(url_for("owner_page"))


@app.route("/owner/regenerate/api_key", methods=["POST"])
def regen_api_key():
    if owner_logged_in():
        set_cfg("api_key", secrets.token_hex(16))
    return redirect(url_for("owner_page"))


@app.route("/owner/device/<int:dev_id>/regen", methods=["POST"])
def regen_device(dev_id):
    if owner_logged_in():
        db = get_db()
        db.execute("UPDATE devices SET token=? WHERE id=?", (secrets.token_hex(16), dev_id))
        db.commit()
    return redirect(url_for("owner_page"))


# ---------------- Startup ----------------

init_db()


def _read_config(key):
    conn = sqlite3.connect(DB_PATH)
    try:
        return conn.execute("SELECT value FROM config WHERE key=?", (key,)).fetchone()[0]
    finally:
        conn.close()


app.secret_key = _read_config("flask_secret")


if __name__ == "__main__":
    print("=" * 60)
    print("API KEY:        ", _read_config("api_key"))
    print("OWNER PASSWORD: ", owner_password())
    conn = sqlite3.connect(DB_PATH)
    for name, token in conn.execute("SELECT name, token FROM devices ORDER BY id"):
        print(f"{name:<10} token: {token}")
    conn.close()
    print("=" * 60)
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 5000)))
