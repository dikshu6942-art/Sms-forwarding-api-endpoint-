"""
SMS Forwarder server: 6 devices ke SMS ek jagah.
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
DEVICE_NAMES = ["Device 1", "Device 2", "Device 3", "Device 4", "Device 5", "Device 6"]
MSG_COLS = "id, device, sender, body, received_at"
ONLINE_THRESHOLD = 60


@app.after_request
def add_cors_headers(resp):
    resp.headers["Access-Control-Allow-Origin"] = "*"
    resp.headers["Access-Control-Allow-Headers"] = "Content-Type, X-Device-Token"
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
    conn.execute("UPDATE messages SET device='Device 1' WHERE device IS NULL OR device='Phone 1'")
    conn.execute("UPDATE messages SET device=REPLACE(device, 'Phone ', 'Device ')")

    conn.execute("""CREATE TABLE IF NOT EXISTS devices (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT UNIQUE NOT NULL,
        token TEXT UNIQUE NOT NULL,
        last_seen INTEGER DEFAULT 0)""")
    conn.execute("CREATE TABLE IF NOT EXISTS config (key TEXT PRIMARY KEY, value TEXT)")

    dev_cols = [r[1] for r in conn.execute("PRAGMA table_info(devices)")]
    if "last_seen" not in dev_cols:
        conn.execute("ALTER TABLE devices ADD COLUMN last_seen INTEGER DEFAULT 0")

    def ensure(key, make):
        if conn.execute("SELECT 1 FROM config WHERE key=?", (key,)).fetchone() is None:
            conn.execute("INSERT INTO config (key, value) VALUES (?, ?)", (key, make()))

    ensure("api_key", lambda: secrets.token_hex(16))
    ensure("owner_password", lambda: secrets.token_hex(4))
    ensure("flask_secret", lambda: secrets.token_hex(32))

    old = conn.execute("SELECT value FROM config WHERE key='device_token'").fetchone()
    for name in DEVICE_NAMES:
        if conn.execute("SELECT 1 FROM devices WHERE name=?", (name,)).fetchone() is None:
            token = old[0] if (name == "Device 1" and old and not conn.execute(
                "SELECT 1 FROM devices WHERE token=?", (old[0],)).fetchone()) else secrets.token_hex(16)
            conn.execute("INSERT INTO devices (name, token) VALUES (?, ?)", (name, token))

    for i in range(1, 7):
        conn.execute("UPDATE devices SET name=? WHERE name=?", (f"Device {i}", f"Phone {i}"))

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
    dev = get_db().execute("SELECT id, name FROM devices WHERE token=?", (token,)).fetchone()
    if dev is None:
        return jsonify({"error": "invalid device token"}), 403

    data = request.get_json(force=True, silent=True) or {}
    db = get_db()
    db.execute(
        "INSERT INTO messages (device, sender, body, received_at) VALUES (?, ?, ?, ?)",
        (dev["name"], data.get("sender", "unknown"), data.get("body", ""), int(time.time())),
    )
    db.execute("UPDATE devices SET last_seen=? WHERE id=?", (int(time.time()), dev["id"]))
    db.commit()
    return jsonify({"status": "stored", "device": dev["name"]}), 201


# ---------------- Bot / dashboard API ----------------

@app.route("/sms", methods=["GET"])
def get_sms():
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
*{box-sizing:border-box;font-family:'Share Tech Mono',monospace}
body{background:#000;color:#00ff00;margin:0;padding:32px 16px}
.wrap{max-width:900px;margin:0 auto}
h1{font-size:26px;margin:0 0 4px;color:#00ff00;text-shadow:0 0 12px #00ff00;letter-spacing:2px}
.sub{color:#008800;font-size:13px;margin-bottom:22px;letter-spacing:1px}
.section{font-weight:600;margin:26px 0 10px;font-size:15px;color:#00ff00;text-transform:uppercase;letter-spacing:2px}
.card{border:1px solid #004d00;background:rgba(0,20,0,0.6);border-radius:10px;padding:16px;margin-bottom:14px}
.name{font-weight:600;font-size:16px;margin-bottom:8px;color:#00ff00;letter-spacing:1px}
.label{color:#008800;font-size:12px;margin-bottom:4px;text-transform:uppercase}
code{display:block;background:#000;color:#39ff7a;padding:10px 12px;border-radius:6px;font-size:12px;word-break:break-all;margin:8px 0;border:1px solid #004d00}
button{background:transparent;color:#00ff00;border:1px solid #00ff00;border-radius:6px;padding:8px 14px;cursor:pointer;font-size:12px;font-family:inherit;text-transform:uppercase;letter-spacing:1px}
button:hover{background:#00ff00;color:#000}
select{padding:8px 10px;border:1px solid #00ff00;border-radius:6px;font-size:13px;background:#000;color:#00ff00;font-family:inherit}
.row{display:flex;gap:10px;align-items:center;flex-wrap:wrap;margin-bottom:12px}
.status{font-size:12px;padding:3px 8px;border-radius:4px;margin-left:10px;text-transform:uppercase;letter-spacing:1px}
.online{background:#003300;color:#00ff00;border:1px solid #00ff00}
.offline{background:#330000;color:#ff3333;border:1px solid #ff3333}
.api-card{border:1px solid #004d00;background:rgba(0,20,0,0.6);border-radius:10px;padding:16px;margin-bottom:12px}
.api-card .endpoint{color:#fff;font-weight:bold;font-size:13px;margin-bottom:6px}
.api-card pre{background:#000;color:#39ff7a;padding:10px;border-radius:6px;font-size:11px;overflow-x:auto;border:1px solid #004d00;margin:6px 0 0}

/* OTP MODAL */
#otp-modal{display:none;position:fixed;top:0;left:0;width:100%;height:100%;background:rgba(0,0,0,0.9);z-index:1000;padding:20px}
#otp-modal.active{display:flex;align-items:center;justify-content:center}
.otp-box{width:100%;max-width:700px;background:#000;border:1px solid #00ff00;border-radius:12px;padding:20px;position:relative}
.otp-header{display:flex;justify-content:space-between;align-items:center;margin-bottom:15px;border-bottom:1px solid #003300;padding-bottom:10px}
.otp-terminal{background:#000;height:300px;overflow-y:auto;border:1px solid #003300;padding:10px;font-size:13px}
.ping-line{color:#008800;font-size:11px;margin-bottom:4px}
.otp-item{background:rgba(0,30,0,0.8);border-left:3px solid #00ff00;padding:10px;margin-bottom:10px;animation:fadeIn 0.3s}
@keyframes fadeIn{from{opacity:0}to{opacity:1}}
.close-btn{background:transparent;border:1px solid #ff3333;color:#ff3333;padding:5px 10px;border-radius:4px;cursor:pointer}
"""

OWNER_PAGE = """<!doctype html><html><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>OWNER PANEL</title><style>__CSS__</style></head><body><div class="wrap">
<h1>OWNER PANEL</h1>
<div class="sub">__COUNT__ DEVICES REGISTERED</div>

<div class="section">Quick Actions</div>
<div class="card">
  <button onclick="openOtpModal()">🔍 GET OTPs (Live)</button>
</div>

<div class="section">Devices</div>
__CARDS__

<div class="section">API Key</div>
<div class="card">
  <div class="label">Dashboard aur bot ke liye</div>
  <code>__API_KEY__</code>
  <form method="post" action="/owner/regenerate/api_key">
    <button type="submit">Naya API Key Banao</button>
  </form>
</div>

<div class="section">API Endpoints (JSON)</div>
__ENDPOINTS__

<form method="post" action="/owner/logout">
  <button type="submit">Logout</button>
</form>
</div>

<!-- OTP Modal -->
<div id="otp-modal">
  <div class="otp-box">
    <div class="otp-header">
      <h2 style="margin:0;color:#00ff00;font-size:16px;">🔍 LIVE OTP STREAM</h2>
      <button class="close-btn" onclick="closeOtpModal()">CLOSE</button>
    </div>
    <div class="row">
      <select id="otp-device-select">
        <option value="">-- Select Device --</option>
        __DEVICE_OPTIONS__
      </select>
      <button id="start-stream-btn" onclick="startStream()">START STREAM</button>
    </div>
    <div class="otp-terminal" id="otp-terminal">
      <div class="ping-line">Select a device and click START STREAM...</div>
    </div>
  </div>
</div>

<script>
const API_KEY = "__API_KEY__";
let eventSource = null;

function openOtpModal() {
  document.getElementById('otp-modal').classList.add('active');
}

function closeOtpModal() {
  document.getElementById('otp-modal').classList.remove('active');
  if (eventSource) {
    eventSource.close();
    eventSource = null;
  }
}

function startStream() {
  const device = document.getElementById('otp-device-select').value;
  if (!device) {
    alert("Select a device first!");
    return;
  }

  const terminal = document.getElementById('otp-terminal');
  terminal.innerHTML = '<div class="ping-line">Connecting to ' + device + '...</div>';

  if (eventSource) eventSource.close();

  const url = "/sms/live?key=" + encodeURIComponent(API_KEY) + "&device=" + encodeURIComponent(device);
  eventSource = new EventSource(url);

  eventSource.addEventListener('connected', () => {
    terminal.innerHTML += '<div class="ping-line">● CONNECTED. Waiting for OTPs...</div>';
  });

  eventSource.onmessage = (e) => {
    const data = JSON.parse(e.data);
    terminal.innerHTML += `
      <div class="otp-item">
        <div style="color:#888;font-size:11px">${data.device} | ${data.sender} | ${new Date(data.received_at * 1000).toLocaleTimeString()}</div>
        <div style="color:#00ff00;font-size:14px;margin-top:4px">${data.body}</div>
      </div>
    `;
    terminal.scrollTop = terminal.scrollHeight;
  };

  eventSource.onerror = () => {
    terminal.innerHTML += '<div class="ping-line" style="color:#ff3333">Connection lost. Reconnecting...</div>';
  };
}

// Ping animation
setInterval(() => {
  const terminal = document.getElementById('otp-terminal');
  if (document.getElementById('otp-modal').classList.contains('active') && terminal.querySelector('.otp-item')) {
    terminal.innerHTML += '<div class="ping-line">ping...</div>';
    terminal.scrollTop = terminal.scrollHeight;
  }
}, 3000);
</script>
</body></html>"""

LOGIN_PAGE = """<!doctype html><html><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>OWNER LOGIN</title><style>__CSS__</style></head><body><div class="wrap" style="max-width:340px;margin-top:80px">
<h1>OWNER LOGIN</h1>
<form method="post" action="/owner/login">
<input type="password" name="password" placeholder="Owner password"
 style="width:100%;padding:10px;border:1px solid #00ff00;border-radius:6px;box-sizing:border-box;background:#000;color:#00ff00;font-family:inherit">
<button type="submit" style="margin-top:10px;width:100%">LOGIN</button>
</form></div></body></html>"""


def owner_logged_in():
    return session.get("owner_ok") is True


def device_status(last_seen):
    now = int(time.time())
    if last_seen and (now - last_seen) <= ONLINE_THRESHOLD:
        return "online"
    return "offline"


@app.route("/owner", methods=["GET"])
def owner_page():
    if not owner_logged_in():
        return LOGIN_PAGE.replace("__CSS__", CSS)

    base = request.host_url.rstrip("/")
    api_key = cfg("api_key")
    devices = get_db().execute("SELECT id, name, token, last_seen FROM devices ORDER BY id").fetchall()

    cards = ""
    device_options = ""
    for d in devices:
        name = html.escape(d["name"])
        status = device_status(d["last_seen"])
        status_html = f'<span class="status {status}">{status}</span>'
        cards += (
            '<div class="card">'
            f'<div class="name">{name} {status_html}</div>'
            '<div class="label">Device Token (phone app me paste karo)</div>'
            f'<code>{d["token"]}</code>'
            f'<form method="post" action="/owner/device/{d["id"]}/regen">'
            '<button type="submit">Naya Token Banao</button></form>'
            '</div>'
        )
        device_options += f'<option value="{name}">{name}</option>'

    endpoints = [
        ("GET /sms?key=API_KEY", {"type": "array", "description": "Latest SMS", "example": [{"id": 1, "device": "Device 1", "sender": "+91...", "body": "Your OTP is 123456", "received_at": 1700000000}]}),
        ("POST /sms/ingest", {"type": "object", "headers": {"X-Device-Token": "DEVICE_TOKEN"}, "body": {"sender": "+91...", "body": "SMS text"}, "response": {"status": "stored", "device": "Device 1"}}),
        ("GET /sms/live?key=API_KEY", {"type": "stream", "description": "SSE live stream of new SMS"}),
    ]

    endpoints_html = ""
    for endpoint, example in endpoints:
        example_json = json.dumps(example, indent=2)
        endpoints_html += f'<div class="api-card"><div class="endpoint">{endpoint}</div><pre>{html.escape(example_json)}</pre></div>'

    return (OWNER_PAGE
            .replace("__CSS__", CSS)
            .replace("__COUNT__", str(len(devices)))
            .replace("__CARDS__", cards)
            .replace("__API_KEY__", api_key)
            .replace("__DEVICE_OPTIONS__", device_options)
            .replace("__ENDPOINTS__", endpoints_html))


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
    print("OWNER PASSWORD: ", os.environ.get("OWNER_PASSWORD") or _read_config("owner_password"))
    conn = sqlite3.connect(DB_PATH)
    for name, token in conn.execute("SELECT name, token FROM devices ORDER BY id"):
        print(f"{name:<10} token: {token}")
    conn.close()
    print("=" * 60)
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 5000)))
