"""
SMS Forwarder server — single file.

- Phone app POSTs incoming SMS to /sms/ingest (needs device token)
- Your bot/laptop reads SMS from GET /sms?key=<api_key>  (supports since_id for 2-sec polling)
- You view/revoke keys at /owner  (password shown in terminal on first run)

Run:
    pip install -r requirements.txt
    python app.py
"""

import json
import secrets
import sqlite3
import time
from flask import Flask, request, jsonify, g, session, redirect, url_for, Response

app = Flask(__name__)
DB_PATH = "sms.db"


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
    conn.execute(
        """CREATE TABLE IF NOT EXISTS messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            sender TEXT, body TEXT, received_at INTEGER
        )"""
    )
    conn.execute(
        """CREATE TABLE IF NOT EXISTS config (
            key TEXT PRIMARY KEY, value TEXT
        )"""
    )

    def ensure(key, generator):
        cur = conn.execute("SELECT value FROM config WHERE key=?", (key,))
        if cur.fetchone() is None:
            conn.execute(
                "INSERT INTO config (key, value) VALUES (?, ?)",
                (key, generator()),
            )

    ensure("api_key", lambda: secrets.token_hex(16))
    ensure("device_token", lambda: secrets.token_hex(16))
    ensure("owner_password", lambda: secrets.token_hex(4))  # 8-char password
    ensure("flask_secret", lambda: secrets.token_hex(32))
    conn.commit()
    conn.close()


def cfg(key):
    db = get_db()
    row = db.execute("SELECT value FROM config WHERE key=?", (key,)).fetchone()
    return row["value"] if row else None


def set_cfg(key, value):
    db = get_db()
    db.execute(
        "INSERT INTO config (key, value) VALUES (?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (key, value),
    )
    db.commit()


# ---------------- Phone <-> Bot API ----------------

@app.route("/")
def home():
    return "SMS Forwarder server is running."


@app.route("/sms/ingest", methods=["POST"])
def ingest_sms():
    """Called BY YOUR PHONE APP whenever a new SMS arrives."""
    if request.headers.get("X-Device-Token") != cfg("device_token"):
        return jsonify({"error": "invalid device token"}), 403

    data = request.get_json(force=True, silent=True) or {}
    db = get_db()
    db.execute(
        "INSERT INTO messages (sender, body, received_at) VALUES (?, ?, ?)",
        (data.get("sender", "unknown"), data.get("body", ""), int(time.time())),
    )
    db.commit()
    return jsonify({"status": "stored"}), 201


@app.route("/sms", methods=["GET"])
def get_sms():
    """Called from your bot/laptop. Use since_id for 2-second polling."""
    if request.args.get("key") != cfg("api_key"):
        return jsonify({"error": "invalid api key"}), 403

    db = get_db()
    since_id = request.args.get("since_id")
    if since_id is not None:
        rows = db.execute(
            "SELECT id, sender, body, received_at FROM messages "
            "WHERE id > ? ORDER BY id ASC",
            (int(since_id),),
        ).fetchall()
    else:
        limit = int(request.args.get("limit", 50))
        rows = db.execute(
            "SELECT id, sender, body, received_at FROM messages "
            "ORDER BY id DESC LIMIT ?",
            (limit,),
        ).fetchall()
    return jsonify([dict(r) for r in rows])


@app.route("/sms/live", methods=["GET"])
def live_sms():
    """
    LIVE endpoint — open this and keep the connection open.
    As soon as a new SMS arrives on the phone, it gets pushed to you
    automatically. No need to track since_id yourself.

    Usage (curl):
        curl -N "http://<server>:5000/sms/live?key=<api_key>"

    Usage (Python):
        import requests
        r = requests.get(url, params={"key": api_key}, stream=True)
        for line in r.iter_lines():
            if line and line.startswith(b"data: "):
                msg = line[len(b"data: "):].decode()
                print(msg)   # new SMS as JSON string
    """
    key = request.args.get("key")
    if key != cfg("api_key"):
        return jsonify({"error": "invalid api key"}), 403

    def stream():
        # start from the newest message that already exists, so only
        # messages that arrive AFTER you connect get pushed
        with app.app_context():
            db = get_db()
            row = db.execute("SELECT MAX(id) AS m FROM messages").fetchone()
            last_id = row["m"] or 0

        # tell the client the connection is open
        yield "event: connected\ndata: ok\n\n"

        while True:
            with app.app_context():
                db = get_db()
                rows = db.execute(
                    "SELECT id, sender, body, received_at FROM messages "
                    "WHERE id > ? ORDER BY id ASC",
                    (last_id,),
                ).fetchall()
            for r in rows:
                last_id = r["id"]
                yield f"data: {json.dumps(dict(r))}\n\n"
            # small heartbeat so proxies/browsers don't time out the connection
            time.sleep(1)

    return Response(
        stream(),
        mimetype="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )


# ---------------- Owner dashboard ----------------

def owner_logged_in():
    return session.get("owner_ok") is True


@app.route("/owner", methods=["GET"])
def owner_page():
    app.secret_key = cfg("flask_secret")
    if not owner_logged_in():
        return LOGIN_HTML

    return DASHBOARD_HTML.format(
        api_key=cfg("api_key"),
        device_token=cfg("device_token"),
        endpoint=f"{request.host_url.rstrip('/')}/sms?key={cfg('api_key')}",
        live_endpoint=f"{request.host_url.rstrip('/')}/sms/live?key={cfg('api_key')}",
    )


@app.route("/owner/login", methods=["POST"])
def owner_login():
    app.secret_key = cfg("flask_secret")
    if request.form.get("password") == cfg("owner_password"):
        session["owner_ok"] = True
    return redirect(url_for("owner_page"))


@app.route("/owner/logout", methods=["POST"])
def owner_logout():
    session.clear()
    return redirect(url_for("owner_page"))


@app.route("/owner/regenerate/api_key", methods=["POST"])
def regen_api_key():
    if not owner_logged_in():
        return redirect(url_for("owner_page"))
    set_cfg("api_key", secrets.token_hex(16))
    return redirect(url_for("owner_page"))


@app.route("/owner/regenerate/device_token", methods=["POST"])
def regen_device_token():
    if not owner_logged_in():
        return redirect(url_for("owner_page"))
    set_cfg("device_token", secrets.token_hex(16))
    return redirect(url_for("owner_page"))


LOGIN_HTML = """
<!doctype html><html><body style="font-family:sans-serif;max-width:360px;margin:80px auto">
<h2>Owner Login</h2>
<form method="post" action="/owner/login">
  <input type="password" name="password" placeholder="Owner password" style="width:100%;padding:8px">
  <button type="submit" style="margin-top:10px;padding:8px 16px">Login</button>
</form>
</body></html>
"""

DASHBOARD_HTML = """
<!doctype html><html><body style="font-family:sans-serif;max-width:560px;margin:40px auto">
<h2>Owner Dashboard</h2>

<p><b>API key</b> (for your bot/laptop):<br>
<code>{api_key}</code></p>
<form method="post" action="/owner/regenerate/api_key">
  <button type="submit">Revoke & generate new API key</button>
</form>

<hr>

<p><b>Device token</b> (used by the phone app):<br>
<code>{device_token}</code></p>
<form method="post" action="/owner/regenerate/device_token">
  <button type="submit">Revoke & generate new device token</button>
</form>

<hr>

<p><b>Live endpoint for your bot</b> (keep this connection open — new SMS push automatically):<br>
<code>{live_endpoint}</code></p>

<p style="color:#666;font-size:13px">(Old-style polling endpoint, if you ever need it: <code>{endpoint}</code>)</p>

<form method="post" action="/owner/logout">
  <button type="submit">Logout</button>
</form>
</body></html>
"""


if __name__ == "__main__":
    init_db()
    print("=" * 60)
    conn = sqlite3.connect(DB_PATH)
    row = lambda k: conn.execute("SELECT value FROM config WHERE key=?", (k,)).fetchone()[0]
    print(f"API KEY (give to your bot):          {row('api_key')}")
    print(f"DEVICE TOKEN (put in Android app):   {row('device_token')}")
    print(f"OWNER PASSWORD (for /owner page):     {row('owner_password')}")
    conn.close()
    print("=" * 60)
    app.run(host="0.0.0.0", port=5000)
