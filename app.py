"""FleetOps: ingest -> durable inbox -> rules -> incidents -> notification outbox."""
import hashlib, hmac, json, logging, math, os, re, sqlite3, threading, time, urllib.request
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

SECRET = os.getenv("DEVICE_SECRET", "dev-secret").encode()
MAX_PENDING = int(os.getenv("MAX_PENDING", "5000"))
WEBHOOK = os.getenv("WEBHOOK_URL")
LOCK = threading.RLock()
START = time.time()
log = logging.getLogger("fleetops")

SCHEMA = """
CREATE TABLE IF NOT EXISTS devices(id TEXT PRIMARY KEY, last_seen REAL);
CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY, device TEXT, event_id TEXT, type TEXT,
 ts REAL, received REAL, payload TEXT, processed INT DEFAULT 0, attempts INT DEFAULT 0, error TEXT,
 UNIQUE(device,event_id));
CREATE INDEX IF NOT EXISTS pending ON events(processed,seq);
CREATE TABLE IF NOT EXISTS rules(id INTEGER PRIMARY KEY, name TEXT, kind TEXT, config TEXT);
CREATE TABLE IF NOT EXISTS incidents(id INTEGER PRIMARY KEY, rule_id INT, rule TEXT, device TEXT,
 state TEXT, opened REAL, first_ts REAL, last_ts REAL, hits INT, acked_at REAL, resolved_at REAL);
CREATE UNIQUE INDEX IF NOT EXISTS one_active ON incidents(rule_id,device) WHERE state!='resolved';
CREATE TABLE IF NOT EXISTS incident_events(incident INT, seq INT, UNIQUE(incident,seq));
CREATE TABLE IF NOT EXISTS outbox(incident INT UNIQUE, status TEXT DEFAULT 'pending',
 attempts INT DEFAULT 0, next_at REAL DEFAULT 0, error TEXT);
CREATE TABLE IF NOT EXISTS decisions(at REAL, device TEXT, event_id TEXT, rule_id INT, outcome TEXT);
CREATE TABLE IF NOT EXISTS rejected(at REAL, device TEXT, reason TEXT, raw TEXT);
"""

def connect(path):
    c = sqlite3.connect(path, isolation_level=None, check_same_thread=False, timeout=10)
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("PRAGMA synchronous=FULL")
    c.executescript(SCHEMA)
    return c

@contextmanager
def tx(c):
    with LOCK:
        c.execute("BEGIN IMMEDIATE")
        try:
            yield
            c.execute("COMMIT")
        except BaseException:
            c.execute("ROLLBACK")
            raise

def token(device):
    return hmac.new(SECRET, device.encode(), hashlib.sha256).hexdigest()[:32]

def number(v):
    return type(v) in (int, float) and math.isfinite(v)

def validate(e, now):
    if not isinstance(e, dict): return "event must be an object"
    for k in ("event_id", "type"):
        if not isinstance(e.get(k), str) or not 0 < len(e[k]) <= 64: return f"bad {k}"
    if not number(e.get("ts")) or not 0 < e["ts"] <= now + 300: return "bad ts"
    if not isinstance(e.get("payload"), dict): return "payload must be an object"
    try: json.dumps(e["payload"], allow_nan=False)
    except ValueError: return "payload has NaN or Infinity"

def reject(c, device, reason, raw, now):
    c.execute("INSERT INTO rejected VALUES(?,?,?,?)", (now, device, reason, raw[:500]))
    log.warning("rejected device=%s reason=%s", device, reason)

def ingest(c, device, events, now=None):
    """Returns None when overloaded. Otherwise everything counted as accepted is committed."""
    now = now or time.time()
    out = {"accepted": 0, "duplicates": 0, "rejected": 0}
    with tx(c):
        pending = c.execute("SELECT count(*) FROM events WHERE processed=0").fetchone()[0]
        if pending + len(events) > MAX_PENDING: return None
        c.execute("INSERT INTO devices VALUES(?,?) ON CONFLICT(id) DO UPDATE SET last_seen=?",
                  (device, now, now))
        for e in events:
            why = validate(e, now)
            if why:
                reject(c, device, why, json.dumps(e), now)
                out["rejected"] += 1
                continue
            n = c.execute("INSERT OR IGNORE INTO events(device,event_id,type,ts,received,payload)"
                          " VALUES(?,?,?,?,?,?)", (device, e["event_id"], e["type"], e["ts"], now,
                          json.dumps(e["payload"]))).rowcount
            out["accepted" if n else "duplicates"] += 1
    return out

def match(kind, cfg, e):
    if kind == "event_type":
        ok = e["type"] == cfg["type"]
        return ok, f"type {e['type']} {'=' if ok else '!='} {cfg['type']}"
    if e["type"] != cfg.get("type", "reading"): return False, "other event type"
    v = json.loads(e["payload"]).get(cfg["field"])
    if not number(v): return False, f"{cfg['field']} missing or not numeric"
    return v > cfg["gt"], f"{cfg['field']}={v}, threshold {cfg['gt']}"

def open_or_update(c, r, device, ts, now):
    row = c.execute("SELECT id FROM incidents WHERE rule_id=? AND device=? AND state!='resolved'",
                    (r["id"], device)).fetchone()
    if row:
        c.execute("UPDATE incidents SET hits=hits+1, first_ts=min(first_ts,?), last_ts=max(last_ts,?)"
                  " WHERE id=?", (ts, ts, row["id"]))
        return row["id"], "added to active incident"
    i = c.execute("INSERT INTO incidents(rule_id,rule,device,state,opened,first_ts,last_ts,hits)"
                  " VALUES(?,?,?,'open',?,?,?,1)", (r["id"], r["name"], device, now, ts, ts)).lastrowid
    c.execute("INSERT INTO outbox(incident) VALUES(?)", (i,))
    log.info("incident=%s opened rule=%s device=%s", i, r["name"], device)
    return i, "opened incident"

def evaluate(c, e, now):
    for r in c.execute("SELECT * FROM rules WHERE kind!='silence'").fetchall():
        ok, why = match(r["kind"], json.loads(r["config"]), e)
        if ok:
            old = c.execute("SELECT id FROM incidents WHERE rule_id=? AND device=? AND state='resolved'"
                            " AND resolved_at>=? ORDER BY resolved_at LIMIT 1",
                            (r["id"], e["device"], e["ts"])).fetchone()
            if old: i, what = old["id"], "late event, attached to resolved incident"
            else: i, what = open_or_update(c, r, e["device"], e["ts"], now)
            c.execute("INSERT OR IGNORE INTO incident_events VALUES(?,?)", (i, e["seq"]))
            why += f"; {what} #{i}"
        c.execute("INSERT INTO decisions VALUES(?,?,?,?,?)", (now, e["device"], e["event_id"], r["id"], why))

def process_one(c, now=None):
    now = now or time.time()
    with LOCK:
        e = c.execute("SELECT * FROM events WHERE processed=0 ORDER BY seq LIMIT 1").fetchone()
        if not e: return False
        try:
            with tx(c):  # effects and the processed flag commit together
                evaluate(c, e, now)
                c.execute("UPDATE events SET processed=1 WHERE seq=?", (e["seq"],))
        except Exception as x:
            log.exception("processing failed seq=%s", e["seq"])
            with tx(c):
                c.execute("UPDATE events SET attempts=attempts+1, error=?,"
                          " processed=CASE WHEN attempts>=4 THEN 2 ELSE 0 END WHERE seq=?",
                          (str(x), e["seq"]))
    return True

def check_silence(c, now=None):
    now = now or time.time()
    with tx(c):
        for r in c.execute("SELECT * FROM rules WHERE kind='silence'").fetchall():
            limit = json.loads(r["config"])["seconds"]
            for d in c.execute("SELECT * FROM devices").fetchall():
                if now - max(d["last_seen"], START) <= limit: continue
                # one incident per outage: skip if active, or resolved since last contact
                if c.execute("SELECT 1 FROM incidents WHERE rule_id=? AND device=? AND (state!='resolved'"
                             " OR resolved_at>?)", (r["id"], d["id"], d["last_seen"])).fetchone(): continue
                i, _ = open_or_update(c, r, d["id"], d["last_seen"], now)
                c.execute("INSERT INTO decisions VALUES(?,?,NULL,?,?)",
                          (now, d["id"], r["id"], f"silent over {limit}s; opened incident #{i}"))

def send(incident, body):
    if not WEBHOOK:
        log.info("NOTIFY operator: %s", body)
        return
    req = urllib.request.Request(WEBHOOK, body.encode(),
        {"Content-Type": "application/json", "Idempotency-Key": f"incident-{incident}"})
    urllib.request.urlopen(req, timeout=5).close()

def notify_once(c, sender=send, now=None):
    now = now or time.time()
    with LOCK:
        o = c.execute("SELECT * FROM outbox WHERE status='pending' AND next_at<=? LIMIT 1", (now,)).fetchone()
        if not o: return False
        body = json.dumps(dict(c.execute("SELECT * FROM incidents WHERE id=?", (o["incident"],)).fetchone()))
    try:
        sender(o["incident"], body)  # outside the lock: a slow service must not stall ingest
        status, error, wait = "sent", None, 0
    except Exception as x:
        n = o["attempts"] + 1
        status, error, wait = ("failed" if n >= 10 else "pending"), str(x), min(2 ** n, 300)
        log.warning("notify failed incident=%s attempt=%s error=%s", o["incident"], n, x)
    with tx(c):
        c.execute("UPDATE outbox SET status=?, error=?, attempts=attempts+1, next_at=? WHERE incident=?",
                  (status, error, now + wait, o["incident"]))
    return True

def add_rule(c, name, kind, cfg):
    need = {"threshold": ("field", "gt"), "silence": ("seconds",), "event_type": ("type",)}
    if not name or kind not in need or not all(k in cfg for k in need[kind]):
        raise ValueError("invalid rule")
    if any(k in cfg and not number(cfg[k]) for k in ("gt", "seconds")):
        raise ValueError("gt and seconds must be numbers")
    with tx(c):
        return c.execute("INSERT INTO rules(name,kind,config) VALUES(?,?,?)",
                         (name, kind, json.dumps(cfg))).lastrowid

def act(c, incident, action, now=None):
    sql = {"ack": "state='acknowledged', acked_at=? WHERE state='open'",
           "resolve": "state='resolved', resolved_at=? WHERE state!='resolved'"}[action]
    with tx(c):
        return c.execute(f"UPDATE incidents SET {sql} AND id=?", (now or time.time(), incident)).rowcount == 1

def rows(c, sql, *a):
    return [dict(r) for r in c.execute(sql, a)]

def snapshot(c):
    now = time.time()
    one = lambda q: c.execute(q).fetchone()[0]
    with LOCK:
        return {"at": now,
          "devices": rows(c, "SELECT *, ?-last_seen<15 AS online FROM devices ORDER BY id", now),
          "events": rows(c, "SELECT * FROM events ORDER BY seq DESC LIMIT 30"),
          "incidents": rows(c, "SELECT * FROM incidents ORDER BY state='resolved', id DESC LIMIT 50"),
          "rules": rows(c, "SELECT * FROM rules"),
          "stats": {"events": one("SELECT count(*) FROM events"),
            "last minute": one(f"SELECT count(*) FROM events WHERE received>{now-60}"),
            "backlog": one("SELECT count(*) FROM events WHERE processed=0"),
            "dead events": one("SELECT count(*) FROM events WHERE processed=2"),
            "rejected": one("SELECT count(*) FROM rejected"),
            "unsent notices": one("SELECT count(*) FROM outbox WHERE status!='sent'")}}

BEAT = {}

class Handler(BaseHTTPRequestHandler):
    def reply(self, code, body, kind="application/json", headers=()):
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(code)
        for k, v in (("Content-Type", kind), ("Content-Length", str(len(data))), *headers):
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        url, c = urlparse(self.path), connect(self.server.db)
        try:
            if url.path == "/":
                with open(os.path.join(os.path.dirname(__file__), "index.html"), "rb") as f:
                    self.reply(200, f.read(), "text/html; charset=utf-8")
            elif url.path == "/health":
                ok = all(time.time() - BEAT.get(n, 0) < 30 for n in ("worker", "timer", "notifier"))
                self.reply(200 if ok else 503, {"ok": ok, "stats": snapshot(c)["stats"]})
            elif url.path == "/stream":
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                while True:
                    self.wfile.write(f"data: {json.dumps(snapshot(c))}\n\n".encode())
                    self.wfile.flush()
                    time.sleep(1)
            elif url.path.startswith("/incidents/"):
                i = url.path.split("/")[-1]
                self.reply(200, {
                  "events": rows(c, "SELECT e.* FROM events e JOIN incident_events x USING(seq) WHERE x.incident=? ORDER BY ts LIMIT 200", i),
                  "notification": rows(c, "SELECT * FROM outbox WHERE incident=?", i)})
            elif url.path == "/decisions":
                q = parse_qs(url.query).get("event_id", [""])[0]
                self.reply(200, rows(c, "SELECT * FROM decisions WHERE ?='' OR event_id=? ORDER BY at DESC LIMIT 100", q, q))
            elif url.path == "/rejected":
                self.reply(200, rows(c, "SELECT * FROM rejected ORDER BY at DESC LIMIT 100"))
            else: self.reply(404, {"error": "not found"})
        except (BrokenPipeError, ConnectionResetError): pass
        finally: c.close()

    def do_POST(self):
        c = connect(self.server.db)
        try:
            size = int(self.headers.get("Content-Length", 0))
            if not 0 < size <= 1_000_000: return self.reply(413, {"error": "bad size"})
            if self.headers.get_content_type() != "application/json":
                return self.reply(415, {"error": "send application/json"})
            raw = self.rfile.read(size)
            device = self.headers.get("X-Device-Id", "")
            if self.path == "/events":
                if not re.fullmatch(r"[\w-]{1,64}", device) or not hmac.compare_digest(
                        self.headers.get("X-Device-Token", "").encode(), token(device).encode()):
                    return self.reply(401, {"error": "bad device credentials"})
            try:
                body = json.loads(raw)
                if self.path == "/events":
                    if not isinstance(body, list) or len(body) > 500: raise ValueError("send a list of up to 500")
                    out = ingest(c, device, body)
                    if out is None: return self.reply(429, {"error": "busy"}, headers=(("Retry-After", "2"),))
                    return self.reply(202, out)
                if self.path == "/rules":
                    return self.reply(201, {"id": add_rule(c, body["name"], body["kind"], body["config"])})
                if self.path.startswith("/incidents/"):
                    ok = act(c, int(self.path.split("/")[-1]), body["action"])
                    return self.reply(200 if ok else 409, {"ok": ok})
                self.reply(404, {"error": "not found"})
            except (ValueError, KeyError, TypeError) as x:
                if self.path == "/events":
                    with tx(c): reject(c, device, str(x), raw.decode(errors="replace"), time.time())
                self.reply(400, {"error": str(x)})
        finally: c.close()

    def log_message(self, fmt, *args):
        log.debug(fmt, *args)

def loop(name, path, step, pause):
    c = connect(path)
    while True:
        try:
            busy = step(c)
            BEAT[name] = time.time()
        except Exception:
            log.exception("%s loop error", name)
            busy = False
        if not busy: time.sleep(pause)

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    path = os.getenv("DB", "fleet.db")
    c = connect(path)
    if not c.execute("SELECT 1 FROM rules").fetchone():
        add_rule(c, "High temperature", "threshold", {"field": "temperature", "gt": 80})
        add_rule(c, "Device silent", "silence", {"seconds": 15})
        add_rule(c, "Fault reported", "event_type", {"type": "fault"})
    for args in (("worker", path, process_one, .2), ("timer", path, check_silence, 2),
                 ("notifier", path, notify_once, 1)):
        threading.Thread(target=loop, args=args, daemon=True).start()
    server = ThreadingHTTPServer((os.getenv("HOST", "127.0.0.1"), int(os.getenv("PORT", "8000"))), Handler)
    server.db = path
    log.info("listening on http://%s:%s", *server.server_address)
    server.serve_forever()
