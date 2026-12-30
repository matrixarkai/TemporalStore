# SPDX-License-Identifier: Apache-2.0
"""Control-plane metadata in SQLite: definitions, tenants, API keys, logs and audit.

Service state is not kept here. It lives in the TemporalStore engine; this database
only remembers which keys exist so the explorer can ask the engine for them.
"""
import hashlib
import json
import secrets
import sqlite3
import threading
import time

from .definition import NAME, Invalid, validate
from .links import check, has_cycle
from .review import BREAKING, REFUSED, compare

LOG_LIMIT = 10_000
RANKING_RECEIPT_SECONDS = 86_400

SCHEMA = """
CREATE TABLE IF NOT EXISTS services(
  name TEXT, version INTEGER, definition TEXT NOT NULL, created_at REAL NOT NULL,
  PRIMARY KEY(name, version));
CREATE TABLE IF NOT EXISTS active(name TEXT PRIMARY KEY, version INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS tenants(id TEXT PRIMARY KEY, rps INTEGER NOT NULL, created_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS api_keys(
  id INTEGER PRIMARY KEY AUTOINCREMENT, tenant TEXT NOT NULL, hash TEXT NOT NULL UNIQUE,
  prefix TEXT NOT NULL, created_at REAL NOT NULL, revoked_at REAL);
CREATE TABLE IF NOT EXISTS requests(
  id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL NOT NULL, service TEXT NOT NULL,
  version INTEGER NOT NULL, tenant TEXT NOT NULL, route TEXT NOT NULL, key TEXT,
  request_id TEXT, status INTEGER NOT NULL, duplicate INTEGER NOT NULL, latency_us INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS state_keys(
  service TEXT, tenant TEXT, key TEXT, updated_at REAL NOT NULL,
  PRIMARY KEY(service, tenant, key));
CREATE TABLE IF NOT EXISTS audit(id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL NOT NULL, action TEXT NOT NULL, detail TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS state_keys_tenant ON state_keys(tenant);
CREATE TABLE IF NOT EXISTS links(
  id INTEGER PRIMARY KEY AUTOINCREMENT, source TEXT NOT NULL, event TEXT NOT NULL,
  target TEXT NOT NULL, route TEXT NOT NULL, mapping TEXT NOT NULL, created_at REAL NOT NULL,
  UNIQUE(source, event, target, route));
CREATE TABLE IF NOT EXISTS pending(
  service TEXT, tenant TEXT, key TEXT, gen INTEGER NOT NULL, PRIMARY KEY(service, tenant, key));
CREATE TABLE IF NOT EXISTS management_tokens(
  id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, role TEXT NOT NULL, hash TEXT NOT NULL UNIQUE,
  created_at REAL NOT NULL, expires_at REAL, revoked_at REAL);
CREATE TABLE IF NOT EXISTS cursors(
  link_id INTEGER, tenant TEXT, key TEXT, seq INTEGER NOT NULL, PRIMARY KEY(link_id, tenant, key));
CREATE INDEX IF NOT EXISTS cursors_record ON cursors(tenant, key);
CREATE TABLE IF NOT EXISTS ranking_receipts(
  service TEXT, tenant TEXT, key TEXT, request_id TEXT, fingerprint TEXT NOT NULL, reply TEXT NOT NULL,
  at REAL NOT NULL, PRIMARY KEY(service, tenant, key, request_id));
CREATE INDEX IF NOT EXISTS ranking_receipts_at ON ranking_receipts(at);
CREATE TABLE IF NOT EXISTS deliveries(
  id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL NOT NULL, link_id INTEGER NOT NULL,
  tenant TEXT NOT NULL, key TEXT NOT NULL, status INTEGER NOT NULL);
"""

# Columns added after the first schema; older databases get them on open.
ADDED = {
    "tenants": {"status": "TEXT NOT NULL DEFAULT 'active'", "max_keys": "INTEGER NOT NULL DEFAULT 10000"},
    "api_keys": {"scopes": "TEXT", "expires_at": "REAL"},
    "pending": {"next_at": "REAL NOT NULL DEFAULT 0", "delay": "REAL NOT NULL DEFAULT 0",
                "blocked_since": "REAL NOT NULL DEFAULT 0"},
    "requests": {"trace_id": "TEXT", "link_id": "INTEGER"},
}


def _hash(token):
    return hashlib.sha256(token.encode()).hexdigest()


class Metadata:
    def __init__(self, path):
        self._lock = threading.RLock()
        self.actor = threading.local()  # who is making the current change, for the audit log
        self._db = sqlite3.connect(str(path), check_same_thread=False, isolation_level=None)
        self._db.row_factory = sqlite3.Row
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=NORMAL")
        self._db.executescript(SCHEMA)
        for table, columns in ADDED.items():
            present = {row["name"] for row in self._db.execute(f"PRAGMA table_info({table})")}
            for name, kind in columns.items():
                if name not in present:
                    self._db.execute(f"ALTER TABLE {table} ADD COLUMN {name} {kind}")
        # After the columns exist, on new and older databases alike.
        self._db.execute("CREATE INDEX IF NOT EXISTS requests_trace ON requests(trace_id)")

    def close(self):
        with self._lock:
            self._db.close()

    def _all(self, sql, args=()):
        with self._lock:
            return [dict(row) for row in self._db.execute(sql, args).fetchall()]

    def _run(self, sql, args=()):
        with self._lock:
            return self._db.execute(sql, args)

    def audit(self, action, **detail):
        if getattr(self.actor, "name", None):
            detail["actor"] = self.actor.name
        self._run("INSERT INTO audit(ts, action, detail) VALUES(?,?,?)",
                  (time.time(), action, json.dumps(detail, sort_keys=True)))

    def audit_log(self, limit=100):
        return self._all("SELECT ts, action, detail FROM audit ORDER BY id DESC LIMIT ?", (limit,))

    # Services

    def deploy(self, definition, allow_breaking=False, expected_version=None):
        """Store a new version and make it active. Identical definitions are not re-versioned.

        `expected_version` is the active version a plan was made against (0 for none).
        """
        clean = validate(definition)
        name = clean["name"]
        with self._lock:
            current = self.service(name)
            if expected_version is not None and (current["version"] if current else 0) != expected_version:
                raise Invalid("the service changed since this plan was made; plan again")
            if current and current["definition"] == clean:
                return current["version"]
            result = self.review(clean)
            blocking = [c["text"] for c in result["changes"]
                        if c["level"] == REFUSED or (c["level"] == BREAKING and not allow_breaking)]
            if blocking:
                hint = "deploy it under a new name" if result["verdict"] == REFUSED else "allow breaking changes to deploy"
                raise Invalid(f"{'; '.join(blocking)}. {hint}")
            row = self._db.execute("SELECT MAX(version) AS v FROM services WHERE name=?", (name,)).fetchone()
            version = (row["v"] or 0) + 1
            self._run("INSERT INTO services VALUES(?,?,?,?)", (name, version, json.dumps(clean), time.time()))
            self._run("INSERT OR REPLACE INTO active VALUES(?,?)", (name, version))
            self.audit("deploy", service=name, version=version)
        return version

    def review(self, clean):
        """Compare a normalized definition with the active one, including the links it would break."""
        name = clean["name"]
        current = self.service(name)
        result = compare(current["definition"] if current else None, clean)
        definitions = {s["name"]: s["definition"] for s in self.services()}
        definitions[name] = clean
        for link in self.links():
            if name in (link["source"], link["target"]):
                problem = check(link, definitions)
                if problem:
                    result["changes"].append(
                        {"level": BREAKING, "text": f"link {link['source']} to {link['target']} breaks: {problem}"})
                    if result["verdict"] != REFUSED:
                        result["verdict"] = BREAKING
        return result

    # Links between services

    def links(self, source=None):
        rows = self._all("SELECT * FROM links WHERE ? IS NULL OR source=? ORDER BY id", (source, source))
        for row in rows:
            row["mapping"] = json.loads(row["mapping"])
        return rows

    def connect(self, source, event, target, route, mapping=None):
        with self._lock:
            definitions = {s["name"]: s["definition"] for s in self.services()}
            if not all(isinstance(v, str) for v in (source, event, target, route)):
                raise Invalid("source, event, target and route must be text")
            if mapping is None:
                found = next((r for r in definitions.get(target, {}).get("routes", []) if r["path"] == route), None)
                mapping = {found["key"]: "$key"} if found else {}
            link = dict(source=source, event=event, target=target, route=route, mapping=mapping)
            problem = check(link, definitions)
            if problem:
                raise Invalid(problem)
            existing = self.links()
            if any(all(old[k] == link[k] for k in ("source", "event", "target", "route")) for old in existing):
                raise Invalid("these blocks are already connected this way")
            if has_cycle(existing + [link]):
                raise Invalid("this link would let events travel in a circle")
            cursor = self._run(
                "INSERT INTO links(source, event, target, route, mapping, created_at) VALUES(?,?,?,?,?,?)",
                (source, event, target, route, json.dumps(mapping), time.time()))
            self.audit("link.create", link_id=cursor.lastrowid, source=source, event=event, target=target)
        return cursor.lastrowid

    def disconnect(self, link_id):
        with self._lock:
            if self._run("DELETE FROM links WHERE id=?", (link_id,)).rowcount != 1:
                raise Invalid("no such link")
            self._run("DELETE FROM cursors WHERE link_id=?", (link_id,))
            self.audit("link.delete", link_id=link_id)

    def mark_pending(self, service, tenant, key):
        """Note that a record may hold events, if anything listens to this service."""
        with self._lock:
            if not self._all("SELECT 1 FROM links WHERE source=? LIMIT 1", (service,)):
                return False
            self._run("INSERT INTO pending(service, tenant, key, gen) VALUES(?,?,?,1) ON CONFLICT(service, tenant, key) "
                      "DO UPDATE SET gen=gen+1, next_at=0, delay=0", (service, tenant, key))
        return True

    def pending(self, limit=500):
        """Marks that are due, taking tenants in turn and leaving suspended ones alone."""
        return self._all(
            "SELECT service, tenant, key, gen, delay FROM ("
            "  SELECT p.*, ROW_NUMBER() OVER (PARTITION BY p.tenant ORDER BY p.next_at) AS turn FROM pending p"
            "  WHERE p.next_at <= ? AND NOT EXISTS"
            "    (SELECT 1 FROM tenants t WHERE t.id=p.tenant AND t.status!='active')"
            ") ORDER BY turn, next_at LIMIT ?", (time.time(), limit))

    def defer(self, mark):
        """Back off a blocked record: 1 s, doubling to 60 s. A new write makes it due again."""
        now = time.time()
        self._run("UPDATE pending SET delay=MIN(MAX(delay*2, 1), 60), next_at=? + MIN(MAX(delay*2, 1), 60), "
                  "blocked_since=CASE WHEN blocked_since=0 THEN ? ELSE blocked_since END "
                  "WHERE service=? AND tenant=? AND key=? AND gen=?",
                  (now, now, mark["service"], mark["tenant"], mark["key"], mark["gen"]))

    def unblocked(self, mark):
        self._run("UPDATE pending SET blocked_since=0 WHERE service=? AND tenant=? AND key=? AND blocked_since>0",
                  (mark["service"], mark["tenant"], mark["key"]))

    def cursors(self, tenant, key):
        rows = self._all("SELECT link_id, seq FROM cursors WHERE tenant=? AND key=?", (tenant, key))
        return {row["link_id"]: row["seq"] for row in rows}

    def set_cursor(self, link_id, tenant, key, seq):
        self._run("INSERT OR REPLACE INTO cursors VALUES(?,?,?,?)", (link_id, tenant, key, seq))

    # Ranking replay. The engine only remembers the last 16 appends of an entity.

    def ranking_receipt(self, service, tenant, key, request_id):
        rows = self._all("SELECT fingerprint, reply FROM ranking_receipts "
                         "WHERE service=? AND tenant=? AND key=? AND request_id=? AND at > ?",
                         (service, tenant, key, request_id, time.time() - RANKING_RECEIPT_SECONDS))
        return (rows[0]["fingerprint"], json.loads(rows[0]["reply"])) if rows else None

    def keep_ranking_receipt(self, service, tenant, key, request_id, fingerprint, reply):
        with self._lock:
            now = time.time()
            cursor = self._run("INSERT OR REPLACE INTO ranking_receipts VALUES(?,?,?,?,?,?,?)",
                               (service, tenant, key, request_id, fingerprint, json.dumps(reply), now))
            if cursor.lastrowid % 500 == 0:
                self._run("DELETE FROM ranking_receipts WHERE at <= ?", (now - RANKING_RECEIPT_SECONDS,))

    def clear_pending(self, mark):
        """Remove a mark only if nothing was written to the record since it was read."""
        self._run("DELETE FROM pending WHERE service=? AND tenant=? AND key=? AND gen=?",
                  (mark["service"], mark["tenant"], mark["key"], mark["gen"]))

    def delivered(self, link_id, tenant, key, status):
        with self._lock:
            cursor = self._run("INSERT INTO deliveries(ts, link_id, tenant, key, status) VALUES(?,?,?,?,?)",
                               (time.time(), link_id, tenant, key, status))
            if cursor.lastrowid % 500 == 0:
                self._run("DELETE FROM deliveries WHERE id <= ?", (cursor.lastrowid - LOG_LIMIT,))

    def deliveries(self, limit=100):
        return self._all("SELECT ts, link_id, tenant, key, status FROM deliveries ORDER BY id DESC LIMIT ?", (limit,))

    def rollback(self, name, version, allow_breaking=False):
        with self._lock:
            found = self._all("SELECT definition FROM services WHERE name=? AND version=?", (name, version))
            if not found:
                raise Invalid("no such version")
            broken = [c["text"] for c in self.review(json.loads(found[0]["definition"]))["changes"]
                      if c["text"].startswith("link ")]
            if broken and not allow_breaking:
                raise Invalid(f"{'; '.join(broken)}. allow breaking changes to activate it")
            self._run("INSERT OR REPLACE INTO active VALUES(?,?)", (name, version))
            self.audit("activate", service=name, version=version)

    def service(self, name):
        rows = self._all(
            "SELECT s.version, s.definition FROM active a JOIN services s "
            "ON s.name=a.name AND s.version=a.version WHERE a.name=?", (name,))
        if not rows:
            return None
        return {"version": rows[0]["version"], "definition": json.loads(rows[0]["definition"])}

    def services(self):
        return [dict(self.service(row["name"]), name=row["name"])
                for row in self._all("SELECT name FROM active ORDER BY name")]

    def versions(self, name):
        rows = self._all("SELECT version, definition, created_at FROM services WHERE name=? ORDER BY version DESC",
                         (name,))
        for row in rows:
            row["definition"] = json.loads(row["definition"])
        return rows

    # Tenants and keys

    def put_tenant(self, tenant, rps=None, max_keys=None, status=None):
        """Create or update a tenant. A setting left as None keeps its current value."""
        if not isinstance(tenant, str) or not NAME.fullmatch(tenant):
            raise Invalid("tenant ID must be lowercase letters, digits and hyphens")
        with self._lock:
            old = self._all("SELECT rps, max_keys, status FROM tenants WHERE id=?", (tenant,))
            old = old[0] if old else {"rps": 50, "max_keys": 10_000, "status": "active"}
            rps = old["rps"] if rps is None else rps
            max_keys = old["max_keys"] if max_keys is None else max_keys
            status = old["status"] if status is None else status
            if type(rps) is not int or not 1 <= rps <= 100_000:
                raise Invalid("requests per second must be from 1 to 100000")
            if type(max_keys) is not int or not 1 <= max_keys <= 1_000_000:
                raise Invalid("the key quota must be from 1 to 1000000")
            if status not in ("active", "suspended"):
                raise Invalid("status must be active or suspended")
            self._run("INSERT INTO tenants(id, rps, created_at, status, max_keys) VALUES(?,?,?,?,?) "
                      "ON CONFLICT(id) DO UPDATE SET rps=excluded.rps, status=excluded.status, "
                      "max_keys=excluded.max_keys", (tenant, rps, time.time(), status, max_keys))
            self.audit("tenant.put", tenant=tenant, rps=rps, max_keys=max_keys, status=status)

    def tenants(self):
        return self._all("SELECT id, rps, max_keys, status FROM tenants ORDER BY id")


    def usage(self, tenant=None):
        """Per tenant: stored keys against the quota, and counts over the retained request log."""
        rows = self._all(
            "SELECT t.id AS tenant, t.status, t.rps, t.max_keys, "
            "(SELECT COUNT(*) FROM state_keys s WHERE s.tenant=t.id) AS keys, "
            "COUNT(r.id) AS requests, COALESCE(SUM(r.status>=400),0) AS rejected "
            "FROM tenants t LEFT JOIN requests r ON r.tenant=t.id "
            "WHERE ? IS NULL OR t.id=? GROUP BY t.id ORDER BY t.id", (tenant, tenant))
        return rows

    def create_key(self, tenant, services=None, ttl_seconds=None):
        """Return the secret once. Only its hash is stored.

        `services` limits the key to those services; `ttl_seconds` makes it expire.
        """
        if services is not None and not (isinstance(services, list) and 1 <= len(services) <= 32
                                         and all(isinstance(s, str) and NAME.fullmatch(s) for s in services)):
            raise Invalid("services must list 1 to 32 service names")
        if ttl_seconds is not None and (type(ttl_seconds) is not int or not 1 <= ttl_seconds <= 31_536_000):
            raise Invalid("ttl_seconds must be from 1 to 31536000")
        with self._lock:
            if not isinstance(tenant, str) or not self._all("SELECT 1 FROM tenants WHERE id=?", (tenant,)):
                raise Invalid("unknown tenant")
            secret = "tsk_" + secrets.token_urlsafe(32)
            now = time.time()
            cursor = self._run(
                "INSERT INTO api_keys(tenant, hash, prefix, created_at, scopes, expires_at) VALUES(?,?,?,?,?,?)",
                (tenant, _hash(secret), secret[:8], now, None if services is None else json.dumps(services),
                 None if ttl_seconds is None else now + ttl_seconds))
            self.audit("key.create", tenant=tenant, key_id=cursor.lastrowid, services=services,
                       ttl_seconds=ttl_seconds)
        return {"id": cursor.lastrowid, "tenant": tenant, "secret": secret}

    def revoke_key(self, key_id):
        if type(key_id) is not int:
            raise Invalid("no such active key")
        with self._lock:
            cursor = self._run("UPDATE api_keys SET revoked_at=? WHERE id=? AND revoked_at IS NULL",
                               (time.time(), key_id))
            if cursor.rowcount != 1:
                raise Invalid("no such active key")
            self.audit("key.revoke", key_id=key_id)

    def keys(self):
        rows = self._all("SELECT id, tenant, prefix, created_at, revoked_at, scopes, expires_at "
                         "FROM api_keys ORDER BY id DESC")
        for row in rows:
            row["scopes"] = row["scopes"] and json.loads(row["scopes"])
        return rows

    def authenticate(self, secret):
        rows = self._all(
            "SELECT t.id, t.rps, k.scopes FROM api_keys k JOIN tenants t ON t.id=k.tenant "
            "WHERE k.hash=? AND k.revoked_at IS NULL AND t.status='active' "
            "AND (k.expires_at IS NULL OR k.expires_at > ?)", (_hash(secret), time.time()))
        if not rows:
            return None
        return dict(rows[0], scopes=rows[0]["scopes"] and json.loads(rows[0]["scopes"]))

    # Management tokens

    def create_management_token(self, name, role, ttl_seconds=None):
        """Return the secret once. Only its hash is stored."""
        if not isinstance(name, str) or not NAME.fullmatch(name):
            raise Invalid("token name must be lowercase letters, digits and hyphens")
        if role not in ("viewer", "operator"):
            raise Invalid("role must be viewer or operator")
        if ttl_seconds is not None and (type(ttl_seconds) is not int or not 1 <= ttl_seconds <= 31_536_000):
            raise Invalid("ttl_seconds must be from 1 to 31536000")
        secret = "tsm_" + secrets.token_urlsafe(32)
        now = time.time()
        with self._lock:
            cursor = self._run(
                "INSERT INTO management_tokens(name, role, hash, created_at, expires_at) VALUES(?,?,?,?,?)",
                (name, role, _hash(secret), now, None if ttl_seconds is None else now + ttl_seconds))
            self.audit("token.create", token_id=cursor.lastrowid, name=name, role=role)
        return {"id": cursor.lastrowid, "name": name, "role": role, "secret": secret}

    def management_token(self, secret):
        rows = self._all("SELECT name, role FROM management_tokens WHERE hash=? AND revoked_at IS NULL "
                         "AND (expires_at IS NULL OR expires_at > ?)", (_hash(secret), time.time()))
        return rows[0] if rows else None

    def management_tokens(self):
        return self._all("SELECT id, name, role, created_at, expires_at, revoked_at "
                         "FROM management_tokens ORDER BY id DESC")

    def revoke_management_token(self, token_id):
        with self._lock:
            if self._run("UPDATE management_tokens SET revoked_at=? WHERE id=? AND revoked_at IS NULL",
                         (time.time(), token_id)).rowcount != 1:
                raise Invalid("no such active token")
            self.audit("token.revoke", token_id=token_id)

    # Observability

    def remember_key(self, service, tenant, key):
        """Record that a key exists. Returns "new" or "known", or None when the quota is full."""
        with self._lock:
            known = self._all("SELECT 1 FROM state_keys WHERE service=? AND tenant=? AND key=?",
                              (service, tenant, key))
            if not known and self._all(
                    "SELECT 1 FROM tenants WHERE id=? AND max_keys <= "
                    "(SELECT COUNT(*) FROM state_keys WHERE tenant=?)", (tenant, tenant)):
                return None
            self._run("INSERT INTO state_keys VALUES(?,?,?,?) "
                      "ON CONFLICT(service, tenant, key) DO UPDATE SET updated_at=excluded.updated_at",
                      (service, tenant, key, time.time()))
        return "known" if known else "new"

    def forget_key(self, service, tenant, key):
        self._run("DELETE FROM state_keys WHERE service=? AND tenant=? AND key=?", (service, tenant, key))

    def state_keys(self, service, tenant=None, limit=100):
        sql = "SELECT tenant, key, updated_at FROM state_keys WHERE service=?"
        args = [service]
        if tenant:
            sql += " AND tenant=?"
            args.append(tenant)
        return self._all(sql + " ORDER BY updated_at DESC LIMIT ?", (*args, limit))

    def log(self, **row):
        columns = ("ts", "service", "version", "tenant", "route", "key", "request_id",
                   "status", "duplicate", "latency_us", "trace_id", "link_id")
        with self._lock:
            cursor = self._run(
                f"INSERT INTO requests({','.join(columns)}) VALUES({','.join('?' * len(columns))})",
                tuple(row[c] for c in columns))
            if cursor.lastrowid % 500 == 0:
                self._run("DELETE FROM requests WHERE id <= ?", (cursor.lastrowid - LOG_LIMIT,))

    def logs(self, service=None, tenant=None, limit=100):
        where, args = [], []
        for column, value in (("service", service), ("tenant", tenant)):
            if value:
                where.append(f"{column}=?")
                args.append(value)
        sql = "SELECT * FROM requests" + (" WHERE " + " AND ".join(where) if where else "")
        return self._all(sql + " ORDER BY id DESC LIMIT ?", (*args, limit))

    def backlog(self):
        row = self._all("SELECT COUNT(*) AS pending, COALESCE(SUM(blocked_since>0),0) AS blocked, "
                        "MIN(NULLIF(blocked_since,0)) AS oldest FROM pending p "
                        "WHERE NOT EXISTS (SELECT 1 FROM tenants t WHERE t.id=p.tenant AND t.status!='active')")[0]
        oldest = row.pop("oldest")
        row["oldest_blocked_seconds"] = round(time.time() - oldest, 1) if oldest else 0
        return row

    def link_health(self):
        """Per link, over the retained delivery history. 429 and 503 are attempts that will be retried."""
        return self._all(
            "SELECT l.id, l.source, l.event, l.target, l.route, "
            "COALESCE(SUM(d.status=200),0) AS delivered, "
            "COALESCE(SUM(d.status IN (429,503)),0) AS blocked_attempts, "
            "COALESCE(SUM(d.status!=200 AND d.status NOT IN (429,503)),0) AS rejected, "
            "(SELECT status FROM deliveries WHERE link_id=l.id ORDER BY id DESC LIMIT 1) AS last_status "
            "FROM links l LEFT JOIN deliveries d ON d.link_id=l.id GROUP BY l.id ORDER BY l.id")

    def series(self, service=None, minutes=30):
        """Requests, refusals and p99 per minute, oldest first, from the retained request log."""
        now = int(time.time() // 60)
        first = now - minutes + 1
        rows = self._all("SELECT ts, status, latency_us FROM requests WHERE ts >= ? AND (? IS NULL OR service=?)",
                         (first * 60, service, service))
        buckets = [{"minute": m * 60, "ok": 0, "failed": 0, "latencies": []} for m in range(first, now + 1)]
        for row in rows:
            index = int(row["ts"] // 60) - first
            if 0 <= index < len(buckets):
                buckets[index]["ok" if row["status"] < 400 else "failed"] += 1
                buckets[index]["latencies"].append(row["latency_us"])
        for bucket in buckets:
            latencies = sorted(bucket.pop("latencies"))
            bucket["p99_ms"] = (round(latencies[min(len(latencies) - 1, int(0.99 * len(latencies)))] / 1000, 2)
                                if latencies else None)
        return buckets

    def failures(self, since_seconds=1800):
        return self._all(
            "SELECT service, route, status, COUNT(*) AS count, MAX(trace_id) AS trace_id FROM requests "
            "WHERE status>=400 AND ts>=? GROUP BY service, route, status ORDER BY count DESC LIMIT 10",
            (time.time() - since_seconds,))

    def trace(self, trace_id):
        return self._all("SELECT ts, service, version, tenant, route, key, request_id, status, duplicate, "
                         "latency_us, link_id FROM requests WHERE trace_id=? ORDER BY id LIMIT 200", (trace_id,))

    def stats(self, service):
        row = self._all(
            "SELECT COUNT(*) AS requests, COALESCE(SUM(duplicate),0) AS replays, "
            "COALESCE(SUM(status>=400),0) AS rejected, COALESCE(SUM(status=429),0) AS limited "
            "FROM requests WHERE service=?", (service,))[0]
        latencies = [r["latency_us"] for r in self._all(
            "SELECT latency_us FROM requests WHERE service=? ORDER BY id DESC LIMIT 1000", (service,))]
        latencies.sort()
        for name, q in (("p50_ms", 0.50), ("p99_ms", 0.99)):
            row[name] = round(latencies[min(len(latencies) - 1, int(q * len(latencies)))] / 1000, 2) if latencies else None
        row["keys"] = self._all("SELECT COUNT(*) AS n FROM state_keys WHERE service=?", (service,))[0]["n"]
        return row
