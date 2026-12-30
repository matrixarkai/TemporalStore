// SPDX-License-Identifier: Apache-2.0
//! Control-plane metadata in SQLite: definitions, tenants, keys, links, logs and audit.
//!
//! Service state is not kept here. It lives in the TemporalStore engine; this database
//! only remembers which keys exist so the explorer can ask the engine for them.
use crate::definition::{is_name, validate};
use crate::review::{check_link, compare, has_cycle, Definitions, BREAKING, REFUSED};
use crate::util::{now, random_hex, sha256_hex, Fail};
use rusqlite::types::{ToSql, ValueRef};
use rusqlite::{params_from_iter, Connection};
use serde_json::{json, Map, Value};
use std::cell::RefCell;
use std::path::Path;
use std::sync::{Mutex, MutexGuard};

mod deployment;

const LOG_LIMIT: i64 = 10_000;
const RANKING_RECEIPT_SECONDS: f64 = 86_400.0;
const SCHEMA: &str = include_str!("schema.sql");

/// Columns added after the first schema; older databases get them on open.
const ADDED: [(&str, &str, &str); 14] = [
    ("infrastructure", "count", "INTEGER NOT NULL DEFAULT 1"),
    ("infrastructure", "settings", "TEXT"),
    ("infrastructure", "hosts", "TEXT"),
    ("tenants", "status", "TEXT NOT NULL DEFAULT 'active'"),
    ("tenants", "max_keys", "INTEGER NOT NULL DEFAULT 10000"),
    ("api_keys", "scopes", "TEXT"),
    ("api_keys", "expires_at", "REAL"),
    ("pending", "next_at", "REAL NOT NULL DEFAULT 0"),
    ("pending", "delay", "REAL NOT NULL DEFAULT 0"),
    ("pending", "blocked_since", "REAL NOT NULL DEFAULT 0"),
    ("requests", "trace_id", "TEXT"),
    ("requests", "link_id", "INTEGER"),
    ("management_tokens", "expires_at", "REAL"),
    ("management_tokens", "revoked_at", "REAL"),
];

thread_local! {
    /// Who is making the current change, for the audit log.
    static ACTOR: RefCell<Option<String>> = const { RefCell::new(None) };
}

/// Name the caller for the changes made inside `work`.
pub fn acting_as<T>(name: &str, work: impl FnOnce() -> T) -> T {
    ACTOR.with(|a| *a.borrow_mut() = Some(name.to_string()));
    let result = work();
    ACTOR.with(|a| *a.borrow_mut() = None);
    result
}

type Row = Map<String, Value>;

fn rows(db: &Connection, sql: &str, args: &[&dyn ToSql]) -> Result<Vec<Row>, Fail> {
    let mut statement = db.prepare_cached(sql)?;
    let names: Vec<String> = statement.column_names().iter().map(|n| n.to_string()).collect();
    let mut found = statement.query(params_from_iter(args.iter()))?;
    let mut result = Vec::new();
    while let Some(row) = found.next()? {
        let mut map = Map::new();
        for (index, name) in names.iter().enumerate() {
            let value = match row.get_ref(index)? {
                ValueRef::Null => Value::Null,
                ValueRef::Integer(n) => json!(n),
                ValueRef::Real(n) => json!(n),
                ValueRef::Text(t) => json!(String::from_utf8_lossy(t)),
                ValueRef::Blob(_) => Value::Null,
            };
            map.insert(name.clone(), value);
        }
        result.push(map);
    }
    Ok(result)
}

fn run(db: &Connection, sql: &str, args: &[&dyn ToSql]) -> Result<usize, Fail> {
    Ok(db.prepare_cached(sql)?.execute(params_from_iter(args.iter()))?)
}

fn values(list: Vec<Row>) -> Vec<Value> {
    list.into_iter().map(Value::Object).collect()
}

/// Replace a column holding JSON text with the JSON itself.
fn parse(mut row: Row, column: &str) -> Row {
    let parsed = row.get(column).and_then(Value::as_str).and_then(|t| serde_json::from_str(t).ok());
    row.insert(column.into(), parsed.unwrap_or(Value::Null));
    row
}

fn audit(db: &Connection, action: &str, mut detail: Value) -> Result<(), Fail> {
    if let Some(actor) = ACTOR.with(|a| a.borrow().clone()) {
        detail["actor"] = json!(actor);
    }
    // The same spacing as the earlier Python server, so existing audit readers still match.
    let text = detail.to_string().replace("\":", "\": ").replace(",\"", ", \"");
    run(db, "INSERT INTO audit(ts, action, detail) VALUES(?,?,?)", &[&now(), &action, &text])?;
    Ok(())
}

fn service(db: &Connection, name: &str) -> Result<Option<Value>, Fail> {
    let found = rows(db, "SELECT s.version, s.definition FROM active a JOIN services s \
                          ON s.name=a.name AND s.version=a.version WHERE a.name=?", &[&name])?;
    Ok(found.into_iter().next().map(|row| {
        let mut row = parse(row, "definition");
        row.insert("name".into(), json!(name));
        Value::Object(row)
    }))
}

fn services(db: &Connection) -> Result<Vec<Value>, Fail> {
    let mut result = Vec::new();
    for row in rows(db, "SELECT name FROM active ORDER BY name", &[])? {
        if let Some(found) = service(db, row["name"].as_str().unwrap_or_default())? {
            result.push(found);
        }
    }
    Ok(result)
}

fn definitions(db: &Connection) -> Result<Definitions, Fail> {
    Ok(services(db)?
        .into_iter()
        .map(|s| (s["name"].as_str().unwrap_or_default().to_string(), s["definition"].clone()))
        .collect())
}

fn links(db: &Connection, source: Option<&str>) -> Result<Vec<Value>, Fail> {
    let found = rows(db, "SELECT * FROM links WHERE ?1 IS NULL OR source=?1 ORDER BY id", &[&source])?;
    Ok(found.into_iter().map(|row| Value::Object(parse(row, "mapping"))).collect())
}

/// Compare with the active definition, including the links the change would break.
fn review(db: &Connection, clean: &Value) -> Result<Value, Fail> {
    let name = clean["name"].as_str().unwrap_or_default();
    let current = service(db, name)?;
    let mut result = compare(current.as_ref().map(|c| &c["definition"]), clean);
    let mut all = definitions(db)?;
    all.insert(name.to_string(), clean.clone());
    for link in links(db, None)? {
        if link["source"] == name || link["target"] == name {
            if let Some(problem) = check_link(&link, &all) {
                let text = format!("link {} to {} breaks: {problem}", link["source"].as_str().unwrap_or_default(),
                                   link["target"].as_str().unwrap_or_default());
                if let Some(changes) = result["changes"].as_array_mut() {
                    changes.push(json!({"level": BREAKING, "text": text}));
                }
                if result["verdict"] != REFUSED {
                    result["verdict"] = json!(BREAKING);
                }
            }
        }
    }
    Ok(result)
}

fn change_texts(result: &Value, wanted: impl Fn(&Value) -> bool) -> Vec<String> {
    let changes = result["changes"].as_array().into_iter().flatten();
    changes.filter(|c| wanted(c)).map(|c| c["text"].as_str().unwrap_or_default().to_string()).collect()
}

fn lifetime(value: Option<&Value>) -> Result<Option<f64>, Fail> {
    match value.filter(|v| !v.is_null()) {
        None => Ok(None),
        Some(v) => v.as_i64().filter(|n| (1..=31_536_000).contains(n)).map(|n| Some(n as f64))
            .ok_or_else(|| Fail::invalid("ttl_seconds must be from 1 to 31536000")),
    }
}

/// A secret shown once. Only its hash is stored.
fn new_secret(prefix: &str) -> String {
    format!("{prefix}{}", random_hex(24))
}

/// A record that may hold undelivered events.
pub struct Mark {
    pub service: String,
    pub tenant: String,
    pub key: String,
    pub gen: i64,
    pub delay: f64,
}

pub struct Identity {
    pub tenant: String,
    pub rps: f64,
    pub scopes: Option<Vec<String>>,
}

pub struct LogRow<'a> {
    pub service: &'a str,
    pub version: i64,
    pub tenant: &'a str,
    pub route: &'a str,
    pub key: Option<&'a str>,
    pub request_id: Option<&'a str>,
    pub status: u16,
    pub duplicate: bool,
    pub latency_us: i64,
    pub trace_id: &'a str,
    pub link_id: Option<i64>,
}

pub struct Store {
    db: Mutex<Connection>,
}

impl Store {
    pub fn open(path: &Path) -> Result<Self, Fail> {
        let db = Connection::open(path)?;
        db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;")?;
        db.execute_batch(SCHEMA)?;
        for (table, column, kind) in ADDED {
            let present = rows(&db, &format!("PRAGMA table_info({table})"), &[])?;
            if !present.iter().any(|row| row["name"] == column) {
                db.execute_batch(&format!("ALTER TABLE {table} ADD COLUMN {column} {kind}"))?;
            }
        }
        db.execute_batch("CREATE INDEX IF NOT EXISTS requests_trace ON requests(trace_id)")?;
        Ok(Store { db: Mutex::new(db) })
    }

    fn db(&self) -> MutexGuard<'_, Connection> {
        self.db.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn list(&self, sql: &str, args: &[&dyn ToSql]) -> Result<Vec<Value>, Fail> {
        Ok(values(rows(&self.db(), sql, args)?))
    }

    // Services

    pub fn service(&self, name: &str) -> Result<Option<Value>, Fail> {
        service(&self.db(), name)
    }

    pub fn services(&self) -> Result<Vec<Value>, Fail> {
        services(&self.db())
    }

    pub fn review(&self, clean: &Value) -> Result<Value, Fail> {
        review(&self.db(), clean)
    }

    /// Store a new version and make it active. `expected` is the active version a plan
    /// was made against, 0 for none.
    pub fn deploy(&self, definition: &Value, allow_breaking: bool, expected: Option<i64>) -> Result<i64, Fail> {
        let clean = validate(definition)?;
        let name = clean["name"].as_str().unwrap_or_default();
        let db = self.db();
        let current = service(&db, name)?;
        let active = current.as_ref().and_then(|c| c["version"].as_i64()).unwrap_or(0);
        if expected.is_some_and(|e| e != active) {
            return Err(Fail::invalid("the service changed since this plan was made; plan again"));
        }
        if current.as_ref().is_some_and(|c| c["definition"] == clean) {
            return Ok(active);
        }
        let result = review(&db, &clean)?;
        let blocking = change_texts(&result, |c| c["level"] == REFUSED || (c["level"] == BREAKING && !allow_breaking));
        if !blocking.is_empty() {
            let hint = if result["verdict"] == REFUSED {
                "deploy it under a new name"
            } else {
                "allow breaking changes to deploy"
            };
            return Err(Fail::invalid(format!("{}. {hint}", blocking.join("; "))));
        }
        let found = rows(&db, "SELECT MAX(version) AS v FROM services WHERE name=?", &[&name])?;
        let version = found[0]["v"].as_i64().unwrap_or(0) + 1;
        run(&db, "INSERT INTO services VALUES(?,?,?,?)", &[&name, &version, &clean.to_string(), &now()])?;
        run(&db, "INSERT OR REPLACE INTO active VALUES(?,?)", &[&name, &version])?;
        audit(&db, "deploy", json!({"service": name, "version": version}))?;
        Ok(version)
    }

    pub fn rollback(&self, name: &str, version: i64, allow_breaking: bool) -> Result<(), Fail> {
        let db = self.db();
        let found = rows(&db, "SELECT definition FROM services WHERE name=? AND version=?", &[&name, &version])?;
        let Some(row) = found.into_iter().next() else {
            return Err(Fail::invalid("no such version"));
        };
        let result = review(&db, &parse(row, "definition")["definition"])?;
        let broken = change_texts(&result, |c| c["text"].as_str().is_some_and(|t| t.starts_with("link ")));
        if !broken.is_empty() && !allow_breaking {
            return Err(Fail::invalid(format!("{}. allow breaking changes to activate it", broken.join("; "))));
        }
        run(&db, "INSERT OR REPLACE INTO active VALUES(?,?)", &[&name, &version])?;
        audit(&db, "activate", json!({"service": name, "version": version}))
    }

    pub fn versions(&self, name: &str) -> Result<Vec<Value>, Fail> {
        let found = rows(&self.db(), "SELECT version, definition, created_at FROM services WHERE name=? \
                                      ORDER BY version DESC", &[&name])?;
        Ok(found.into_iter().map(|r| Value::Object(parse(r, "definition"))).collect())
    }

    // Links and delivery

    pub fn links(&self, source: Option<&str>) -> Result<Vec<Value>, Fail> {
        links(&self.db(), source)
    }

    pub fn connect(&self, source: &Value, event: &Value, target: &Value, route: &Value, mapping: &Value)
        -> Result<i64, Fail> {
        let (Some(source), Some(event), Some(target), Some(route)) =
            (source.as_str(), event.as_str(), target.as_str(), route.as_str())
        else {
            return Err(Fail::invalid("source, event, target and route must be text"));
        };
        let db = self.db();
        let all = definitions(&db)?;
        let mapping = if mapping.is_null() {
            let routes = all.get(target).and_then(|d| d["routes"].as_array());
            let found = routes.and_then(|r| r.iter().find(|r| r["path"] == route));
            match found.and_then(|r| r["key"].as_str()) {
                Some(key) => json!({ key: "$key" }),
                None => json!({}),
            }
        } else {
            mapping.clone()
        };
        let link = json!({"source": source, "event": event, "target": target, "route": route, "mapping": mapping});
        if let Some(problem) = check_link(&link, &all) {
            return Err(Fail::invalid(problem));
        }
        let mut existing = links(&db, None)?;
        let same = |old: &Value| ["source", "event", "target", "route"].iter().all(|k| old[*k] == link[*k]);
        if existing.iter().any(same) {
            return Err(Fail::invalid("these blocks are already connected this way"));
        }
        existing.push(link.clone());
        if has_cycle(&existing) {
            return Err(Fail::invalid("this link would let events travel in a circle"));
        }
        run(&db, "INSERT INTO links(source, event, target, route, mapping, created_at) VALUES(?,?,?,?,?,?)",
            &[&source, &event, &target, &route, &mapping.to_string(), &now()])?;
        let id = db.last_insert_rowid();
        audit(&db, "link.create", json!({"link_id": id, "source": source, "event": event, "target": target}))?;
        Ok(id)
    }

    pub fn disconnect(&self, id: i64) -> Result<(), Fail> {
        let db = self.db();
        if run(&db, "DELETE FROM links WHERE id=?", &[&id])? != 1 {
            return Err(Fail::invalid("no such link"));
        }
        run(&db, "DELETE FROM cursors WHERE link_id=?", &[&id])?;
        audit(&db, "link.delete", json!({"link_id": id}))
    }

    /// Note that a record may hold events, if anything listens to this service.
    pub fn mark_pending(&self, service: &str, tenant: &str, key: &str) -> Result<bool, Fail> {
        let db = self.db();
        if rows(&db, "SELECT 1 FROM links WHERE source=? LIMIT 1", &[&service])?.is_empty() {
            return Ok(false);
        }
        run(&db, "INSERT INTO pending(service, tenant, key, gen) VALUES(?,?,?,1) ON CONFLICT(service, tenant, key) \
                  DO UPDATE SET gen=gen+1, next_at=0, delay=0", &[&service, &tenant, &key])?;
        Ok(true)
    }

    /// Marks that are due, taking tenants in turn and leaving suspended ones alone.
    pub fn pending(&self) -> Result<Vec<Mark>, Fail> {
        let found = rows(&self.db(), "SELECT service, tenant, key, gen, delay FROM (\
              SELECT p.*, ROW_NUMBER() OVER (PARTITION BY p.tenant ORDER BY p.next_at) AS turn FROM pending p \
              WHERE p.next_at <= ? AND NOT EXISTS \
                (SELECT 1 FROM tenants t WHERE t.id=p.tenant AND t.status!='active')\
            ) ORDER BY turn, next_at LIMIT 500", &[&now()])?;
        let text = |r: &Row, k: &str| r[k].as_str().unwrap_or_default().to_string();
        Ok(found
            .iter()
            .map(|r| Mark {
                service: text(r, "service"),
                tenant: text(r, "tenant"),
                key: text(r, "key"),
                gen: r["gen"].as_i64().unwrap_or(0),
                delay: r["delay"].as_f64().unwrap_or(0.0),
            })
            .collect())
    }

    /// Back off a blocked record: 1 s, doubling to 60 s. A new write makes it due again.
    pub fn defer(&self, mark: &Mark) -> Result<(), Fail> {
        let at = now();
        run(&self.db(), "UPDATE pending SET delay=MIN(MAX(delay*2, 1), 60), next_at=?1 + MIN(MAX(delay*2, 1), 60), \
              blocked_since=CASE WHEN blocked_since=0 THEN ?1 ELSE blocked_since END \
              WHERE service=?2 AND tenant=?3 AND key=?4 AND gen=?5",
            &[&at, &mark.service, &mark.tenant, &mark.key, &mark.gen])?;
        Ok(())
    }

    /// Forget a mark, but only if nothing was written to the record since it was read.
    pub fn clear_pending(&self, mark: &Mark) -> Result<(), Fail> {
        let db = self.db();
        run(&db, "UPDATE pending SET blocked_since=0 WHERE service=? AND tenant=? AND key=? AND blocked_since>0",
            &[&mark.service, &mark.tenant, &mark.key])?;
        run(&db, "DELETE FROM pending WHERE service=? AND tenant=? AND key=? AND gen=?",
            &[&mark.service, &mark.tenant, &mark.key, &mark.gen])?;
        Ok(())
    }

    pub fn cursor(&self, link: i64, tenant: &str, key: &str) -> Result<i64, Fail> {
        let found = rows(&self.db(), "SELECT seq FROM cursors WHERE tenant=? AND key=? AND link_id=?",
                         &[&tenant, &key, &link])?;
        Ok(found.first().and_then(|r| r["seq"].as_i64()).unwrap_or(0))
    }

    pub fn set_cursor(&self, link: i64, tenant: &str, key: &str, seq: i64) -> Result<(), Fail> {
        run(&self.db(), "INSERT OR REPLACE INTO cursors VALUES(?,?,?,?)", &[&link, &tenant, &key, &seq])?;
        Ok(())
    }

    pub fn delivered(&self, link: i64, tenant: &str, key: &str, status: u16) -> Result<(), Fail> {
        let db = self.db();
        run(&db, "INSERT INTO deliveries(ts, link_id, tenant, key, status) VALUES(?,?,?,?,?)",
            &[&now(), &link, &tenant, &key, &status])?;
        let id = db.last_insert_rowid();
        if id % 500 == 0 {
            run(&db, "DELETE FROM deliveries WHERE id <= ?", &[&(id - LOG_LIMIT)])?;
        }
        Ok(())
    }

    pub fn deliveries(&self) -> Result<Vec<Value>, Fail> {
        self.list("SELECT ts, link_id, tenant, key, status FROM deliveries ORDER BY id DESC LIMIT 100", &[])
    }

    // Ranking replay. The engine only remembers the last 16 appends of an entity.

    pub fn ranking_receipt(&self, service: &str, tenant: &str, key: &str, request_id: &str)
        -> Result<Option<(String, Value)>, Fail> {
        let found = rows(&self.db(), "SELECT fingerprint, reply FROM ranking_receipts \
              WHERE service=? AND tenant=? AND key=? AND request_id=? AND at > ?",
            &[&service, &tenant, &key, &request_id, &(now() - RANKING_RECEIPT_SECONDS)])?;
        Ok(found.into_iter().next().map(|row| {
            let row = parse(row, "reply");
            (row["fingerprint"].as_str().unwrap_or_default().to_string(), row["reply"].clone())
        }))
    }

    pub fn keep_ranking_receipt(&self, service: &str, tenant: &str, key: &str, request_id: &str,
                                fingerprint: &str, reply: &Value) -> Result<(), Fail> {
        let db = self.db();
        let at = now();
        run(&db, "INSERT OR REPLACE INTO ranking_receipts VALUES(?,?,?,?,?,?,?)",
            &[&service, &tenant, &key, &request_id, &fingerprint, &reply.to_string(), &at])?;
        if db.last_insert_rowid() % 500 == 0 {
            run(&db, "DELETE FROM ranking_receipts WHERE at <= ?", &[&(at - RANKING_RECEIPT_SECONDS)])?;
        }
        Ok(())
    }

    // Tenants and keys

    /// Create or update a tenant. A setting that is null keeps its current value.
    pub fn put_tenant(&self, tenant: &str, rps: &Value, max_keys: &Value, status: &Value) -> Result<(), Fail> {
        if !is_name(tenant) {
            return Err(Fail::invalid("tenant ID must be lowercase letters, digits and hyphens"));
        }
        let db = self.db();
        let old = rows(&db, "SELECT rps, max_keys, status FROM tenants WHERE id=?", &[&tenant])?;
        let old = old.into_iter().next().map_or(json!({"rps": 50, "max_keys": 10_000, "status": "active"}),
                                                Value::Object);
        let pick = |new: &Value, field: &str| if new.is_null() { old[field].clone() } else { new.clone() };
        let rps = pick(rps, "rps").as_i64().filter(|n| (1..=100_000).contains(n))
            .ok_or_else(|| Fail::invalid("requests per second must be from 1 to 100000"))?;
        let max_keys = pick(max_keys, "max_keys").as_i64().filter(|n| (1..=1_000_000).contains(n))
            .ok_or_else(|| Fail::invalid("the key quota must be from 1 to 1000000"))?;
        let status = pick(status, "status");
        let status = status.as_str().filter(|s| ["active", "suspended"].contains(s))
            .ok_or_else(|| Fail::invalid("status must be active or suspended"))?;
        run(&db, "INSERT INTO tenants(id, rps, created_at, status, max_keys) VALUES(?,?,?,?,?) \
                  ON CONFLICT(id) DO UPDATE SET rps=excluded.rps, status=excluded.status, \
                  max_keys=excluded.max_keys", &[&tenant, &rps, &now(), &status, &max_keys])?;
        audit(&db, "tenant.put", json!({"tenant": tenant, "rps": rps, "max_keys": max_keys, "status": status}))
    }

    pub fn tenants(&self) -> Result<Vec<Value>, Fail> {
        self.list("SELECT id, rps, max_keys, status FROM tenants ORDER BY id", &[])
    }

    /// Per tenant: stored keys against the quota, and counts over the retained request log.
    pub fn usage(&self, tenant: Option<&str>) -> Result<Vec<Value>, Fail> {
        self.list("SELECT t.id AS tenant, t.status, t.rps, t.max_keys, \
              (SELECT COUNT(*) FROM state_keys s WHERE s.tenant=t.id) AS keys, \
              COUNT(r.id) AS requests, COALESCE(SUM(r.status>=400),0) AS rejected \
              FROM tenants t LEFT JOIN requests r ON r.tenant=t.id \
              WHERE ?1 IS NULL OR t.id=?1 GROUP BY t.id ORDER BY t.id", &[&tenant])
    }

    /// `services` limits the key to those services; `ttl_seconds` makes it expire.
    pub fn create_key(&self, tenant: &Value, scopes: &Value, ttl: &Value) -> Result<Value, Fail> {
        let given = scopes;
        let scopes = if scopes.is_null() {
            None
        } else {
            let valid = scopes.as_array().filter(|a| (1..=32).contains(&a.len()))
                .is_some_and(|a| a.iter().all(|s| s.as_str().is_some_and(is_name)));
            if !valid {
                return Err(Fail::invalid("services must list 1 to 32 service names"));
            }
            Some(scopes.to_string())
        };
        let seconds = lifetime(Some(ttl))?;
        let db = self.db();
        let tenant = tenant.as_str().unwrap_or_default();
        if rows(&db, "SELECT 1 FROM tenants WHERE id=?", &[&tenant])?.is_empty() {
            return Err(Fail::invalid("unknown tenant"));
        }
        let secret = new_secret("tsk_");
        let at = now();
        run(&db, "INSERT INTO api_keys(tenant, hash, prefix, created_at, scopes, expires_at) VALUES(?,?,?,?,?,?)",
            &[&tenant, &sha256_hex(&secret), &&secret[..8], &at, &scopes, &seconds.map(|s| at + s)])?;
        let id = db.last_insert_rowid();
        audit(&db, "key.create", json!({"tenant": tenant, "key_id": id,
                                         "services": given, "ttl_seconds": ttl}))?;
        Ok(json!({"id": id, "tenant": tenant, "secret": secret}))
    }

    pub fn revoke_key(&self, id: i64) -> Result<(), Fail> {
        let db = self.db();
        if run(&db, "UPDATE api_keys SET revoked_at=? WHERE id=? AND revoked_at IS NULL", &[&now(), &id])? != 1 {
            return Err(Fail::invalid("no such active key"));
        }
        audit(&db, "key.revoke", json!({"key_id": id}))
    }

    pub fn keys(&self) -> Result<Vec<Value>, Fail> {
        let found = rows(&self.db(), "SELECT id, tenant, prefix, created_at, revoked_at, scopes, expires_at \
                                      FROM api_keys ORDER BY id DESC", &[])?;
        Ok(found.into_iter().map(|r| Value::Object(parse(r, "scopes"))).collect())
    }

    pub fn authenticate(&self, secret: &str) -> Result<Option<Identity>, Fail> {
        let found = rows(&self.db(), "SELECT t.id, t.rps, k.scopes FROM api_keys k JOIN tenants t ON t.id=k.tenant \
              WHERE k.hash=? AND k.revoked_at IS NULL AND t.status='active' \
              AND (k.expires_at IS NULL OR k.expires_at > ?)", &[&sha256_hex(secret), &now()])?;
        Ok(found.into_iter().next().map(|row| {
            let scoped = !row["scopes"].is_null();
            let row = parse(row, "scopes");
            let list = row["scopes"].as_array().into_iter().flatten();
            Identity {
                tenant: row["id"].as_str().unwrap_or_default().to_string(),
                rps: row["rps"].as_f64().unwrap_or(1.0),
                scopes: scoped.then(|| list.filter_map(|s| s.as_str().map(String::from)).collect()),
            }
        }))
    }

    // Management tokens

    pub fn create_token(&self, name: &Value, role: &Value, ttl: &Value) -> Result<Value, Fail> {
        let name = name.as_str().filter(|n| is_name(n))
            .ok_or_else(|| Fail::invalid("token name must be lowercase letters, digits and hyphens"))?;
        let role = role.as_str().filter(|r| ["viewer", "operator"].contains(r))
            .ok_or_else(|| Fail::invalid("role must be viewer or operator"))?;
        let seconds = lifetime(Some(ttl))?;
        let secret = new_secret("tsm_");
        let at = now();
        let db = self.db();
        run(&db, "INSERT INTO management_tokens(name, role, hash, created_at, expires_at) VALUES(?,?,?,?,?)",
            &[&name, &role, &sha256_hex(&secret), &at, &seconds.map(|s| at + s)])?;
        let id = db.last_insert_rowid();
        audit(&db, "token.create", json!({"token_id": id, "name": name, "role": role}))?;
        Ok(json!({"id": id, "name": name, "role": role, "secret": secret}))
    }

    /// The name and role of a live management token.
    pub fn token(&self, secret: &str) -> Result<Option<(String, String)>, Fail> {
        let found = rows(&self.db(), "SELECT name, role FROM management_tokens WHERE hash=? AND revoked_at IS NULL \
              AND (expires_at IS NULL OR expires_at > ?)", &[&sha256_hex(secret), &now()])?;
        let text = |r: &Row, k: &str| r[k].as_str().unwrap_or_default().to_string();
        Ok(found.first().map(|r| (text(r, "name"), text(r, "role"))))
    }

    pub fn tokens(&self) -> Result<Vec<Value>, Fail> {
        self.list("SELECT id, name, role, created_at, expires_at, revoked_at FROM management_tokens \
                   ORDER BY id DESC", &[])
    }

    pub fn revoke_token(&self, id: i64) -> Result<(), Fail> {
        let db = self.db();
        if run(&db, "UPDATE management_tokens SET revoked_at=? WHERE id=? AND revoked_at IS NULL",
               &[&now(), &id])? != 1 {
            return Err(Fail::invalid("no such active token"));
        }
        audit(&db, "token.revoke", json!({"token_id": id}))
    }

    // Stored keys, logs and what is derived from them

    /// Record that a key exists. Returns whether it is new, or refuses when the quota is full.
    pub fn remember_key(&self, service: &str, tenant: &str, key: &str) -> Result<bool, Fail> {
        let db = self.db();
        let known = !rows(&db, "SELECT 1 FROM state_keys WHERE service=? AND tenant=? AND key=?",
                          &[&service, &tenant, &key])?.is_empty();
        if !known && !rows(&db, "SELECT 1 FROM tenants WHERE id=?1 AND max_keys <= \
                                 (SELECT COUNT(*) FROM state_keys WHERE tenant=?1)", &[&tenant])?.is_empty() {
            return Err(Fail::new(429, "key_quota", "this tenant has reached its stored key quota"));
        }
        run(&db, "INSERT INTO state_keys VALUES(?,?,?,?) \
                  ON CONFLICT(service, tenant, key) DO UPDATE SET updated_at=excluded.updated_at",
            &[&service, &tenant, &key, &now()])?;
        Ok(!known)
    }

    pub fn forget_key(&self, service: &str, tenant: &str, key: &str) -> Result<(), Fail> {
        run(&self.db(), "DELETE FROM state_keys WHERE service=? AND tenant=? AND key=?",
            &[&service, &tenant, &key])?;
        Ok(())
    }

    pub fn state_keys(&self, service: &str, tenant: Option<&str>) -> Result<Vec<Value>, Fail> {
        self.list("SELECT tenant, key, updated_at FROM state_keys WHERE service=?1 AND (?2 IS NULL OR tenant=?2) \
                   ORDER BY updated_at DESC LIMIT 100", &[&service, &tenant])
    }

    pub fn log(&self, row: &LogRow) -> Result<(), Fail> {
        let db = self.db();
        run(&db, "INSERT INTO requests(ts, service, version, tenant, route, key, request_id, status, duplicate, \
                  latency_us, trace_id, link_id) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
            &[&now(), &row.service, &row.version, &row.tenant, &row.route, &row.key, &row.request_id, &row.status,
              &(row.duplicate as i64), &row.latency_us, &row.trace_id, &row.link_id])?;
        let id = db.last_insert_rowid();
        if id % 500 == 0 {
            run(&db, "DELETE FROM requests WHERE id <= ?", &[&(id - LOG_LIMIT)])?;
        }
        Ok(())
    }

    pub fn logs(&self, service: Option<&str>, tenant: Option<&str>, limit: i64) -> Result<Vec<Value>, Fail> {
        self.list("SELECT * FROM requests WHERE (?1 IS NULL OR service=?1) AND (?2 IS NULL OR tenant=?2) \
                   ORDER BY id DESC LIMIT ?3", &[&service, &tenant, &limit])
    }

    pub fn audit_log(&self) -> Result<Vec<Value>, Fail> {
        self.list("SELECT ts, action, detail FROM audit ORDER BY id DESC LIMIT 100", &[])
    }

    pub fn record_audit(&self, action: &str, detail: Value) -> Result<(), Fail> {
        audit(&self.db(), action, detail)
    }

    pub fn backlog(&self) -> Result<Value, Fail> {
        let found = rows(&self.db(), "SELECT COUNT(*) AS pending, COALESCE(SUM(blocked_since>0),0) AS blocked, \
                                      MIN(NULLIF(blocked_since,0)) AS oldest FROM pending p \
                                      WHERE NOT EXISTS (SELECT 1 FROM tenants t WHERE t.id=p.tenant AND t.status!='active')", &[])?;
        let age = found[0]["oldest"].as_f64().map_or(0.0, |o| ((now() - o) * 10.0).round() / 10.0);
        Ok(json!({"pending": found[0]["pending"], "blocked": found[0]["blocked"], "oldest_blocked_seconds": age}))
    }

    pub fn link_health(&self) -> Result<Vec<Value>, Fail> {
        self.list("SELECT l.id, l.source, l.event, l.target, l.route, \
              COALESCE(SUM(d.status=200),0) AS delivered, \
              COALESCE(SUM(d.status IN (429,500,503)),0) AS blocked_attempts, \
              COALESCE(SUM(d.status!=200 AND d.status NOT IN (429,500,503)),0) AS rejected, \
              (SELECT status FROM deliveries WHERE link_id=l.id ORDER BY id DESC LIMIT 1) AS last_status \
              FROM links l LEFT JOIN deliveries d ON d.link_id=l.id GROUP BY l.id ORDER BY l.id", &[])
    }

    /// Requests, refusals and p99 per minute, oldest first, from the retained request log.
    pub fn series(&self, service: Option<&str>) -> Result<Vec<Value>, Fail> {
        const MINUTES: i64 = 30;
        let first = (now() as i64) / 60 - MINUTES + 1;
        let found = rows(&self.db(), "SELECT ts, status, latency_us FROM requests \
              WHERE ts >= ?1 AND (?2 IS NULL OR service=?2)", &[&(first * 60), &service])?;
        let mut buckets: Vec<(i64, i64, Vec<i64>)> = (0..MINUTES).map(|_| (0, 0, Vec::new())).collect();
        for row in found {
            let index = row["ts"].as_f64().unwrap_or(0.0) as i64 / 60 - first;
            let Some(bucket) = usize::try_from(index).ok().and_then(|i| buckets.get_mut(i)) else {
                continue;
            };
            if row["status"].as_i64().unwrap_or(0) < 400 {
                bucket.0 += 1;
            } else {
                bucket.1 += 1;
            }
            bucket.2.push(row["latency_us"].as_i64().unwrap_or(0));
        }
        Ok(buckets
            .into_iter()
            .enumerate()
            .map(|(i, (ok, failed, mut latencies))| {
                latencies.sort_unstable();
                json!({"minute": (first + i as i64) * 60, "ok": ok, "failed": failed,
                       "p99_ms": percentile(&latencies, 0.99)})
            })
            .collect())
    }

    pub fn failures(&self) -> Result<Vec<Value>, Fail> {
        self.list("SELECT service, route, status, COUNT(*) AS count, MAX(trace_id) AS trace_id FROM requests \
                   WHERE status>=400 AND ts>=? GROUP BY service, route, status ORDER BY count DESC LIMIT 10",
                  &[&(now() - 1800.0)])
    }

    pub fn trace(&self, id: &str) -> Result<Vec<Value>, Fail> {
        self.list("SELECT ts, service, version, tenant, route, key, request_id, status, duplicate, latency_us, \
                   link_id FROM requests WHERE trace_id=? ORDER BY id LIMIT 200", &[&id])
    }

    pub fn stats(&self, service: &str) -> Result<Value, Fail> {
        let db = self.db();
        let mut stats = rows(&db, "SELECT COUNT(*) AS requests, COALESCE(SUM(duplicate),0) AS replays, \
              COALESCE(SUM(status>=400),0) AS rejected, COALESCE(SUM(status=429),0) AS limited \
              FROM requests WHERE service=?", &[&service])?.remove(0);
        let mut latencies: Vec<i64> = rows(&db, "SELECT latency_us FROM requests WHERE service=? \
                                                 ORDER BY id DESC LIMIT 1000", &[&service])?
            .iter().filter_map(|r| r["latency_us"].as_i64()).collect();
        latencies.sort_unstable();
        stats.insert("p50_ms".into(), percentile(&latencies, 0.50));
        stats.insert("p99_ms".into(), percentile(&latencies, 0.99));
        let keys = rows(&db, "SELECT COUNT(*) AS n FROM state_keys WHERE service=?", &[&service])?;
        stats.insert("keys".into(), keys[0]["n"].clone());
        Ok(Value::Object(stats))
    }
}

/// The value at quantile `q` of sorted microseconds, in milliseconds.
fn percentile(sorted: &[i64], q: f64) -> Value {
    let index = ((q * sorted.len() as f64) as usize).min(sorted.len().saturating_sub(1));
    sorted.get(index).map_or(Value::Null, |us| json!((*us as f64 / 10.0).round() / 100.0))
}
