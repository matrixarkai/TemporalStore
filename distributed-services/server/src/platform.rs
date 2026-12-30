// SPDX-License-Identifier: Apache-2.0
//! Requests, event delivery, deployment review and health, over one in-process shard.
use crate::definition::{check_text, integer, plan, validate};
use crate::observe::Metrics;
use crate::store::{LogRow, Mark, Store};
use crate::util::{now, python_json, random_hex, sha256, sha256_hex, Fail};
use serde_json::{json, Map, Value};
use std::collections::{HashMap, VecDeque};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, SyncSender};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use temporal_service_local::Runtime;

const MAX_SAFE: i64 = 1 << 53;

fn retryable(status: u16) -> bool {
    status == 429 || status == 500 || status == 503
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Token bucket per tenant: a burst of one second, refilled at rps.
#[derive(Default)]
pub struct RateLimiter {
    buckets: Mutex<HashMap<String, (f64, Instant)>>,
}

impl RateLimiter {
    /// 0 when admitted, else the seconds until a token is available.
    pub fn take(&self, tenant: &str, rps: f64) -> f64 {
        let mut buckets = locked(&self.buckets);
        let at = Instant::now();
        let (tokens, then) = buckets.get(tenant).copied().unwrap_or((rps, at));
        let tokens = rps.min(tokens + at.duration_since(then).as_secs_f64() * rps);
        let (left, wait) = if tokens >= 1.0 { (tokens - 1.0, 0.0) } else { (tokens, (1.0 - tokens) / rps) };
        buckets.insert(tenant.to_string(), (left, at));
        wait
    }
}

/// Where a request came from, for tracing.
pub struct Origin {
    pub trace: String,
    pub link: Option<i64>,
}

pub struct Platform {
    pub store: Store,
    runtime: Mutex<Runtime>,
    pub limiter: RateLimiter,
    pub metrics: Metrics,
    pub admin_token: String,
    started: Instant,
    plans: Mutex<VecDeque<(String, Value, i64)>>,
    key_locks: Vec<Mutex<()>>,
    delivery: Mutex<()>,
    wake: SyncSender<()>,
    pub delivery_paused: AtomicBool,
    delivery_alive: AtomicBool,
    calls: AtomicU64,
    failures: AtomicU64,
}

impl Platform {
    pub fn open(home: &Path) -> Result<Arc<Self>, String> {
        std::fs::create_dir_all(home).map_err(|e| e.to_string())?;
        let runtime = Runtime::open(&home.join("shard"))?;
        let store = Store::open(&home.join("metadata.sqlite")).map_err(|e| e.message)?;
        let admin_token = admin_token(home)?;
        let (wake, woken) = sync_channel(1);
        let platform = Arc::new(Platform {
            store,
            runtime: Mutex::new(runtime),
            limiter: RateLimiter::default(),
            metrics: Metrics::default(),
            admin_token,
            started: Instant::now(),
            plans: Mutex::default(),
            key_locks: (0..64).map(|_| Mutex::new(())).collect(),
            delivery: Mutex::new(()),
            wake,
            delivery_paused: AtomicBool::new(false),
            delivery_alive: AtomicBool::new(true),
            calls: AtomicU64::new(0),
            failures: AtomicU64::new(0),
        });
        let worker = Arc::clone(&platform);
        std::thread::spawn(move || worker.deliver_forever(woken));
        Ok(platform)
    }

    pub fn call(&self, command: &str, mut fields: Value) -> Result<Value, Fail> {
        fields["cmd"] = json!(command);
        self.calls.fetch_add(1, Ordering::Relaxed);
        locked(&self.runtime).handle(fields).map_err(|failure| match failure.code {
            "fingerprint_mismatch" => Fail::new(422, "request_id_reused", failure.message),
            "invalid" => Fail::invalid(failure.message),
            _ => {
                self.failures.fetch_add(1, Ordering::Relaxed);
                Fail::new(503, "unavailable", failure.message)
            }
        })
    }

    // Requests

    /// Run one request as an authenticated tenant, then count and log it.
    pub fn invoke(&self, tenant: &str, service: &str, path: &str, body: &Value, origin: &Origin) -> (u16, Value) {
        let start = Instant::now();
        let found = match self.store.service(service) {
            Ok(Some(found)) => found,
            Ok(None) => {
                let fail = Fail::new(404, "unknown_service", "no such service");
                return (fail.status, fail.body());
            }
            Err(fail) => return (fail.status, fail.body()),
        };
        let definition = &found["definition"];
        let mut seen = (None, None);
        let outcome = if definition["kind"] == "ranking" {
            self.ranking(tenant, definition, path, body, &mut seen)
        } else {
            self.record(tenant, definition, path, body, &origin.trace, &mut seen)
        };
        let (status, result) = outcome.unwrap_or_else(|fail| (fail.status, fail.body()));
        let declared = if definition["kind"] == "ranking" {
            path == "/observe" || path == "/rank"
        } else {
            definition["routes"].as_array().is_some_and(|r| r.iter().any(|r| r["path"] == path))
        };
        // Text a caller made up must not reach metrics, the console or an agent.
        let shown = if declared { path } else { "<unknown>" };
        let elapsed = start.elapsed();
        let delivery = origin.link.is_some();
        self.metrics.request(service, shown, status, elapsed.as_secs_f64(), delivery);
        // A delivery that will be retried is not logged, or one blocked link would fill the log.
        if !(delivery && retryable(status)) {
            let logged = self.store.log(&LogRow {
                service,
                version: found["version"].as_i64().unwrap_or(0),
                tenant,
                route: shown,
                key: seen.0.as_deref(),
                request_id: seen.1.as_deref(),
                status,
                duplicate: result["duplicate"] == true,
                latency_us: elapsed.as_micros() as i64,
                trace_id: &origin.trace,
                link_id: origin.link,
            });
            if let Err(fail) = logged {
                eprintln!("request log: {}", fail.message);
            }
        }
        (status, result)
    }

    /// Held while a key is admitted and written, so releasing a new key cannot race.
    fn key_lock(&self, service: &str, tenant: &str, key: &str) -> MutexGuard<'_, ()> {
        let mut hasher = DefaultHasher::new();
        (service, tenant, key).hash(&mut hasher);
        locked(&self.key_locks[hasher.finish() as usize % self.key_locks.len()])
    }

    fn record(&self, tenant: &str, definition: &Value, path: &str, body: &Value, trace: &str,
              seen: &mut (Option<String>, Option<String>)) -> Result<(u16, Value), Fail> {
        let route = definition["routes"].as_array().and_then(|r| r.iter().find(|r| r["path"] == path));
        let route = route.ok_or_else(|| Fail::new(404, "unknown_route", "no such route"))?;
        let planned = plan(route, body)?;
        let name = definition["name"].as_str().unwrap_or_default();
        *seen = (Some(planned.key.clone()), Some(planned.request_id.clone()));
        let emits = !route["emit"].is_null();
        let reply = {
            let _held = self.key_lock(name, tenant, &planned.key);
            let added = self.store.remember_key(name, tenant, &planned.key)?;
            // Marked before the write so a crash cannot strand an event, and again after it
            // so a delivery pass that ran in between cannot clear the mark.
            if emits {
                self.store.mark_pending(name, tenant, &planned.key)?;
            }
            let applied = self.call("apply", json!({
                "service": name, "tenant": tenant, "key": planned.key, "route": path,
                "request_id": planned.request_id, "fingerprint": planned.fingerprint,
                "initial": definition["initial"], "ops": planned.ops, "event": route["emit"], "trace": trace,
                "now_ms": (now() * 1000.0) as u64, "dedup_max": definition["dedup"]["max"],
                "dedup_ttl_ms": definition["dedup"]["ttl_seconds"].as_u64().unwrap_or(0) * 1000,
            }));
            if added && applied.as_ref().is_err_and(|f| f.status == 400) {
                self.store.forget_key(name, tenant, &planned.key)?;
            }
            let reply = applied?;
            if emits && self.store.mark_pending(name, tenant, &planned.key)? {
                let _ = self.wake.try_send(());
            }
            if added && reply["receipt"]["status"] == 429 {
                self.store.forget_key(name, tenant, &planned.key)?; // a limit rejection stores nothing
            }
            reply
        };
        let receipt = &reply["receipt"];
        let status = receipt["status"].as_u64().unwrap_or(500) as u16;
        let mut result = json!({"value": receipt["value"], "event": receipt["event"], "duplicate": reply["duplicate"]});
        if status == 409 {
            result["error"] = json!({"code": "insufficient", "message": "not enough remaining; nothing changed"});
        } else if status == 429 {
            result["error"] = json!({"code": "limit_reached", "message": "route limit reached; nothing changed"});
        }
        Ok((status, result))
    }

    fn ranking(&self, tenant: &str, definition: &Value, path: &str, body: &Value,
               seen: &mut (Option<String>, Option<String>)) -> Result<(u16, Value), Fail> {
        if path != "/observe" && path != "/rank" {
            return Err(Fail::new(404, "unknown_route", "no such route"));
        }
        let body = body.as_object().ok_or_else(|| Fail::invalid("body must be a JSON object"))?;
        let extra: &[&str] = if path == "/rank" {
            &[]
        } else {
            &["request_id", "item", "impressions", "clicks", "timestamp_ms"]
        };
        let unknown: Vec<&str> = body
            .keys()
            .map(String::as_str)
            .filter(|k| !["user", "channel", "kind"].contains(k) && !extra.contains(k))
            .collect();
        if !unknown.is_empty() {
            return Err(Fail::invalid(format!("unknown fields: {}", unknown.join(", "))));
        }
        let number = |field: &str, high: i64| integer(body.get(field).unwrap_or(&Value::Null), 0, high, field);
        let (user, channel, kind) = (number("user", MAX_SAFE)?, number("channel", 65_535)?, number("kind", 65_535)?);
        let key = format!("{user}/{channel}/{kind}");
        let name = definition["name"].as_str().unwrap_or_default();
        seen.0 = Some(key.clone());
        if path == "/rank" {
            let reply = self.call("rank", json!({
                "service": name, "tenant": tenant, "user": user, "channel": channel, "kind": kind,
                "seconds": definition["window_seconds"], "top_k": definition["top_k"], "score": definition["score"],
            }))?;
            return Ok((200, reply));
        }
        let request_id = check_text(body.get("request_id"), "request_id")?;
        seen.1 = Some(request_id.to_string());
        let digest = sha256(&python_json(&json!([name, tenant, key, request_id]), true));
        let token = u64::from_be_bytes(digest[..8].try_into().unwrap_or_default()).max(1);
        let sent: Map<String, Value> =
            body.iter().filter(|(k, _)| *k != "request_id").map(|(k, v)| (k.clone(), v.clone())).collect();
        let fingerprint = sha256_hex(&python_json(&Value::Object(sent), true));
        if let Some((earlier, mut reply)) = self.store.ranking_receipt(name, tenant, &key, request_id)? {
            if earlier != fingerprint {
                return Err(Fail::new(422, "request_id_reused", "request_id was already used with a different body"));
            }
            reply["duplicate"] = json!(true);
            return Ok((200, reply));
        }
        let impressions = number("impressions", 1_000_000_000)?;
        let clicks = number("clicks", 1_000_000_000)?;
        let timestamp = match body.get("timestamp_ms") {
            None => (now() * 1000.0) as i64,
            Some(_) => number("timestamp_ms", MAX_SAFE)?,
        };
        let item = number("item", MAX_SAFE)?;
        if clicks > impressions {
            return Err(Fail::invalid("clicks cannot exceed impressions"));
        }
        let reply = {
            let _held = self.key_lock(name, tenant, &key);
            let added = self.store.remember_key(name, tenant, &key)?;
            let appended = self.call("append", json!({
                "service": name, "tenant": tenant, "user": user, "channel": channel, "kind": kind,
                "timestamp_ms": timestamp, "item": item, "impressions": impressions, "clicks": clicks,
                "retry_token": token,
            }));
            if added && appended.as_ref().is_err_and(|f| f.status == 400) {
                self.store.forget_key(name, tenant, &key)?;
            }
            appended?
        };
        self.store.keep_ranking_receipt(name, tenant, &key, request_id, &fingerprint, &reply)?;
        Ok((200, reply))
    }

    pub fn state(&self, service: &str, tenant: Option<&str>) -> Result<Vec<Value>, Fail> {
        let found = self.store.service(service)?;
        let found = found.ok_or_else(|| Fail::new(404, "unknown_service", "no such service"))?;
        let mut rows = self.store.state_keys(service, tenant)?;
        if found["definition"]["kind"] != "record" {
            return Ok(rows);
        }
        for row in &mut rows {
            let record = self.call("get", json!({"service": service, "tenant": row["tenant"], "key": row["key"]}))?;
            if let (Some(row), Some(record)) = (row.as_object_mut(), record.as_object()) {
                row.extend(record.clone());
            }
        }
        rows.retain(|row| row["exists"] == true);
        Ok(rows)
    }

    // Delivery over links: at least once, applied once within the target's receipt window.

    /// Deliver linked events now, following chains. Returns how many were handled.
    pub fn deliver_pending(&self) -> Result<u64, Fail> {
        let _one_at_a_time = locked(&self.delivery);
        let started = Instant::now();
        let mut total = 0;
        loop {
            let mut handled = 0;
            for mark in self.store.pending()? {
                match self.deliver_record(&mark) {
                    Ok(count) => handled += count,
                    // One unreadable record must not stop everyone else's deliveries.
                    Err(fail) => {
                        eprintln!("delivery for one record of {}: {}", mark.service, fail.message);
                        self.store.defer(&mark)?;
                    }
                }
            }
            total += handled;
            if handled == 0 || started.elapsed() > Duration::from_secs(1) {
                return Ok(total);
            }
        }
    }

    /// Each link keeps its own position in the outbox, so a blocked link does not hold
    /// back the others. An event leaves the outbox once every link has passed it.
    fn deliver_record(&self, mark: &Mark) -> Result<u64, Fail> {
        let identity = json!({"service": mark.service, "tenant": mark.tenant, "key": mark.key});
        let record = self.call("get", identity.clone())?;
        let events = record["events"].as_array().cloned().unwrap_or_default();
        // Read after the events: a link added in between must not miss one of them.
        let links = self.store.links(Some(&mark.service))?;
        let seq = |event: &Value| event["seq"].as_i64().unwrap_or(0);
        let mut passed = events.last().map_or(0, seq);
        let (mut handled, mut blocked) = (0, false);
        for link in &links {
            let id = link["id"].as_i64().unwrap_or(0);
            let created = (link["created_at"].as_f64().unwrap_or(0.0) * 1000.0) as i64;
            let start = self.store.cursor(id, &mark.tenant, &mark.key)?;
            let mut done = start;
            for event in events.iter().filter(|e| seq(e) > start) {
                if link["event"] == event["name"] && event["at_ms"].as_i64().unwrap_or(0) >= created {
                    let source = json!([id, mark.tenant, mark.service, mark.key, seq(event), event["at_ms"]]);
                    let request_id = format!("evt_{}", &sha256_hex(&python_json(&source, true))[..32]);
                    let mut body: Map<String, Value> = link["mapping"].as_object().cloned().unwrap_or_default();
                    for value in body.values_mut() {
                        if value == "$key" {
                            *value = json!(mark.key);
                        }
                    }
                    body.insert("request_id".into(), json!(request_id));
                    let trace = event["trace"].as_str().map_or_else(|| random_hex(16), String::from);
                    let (status, result) = self.invoke(
                        &mark.tenant,
                        link["target"].as_str().unwrap_or_default(),
                        link["route"].as_str().unwrap_or_default(),
                        &Value::Object(body),
                        &Origin { trace, link: Some(id) },
                    );
                    if retryable(status) {
                        blocked = true;
                        // Show that it is stuck: once per write to the record, not per retry.
                        if mark.delay == 0.0 {
                            self.store.delivered(id, &mark.tenant, &mark.key, status)?;
                        }
                        break;
                    }
                    if result["duplicate"] != true {
                        self.store.delivered(id, &mark.tenant, &mark.key, status)?;
                        handled += 1;
                    }
                }
                done = seq(event);
            }
            if done != start {
                self.store.set_cursor(id, &mark.tenant, &mark.key, done)?;
            }
            passed = passed.min(done);
        }
        if events.first().is_some_and(|first| passed >= seq(first)) {
            let mut ack = identity;
            ack["upto"] = json!(passed);
            self.call("ack", ack)?;
        }
        if blocked {
            self.store.defer(mark)?;
        } else {
            self.store.clear_pending(mark)?;
        }
        Ok(handled)
    }

    fn deliver_forever(&self, woken: Receiver<()>) {
        loop {
            // The timeout retries events that were rate limited.
            let _ = woken.recv_timeout(Duration::from_secs(1));
            if self.delivery_paused.load(Ordering::Relaxed) {
                continue;
            }
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.deliver_pending()));
            match outcome {
                Ok(Ok(_)) => {}
                Ok(Err(fail)) => eprintln!("event delivery: {}", fail.message),
                Err(_) => {
                    self.delivery_alive.store(false, Ordering::Relaxed);
                    return;
                }
            }
        }
    }

    // Deployment review

    /// Say what deploying would change, and remember it so exactly that can be applied.
    pub fn plan_deploy(&self, definition: &Value) -> Result<Value, Fail> {
        let clean = validate(definition)?;
        let name = clean["name"].as_str().unwrap_or_default().to_string();
        let base = self.store.service(&name)?.and_then(|c| c["version"].as_i64()).unwrap_or(0);
        let mut result = self.store.review(&clean)?;
        let id = format!("plan_{}", &sha256_hex(&python_json(&json!([base, clean]), true))[..24]);
        let mut plans = locked(&self.plans);
        plans.retain(|(known, _, _)| *known != id);
        plans.push_back((id.clone(), clean, base));
        while plans.len() > 100 {
            plans.pop_front();
        }
        result["plan_id"] = json!(id);
        result["service"] = json!(name);
        result["base_version"] = json!(base);
        Ok(result)
    }

    pub fn apply_plan(&self, id: &Value, allow_breaking: bool) -> Result<i64, Fail> {
        let stored = locked(&self.plans).iter().find(|(known, _, _)| id == known.as_str()).cloned();
        let (_, definition, base) = stored.ok_or_else(|| Fail::invalid("unknown plan_id; plan again"))?;
        self.store.deploy(&definition, allow_breaking, Some(base))
    }

    /// Apply a graph plan between delivery passes, so no pass sees links half changed.
    pub fn apply_graph(&self, id: &Value, allow_breaking: bool) -> Result<String, Fail> {
        let _between_passes = locked(&self.delivery);
        self.store.apply_graph(id, allow_breaking)
    }

    // Observability

    /// `ok`, or `degraded` when something needs a person even though requests may work.
    pub fn health(&self) -> Result<Value, Fail> {
        let backlog = self.store.backlog()?;
        let delivering = self.delivery_alive.load(Ordering::Relaxed);
        let flowing = backlog["oldest_blocked_seconds"].as_f64().unwrap_or(0.0) < 60.0;
        let status = if delivering && flowing { "ok" } else { "degraded" };
        Ok(json!({"status": status, "checks": {"runtime": true, "delivery": delivering, "links": flowing},
                  "uptime_seconds": self.started.elapsed().as_secs(), "backlog": backlog}))
    }

    pub fn prometheus(&self) -> Result<String, Fail> {
        let backlog = self.store.backlog()?;
        let gauge = |field: &str| backlog[field].as_f64().unwrap_or(0.0);
        let count = |value: &AtomicU64| value.load(Ordering::Relaxed) as f64;
        let mut text = self.metrics.render(&[
            ("tsstudio_runtime_up", "gauge", "Whether the runtime is serving.", 1.0),
            ("tsstudio_runtime_calls_total", "counter", "Commands sent to the runtime.", count(&self.calls)),
            ("tsstudio_runtime_call_failures_total", "counter", "Commands the engine failed.", count(&self.failures)),
            ("tsstudio_link_pending_records", "gauge", "Records with events to deliver.", gauge("pending")),
            ("tsstudio_link_blocked_records", "gauge", "Records whose delivery is backing off.", gauge("blocked")),
            ("tsstudio_link_oldest_blocked_seconds", "gauge", "Age of the oldest blocked record.",
             gauge("oldest_blocked_seconds")),
        ]);
        // Read from the retained delivery log, so these can fall as old rows are dropped.
        let wires = self.store.link_health()?;
        for (name, field, help) in [
            ("tsstudio_link_delivered", "delivered", "Deliveries accepted over a wire."),
            ("tsstudio_link_rejected", "rejected", "Deliveries the target refused."),
        ] {
            text.push_str(&format!("# HELP {name} {help}\n# TYPE {name} gauge\n"));
            for wire in &wires {
                text.push_str(&format!("{name}{{link=\"{}\"}} {}\n", wire["id"], wire[field].as_i64().unwrap_or(0)));
            }
        }
        Ok(text)
    }
}

/// Read the admin token, issuing one on first use.
fn admin_token(home: &Path) -> Result<String, String> {
    use std::io::Write;
    let path = home.join("admin-token");
    if !path.exists() {
        // Written aside and renamed, so a crash cannot leave a partial token behind.
        let partial = home.join("admin-token.tmp");
        let _ = std::fs::remove_file(&partial);
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let mut file = options.open(&partial).map_err(|e| e.to_string())?;
        write!(file, "tsa_{}", random_hex(32)).map_err(|e| e.to_string())?;
        std::fs::rename(&partial, &path).map_err(|e| e.to_string())?;
    }
    let token = std::fs::read_to_string(&path).map_err(|e| e.to_string())?.trim().to_string();
    if token.len() < 32 {
        return Err(format!("{} is empty or too short; delete it to issue a new token", path.display()));
    }
    Ok(token)
}
