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
CREATE TABLE IF NOT EXISTS infrastructure(name TEXT PRIMARY KEY, block TEXT NOT NULL, uses TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS hosts(name TEXT PRIMARY KEY, address TEXT NOT NULL, zone TEXT);
CREATE TABLE IF NOT EXISTS graph_plans(
  id TEXT PRIMARY KEY, base TEXT NOT NULL, document TEXT NOT NULL, created_at REAL NOT NULL, applied TEXT);
CREATE TABLE IF NOT EXISTS deliveries(
  id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL NOT NULL, link_id INTEGER NOT NULL,
  tenant TEXT NOT NULL, key TEXT NOT NULL, status INTEGER NOT NULL);
