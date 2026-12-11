const crypto = require('crypto');
const { Pool } = require('pg');
const razorpay = require('./razorpay');

// Payments live in their own PostgreSQL database (PAYMENTS_DATABASE_URL), separate
// from the website's JSON database. A registration is copied into the website
// database only after Razorpay confirms the full amount was paid.
const LINK_LIFETIME_SECONDS = 20 * 60;

// Docker-based hosting panels (Pterodactyl, Pelican, etc.) usually have no IPv6
// route. Neon publishes IPv6 addresses too, so prefer IPv4 to avoid hanging connects.
if (String(process.env.PAYMENTS_DB_IPV6 || '').toLowerCase() !== 'true') {
  try { require('dns').setDefaultResultOrder('ipv4first'); } catch {}
}

const CONNECT_TIMEOUT_MS = Number(process.env.PAYMENTS_DB_TIMEOUT_MS) || 8000;
const LOCK_LEASE_SECONDS = 90;

let active = null; // { name, query(text, params) }
let connecting = null;
let schemaReady = null;
const finalizing = new Map();

// Local SQLite file (Node's built-in node:sqlite, no extra package), used when no
// external database is set or the external one cannot be reached (common on panels).
// It is a separate file from the website's JSON database.
const path = require('path');
const fs = require('fs');
const LOCAL_FILE = path.resolve(String(process.env.PAYMENTS_SQLITE_PATH || '').trim() || path.join(__dirname, '..', 'data', 'payments.sqlite'));
const LOCAL_MARKER = `${LOCAL_FILE}.in-use`;
const LOCAL_TIMEOUT_MS = 30000;
const ISO_NOW = "strftime('%Y-%m-%dT%H:%M:%fZ', 'now')";

const SQLITE_SCHEMA = [
  'PRAGMA journal_mode = WAL',
  'PRAGMA busy_timeout = 5000',
  `CREATE TABLE IF NOT EXISTS payment_orders (
        id text PRIMARY KEY,
        reference_id text NOT NULL UNIQUE,
        event_id text NOT NULL,
        event_title text NOT NULL,
        email text NOT NULL,
        phone_norm text NOT NULL,
        amount_paise integer NOT NULL CHECK (amount_paise > 0),
        currency text NOT NULL DEFAULT 'INR',
        status text NOT NULL DEFAULT 'created',
        registration text NOT NULL,
        razorpay_link_id text UNIQUE,
        razorpay_payment_id text UNIQUE,
        short_url text,
        note text,
        registration_saved integer NOT NULL DEFAULT 0,
        sheet_synced integer NOT NULL DEFAULT 0,
        expires_at text NOT NULL,
        paid_at text,
        created_at text NOT NULL DEFAULT (${ISO_NOW}),
        updated_at text NOT NULL DEFAULT (${ISO_NOW})
      )`,
  `CREATE UNIQUE INDEX IF NOT EXISTS payment_orders_one_open_per_email
        ON payment_orders (event_id, lower(email)) WHERE status = 'created'`,
  'CREATE INDEX IF NOT EXISTS payment_orders_event_phone ON payment_orders (event_id, phone_norm)',
  `CREATE TABLE IF NOT EXISTS payment_audit (
        id integer PRIMARY KEY AUTOINCREMENT,
        order_id text,
        source text NOT NULL,
        detail text NOT NULL DEFAULT '{}',
        created_at text NOT NULL DEFAULT (${ISO_NOW})
      )`,
  `CREATE TABLE IF NOT EXISTS payment_locks (
        name text PRIMARY KEY,
        token text NOT NULL,
        expires_at text NOT NULL
      )`,
];

// Rewrites the few PostgreSQL-only expressions used in this file into SQLite.
// Timestamps are stored as ISO-8601 UTC text, which sorts and compares correctly.
function toSqlite(text) {
  return text
    .replace(/now\(\) \+ \$(\d+)::int \* interval '1 second'/g, (_, n) => `strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '+' || ?${n} || ' seconds')`)
    .replace(/now\(\) - interval '(\d+) (\w+)'/g, (_, n, unit) => `strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-${n} ${unit}')`)
    .replace(/to_timestamp\(\$(\d+)\)/g, (_, n) => `strftime('%Y-%m-%dT%H:%M:%fZ', ?${n}, 'unixepoch')`)
    .replace(/now\(\)/g, () => ISO_NOW)
    .replace(/'\{\}'::jsonb/g, "'{}'")
    .replace(/\$(\d+)/g, '?$1');
}

function toSqliteParam(value) {
  if (value === undefined) return null;
  if (typeof value === 'boolean') return value ? 1 : 0;
  return value;
}

function fromSqliteRow(row) {
  const out = { ...row };
  for (const key of ['registration', 'detail']) {
    if (typeof out[key] === 'string') { try { out[key] = JSON.parse(out[key]); } catch {} }
  }
  return out;
}

function createSqliteDriver() {
  let DatabaseSync;
  try {
    ({ DatabaseSync } = require('node:sqlite'));
  } catch {
    throw new Error(`The local SQLite payment database needs Node.js 22.13 or newer (this server runs ${process.version}).`);
  }
  fs.mkdirSync(path.dirname(LOCAL_FILE), { recursive: true });
  const database = new DatabaseSync(LOCAL_FILE);
  const cache = new Map();
  return {
    name: 'sqlite',
    schema: SQLITE_SCHEMA,
    query: async (text, params = []) => {
      let entry = cache.get(text);
      if (!entry) {
        const sql = toSqlite(text);
        entry = { statement: database.prepare(sql), returnsRows: /^\s*(SELECT|PRAGMA|WITH)\b|\bRETURNING\b/i.test(sql) };
        cache.set(text, entry);
      }
      const args = params.map(toSqliteParam);
      try {
        if (entry.returnsRows) {
          const rows = entry.statement.all(...args).map(fromSqliteRow);
          return { rows, rowCount: rows.length };
        }
        const result = entry.statement.run(...args);
        return { rows: [], rowCount: Number(result.changes) };
      } catch (err) {
        // Report unique-constraint violations with PostgreSQL's code so callers handle both alike.
        if (err.errcode === 2067 || err.errcode === 1555) err.code = '23505';
        throw err;
      }
    },
    close: async () => { try { database.close(); } catch {} },
  };
}

function configured() {
  return razorpay.configured();
}

function localFallbackAllowed() {
  return String(process.env.PAYMENTS_LOCAL_FALLBACK || '').trim().toLowerCase() !== 'false';
}

// Hosting panels often paste env values with surrounding quotes or spaces.
function databaseUrl() {
  return String(process.env.PAYMENTS_DATABASE_URL || '').trim().replace(/^['"]|['"]$/g, '');
}

function hostOf(url) {
  try { return new URL(url).hostname; } catch { return '(invalid URL)'; }
}

function isSupabase(url) {
  const host = hostOf(url);
  return host.endsWith('.supabase.com') || host.endsWith('.supabase.co');
}

// Supabase "Direct connection" hosts (db.<ref>.supabase.co) are IPv6-only, which
// Docker panels cannot reach. The Session pooler host works over IPv4.
function warnAboutSupabaseHost(url) {
  const host = hostOf(url);
  if (/^db\..+\.supabase\.co$/.test(host)) {
    console.warn('[payments] PAYMENTS_DATABASE_URL uses the Supabase Direct connection (IPv6 only). Hosting panels usually need the "Session pooler" URL instead (aws-0-<region>.pooler.supabase.com:5432).');
  }
}

// Connection methods tried in order until one works:
//  - websocket: Neon over WSS on port 443
//  - http:      Neon over plain HTTPS requests on port 443 (works behind strict firewalls/proxies)
//  - tcp:       standard PostgreSQL on port 5432
//  - sqlite:    local SQLite file data/payments.sqlite (no network needed)
// Set PAYMENTS_DB_DRIVER=websocket|http|tcp|sqlite to force a single method.
// Once the SQLite file has been used it stays in use (so pending payments are
// never looked up in the wrong place) until data/payments.sqlite.in-use is deleted.
function driverOrder(url) {
  let forced = String(process.env.PAYMENTS_DB_DRIVER || '').trim().toLowerCase();
  if (forced === 'local') forced = 'sqlite';
  if (['tcp', 'websocket', 'http', 'sqlite'].includes(forced)) return [forced];
  if (!url || ['local', 'sqlite'].includes(url.toLowerCase())) return ['sqlite'];
  if (localFallbackAllowed() && fs.existsSync(LOCAL_MARKER)) return ['sqlite'];
  const remote = hostOf(url).endsWith('.neon.tech') ? ['websocket', 'http', 'tcp'] : ['tcp'];
  return localFallbackAllowed() ? [...remote, 'sqlite'] : remote;
}

function withTimeout(promise, ms, label) {
  let timer;
  return Promise.race([
    promise,
    new Promise((_, reject) => { timer = setTimeout(() => reject(new Error(`${label} timed out after ${ms} ms`)), ms); }),
  ]).finally(() => clearTimeout(timer));
}

function createDriver(name, url) {
  if (name === 'sqlite') return createSqliteDriver();
  if (name === 'http') {
    const { neon } = require('@neondatabase/serverless');
    const sql = neon(url, { fullResults: true });
    return {
      name,
      query: (text, params = []) => withTimeout(sql.query(text, params), CONNECT_TIMEOUT_MS * 2, 'Database query'),
      close: async () => {},
    };
  }
  const options = { connectionString: url, max: 5, idleTimeoutMillis: 30000, connectionTimeoutMillis: CONNECT_TIMEOUT_MS };
  if (name === 'tcp' && isSupabase(url)) {
    // Supabase signs its certificates with its own root CA, which Node does not
    // trust by default. Use PAYMENTS_DB_CA (path to Supabase's CA file) to verify it;
    // otherwise the connection is still encrypted but the certificate is not checked.
    const caPath = String(process.env.PAYMENTS_DB_CA || '').trim();
    const parsed = new URL(url);
    parsed.searchParams.delete('sslmode');
    options.connectionString = parsed.toString();
    options.ssl = caPath ? { ca: fs.readFileSync(caPath, 'utf8') } : { rejectUnauthorized: false };
  }
  let pool;
  if (name === 'websocket') {
    const neon = require('@neondatabase/serverless');
    neon.neonConfig.webSocketConstructor = require('ws');
    pool = new neon.Pool(options);
  } else {
    pool = new Pool(options);
  }
  pool.on('error', err => console.error(`[payments] PostgreSQL pool error (${name}):`, err.message));
  return { name, query: (text, params) => pool.query(text, params), close: () => pool.end().catch(() => {}) };
}

// Picks the first connection method that answers, and remembers it. If all fail,
// the next request tries again, so a temporary outage recovers on its own.
async function connect() {
  const url = databaseUrl();
  if (url && isSupabase(url)) warnAboutSupabaseHost(url);
  const failures = [];
  for (const name of driverOrder(url)) {
    const started = Date.now();
    let driver = null;
    try {
      driver = createDriver(name, url);
      await withTimeout(driver.query('SELECT 1'), name === 'sqlite' ? LOCAL_TIMEOUT_MS : CONNECT_TIMEOUT_MS + 2000, `${name} connection`);
      if (name === 'sqlite') {
        fs.writeFileSync(LOCAL_MARKER, new Date().toISOString());
        console.log(`[payments] Using the local SQLite payment database (${path.relative(process.cwd(), LOCAL_FILE) || LOCAL_FILE}) - ready in ${Date.now() - started} ms`);
        if (failures.length) console.warn('[payments] External database was not reachable from this host, so payments are stored locally instead. Online payments will work normally.');
      } else {
        console.log(`[payments] Database reachable via ${name} (${hostOf(url)}) in ${Date.now() - started} ms`);
      }
      return driver;
    } catch (err) {
      failures.push(`${name}: ${err.code ? err.code + ' ' : ''}${err.message}`);
      console.warn(`[payments] ${name} connection failed: ${err.code || ''} ${err.message}`);
      if (driver) driver.close();
    }
  }
  const error = new Error(`Database NOT reachable (${hostOf(url)}). Tried -> ${failures.join(' | ')}`);
  error.code = 'PAYMENTS_DB_UNREACHABLE';
  throw error;
}

async function getDriver() {
  if (active) return active;
  if (!connecting) {
    connecting = connect()
      .then(driver => { active = driver; return driver; })
      .finally(() => { connecting = null; });
  }
  return connecting;
}

const db = () => ({ query: async (text, params) => (await getDriver()).query(text, params) });

// Runs once at startup so the hosting panel console shows whether the payment
// database is reachable, with the real reason when it is not.
async function checkConnection() {
  if (!razorpay.configured()) { console.warn('[payments] RAZORPAY_KEY_ID / RAZORPAY_KEY_SECRET are not set - online payments are disabled.'); return false; }
  try {
    await getDriver();
    await ensureSchema();
    return true;
  } catch (err) {
    console.error(`[payments] ${err.message}`);
    console.error('[payments] Fix: check PAYMENTS_DATABASE_URL, make sure the database (Neon/Supabase) project is active, and that this host allows outgoing HTTPS (443) or PostgreSQL (5432).');
    return false;
  }
}

const SCHEMA_STATEMENTS = [
  `CREATE TABLE IF NOT EXISTS payment_orders (
        id uuid PRIMARY KEY,
        reference_id text NOT NULL UNIQUE,
        event_id text NOT NULL,
        event_title text NOT NULL,
        email text NOT NULL,
        phone_norm text NOT NULL,
        amount_paise integer NOT NULL CHECK (amount_paise > 0),
        currency text NOT NULL DEFAULT 'INR',
        status text NOT NULL DEFAULT 'created',
        registration jsonb NOT NULL,
        razorpay_link_id text UNIQUE,
        razorpay_payment_id text UNIQUE,
        short_url text,
        note text,
        registration_saved boolean NOT NULL DEFAULT false,
        sheet_synced boolean NOT NULL DEFAULT false,
        expires_at timestamptz NOT NULL,
        paid_at timestamptz,
        created_at timestamptz NOT NULL DEFAULT now(),
        updated_at timestamptz NOT NULL DEFAULT now()
      )`,
  `CREATE UNIQUE INDEX IF NOT EXISTS payment_orders_one_open_per_email
        ON payment_orders (event_id, lower(email)) WHERE status = 'created'`,
  `CREATE INDEX IF NOT EXISTS payment_orders_event_phone ON payment_orders (event_id, phone_norm)`,
  `CREATE TABLE IF NOT EXISTS payment_audit (
        id bigserial PRIMARY KEY,
        order_id uuid,
        source text NOT NULL,
        detail jsonb NOT NULL DEFAULT '{}'::jsonb,
        created_at timestamptz NOT NULL DEFAULT now()
      )`,
  `CREATE TABLE IF NOT EXISTS payment_locks (
        name text PRIMARY KEY,
        token text NOT NULL,
        expires_at timestamptz NOT NULL
      )`,
];

function ensureSchema() {
  if (!schemaReady) {
    schemaReady = (async () => {
      const driver = await getDriver();
      for (const statement of driver.schema || SCHEMA_STATEMENTS) await driver.query(statement);
    })().catch(err => { schemaReady = null; throw err; });
  }
  return schemaReady;
}

function normPhone(value) {
  return String(value || '').replace(/\D/g, '').slice(-10);
}

async function audit(orderId, source, detail) {
  try {
    await db().query('INSERT INTO payment_audit (order_id, source, detail) VALUES ($1, $2, $3)', [orderId, source, JSON.stringify(detail || {})]);
  } catch (err) {
    console.error('[payments] Audit write failed:', err.message);
  }
}

async function housekeeping() {
  await db().query(`UPDATE payment_orders SET status = 'expired', updated_at = now() WHERE status = 'created' AND expires_at < now()`);
  // Drop the pending form answers of abandoned payments after a day.
  await db().query(`UPDATE payment_orders SET registration = '{}'::jsonb, updated_at = now()
    WHERE status IN ('expired', 'cancelled', 'failed') AND expires_at < now() - interval '1 day' AND registration <> '{}'::jsonb`);
}

// Lease lock stored in a table so it works with every driver (including the
// stateless HTTPS one) and across server instances. An expired lease (crashed
// holder) can be taken over. With wait=false a busy lock returns `busyValue`.
async function tryAcquire(name, token) {
  const { rows } = await db().query(
    `INSERT INTO payment_locks (name, token, expires_at) VALUES ($1, $2, now() + $3::int * interval '1 second')
     ON CONFLICT (name) DO UPDATE SET token = EXCLUDED.token, expires_at = EXCLUDED.expires_at
       WHERE payment_locks.expires_at < now()
     RETURNING token`,
    [name, token, LOCK_LEASE_SECONDS],
  );
  return rows.length > 0 && rows[0].token === token;
}

async function withLock(name, wait, busyValue, fn) {
  const token = crypto.randomUUID();
  const deadline = Date.now() + 30000;
  while (!(await tryAcquire(name, token))) {
    if (!wait) return busyValue;
    if (Date.now() > deadline) throw new Error(`Timed out waiting for lock ${name}`);
    await new Promise(resolve => setTimeout(resolve, 300));
  }
  try {
    return await fn();
  } finally {
    await db().query('DELETE FROM payment_locks WHERE name = $1 AND token = $2', [name, token]).catch(() => {});
  }
}

// The order ID is the browser's idempotency key, so a repeated request finds its
// earlier attempt here and gets the same answer instead of a second payment.
async function existingAttempt(id) {
  const { rows } = await db().query('SELECT status, short_url, expires_at FROM payment_orders WHERE id = $1', [id]);
  const row = rows[0];
  if (!row) return null;
  if (row.status === 'paid' || row.status === 'refund_required') return { alreadyPaid: true };
  if (row.status === 'created' && row.short_url && new Date(row.expires_at) > new Date()) return { paymentUrl: row.short_url, replayed: true };
  if (row.status === 'created') return { status: 409, error: 'Your payment is already being prepared. Please wait a moment.' };
  return { status: 409, error: 'This payment attempt has ended. Please submit the form again.' };
}

// Creates a Razorpay Payment Link for a validated registration and returns the
// hosted payment URL. Nothing is written to the website database here.
async function startCheckout({ record, callbackUrl }) {
  await ensureSchema();
  return withLock(`checkout:${record.id}`, true, null, async () => {
    const replay = await existingAttempt(record.id);
    if (replay) return replay;
    return createCheckout({ record, callbackUrl });
  });
}

async function createCheckout({ record, callbackUrl }) {
  await housekeeping();
  const phone = normPhone(record.phone);
  const amountPaise = Math.round(Number(record.amount) * 100);

  const paid = await db().query(
    `SELECT 1 FROM payment_orders WHERE event_id = $1 AND status IN ('paid', 'refund_required')
       AND (lower(email) = lower($2) OR (phone_norm <> '' AND phone_norm = $3)) LIMIT 1`,
    [record.eventId, record.email, phone],
  );
  if (paid.rowCount) return { status: 409, error: 'A payment for this event has already been completed with this email or phone number.' };

  // Replace any open link for the same person so only the latest form details can be paid for.
  const open = await db().query(
    `SELECT id, razorpay_link_id FROM payment_orders WHERE event_id = $1 AND lower(email) = lower($2) AND status = 'created'`,
    [record.eventId, record.email],
  );
  for (const row of open.rows) {
    if (row.razorpay_link_id) {
      try {
        await razorpay.cancelPaymentLink(row.razorpay_link_id);
      } catch (err) {
        const link = await razorpay.fetchPaymentLink(row.razorpay_link_id).catch(() => null);
        if (!link || link.status === 'paid' || link.status === 'partially_paid') {
          return { status: 409, error: 'Your previous payment is still being confirmed. Please wait a minute and refresh.' };
        }
      }
    }
    await db().query(`UPDATE payment_orders SET status = 'cancelled', note = 'Replaced by a newer attempt', updated_at = now() WHERE id = $1 AND status = 'created'`, [row.id]);
  }

  const id = record.id;
  const referenceId = id.replace(/-/g, '');
  const expireBy = Math.floor(Date.now() / 1000) + LINK_LIFETIME_SECONDS;
  try {
    await db().query(
      `INSERT INTO payment_orders (id, reference_id, event_id, event_title, email, phone_norm, amount_paise, registration, expires_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, to_timestamp($9))`,
      [id, referenceId, record.eventId, record.eventTitle, record.email, phone, amountPaise, JSON.stringify(record), expireBy],
    );
  } catch (err) {
    if (err.code === '23505') return (await existingAttempt(id)) || { status: 409, error: 'A payment is already being started for this email. Please try again in a moment.' };
    throw err;
  }

  let link;
  try {
    link = await razorpay.createPaymentLink({
      amountPaise,
      referenceId,
      description: `${record.eventTitle} registration`,
      customer: { name: record.name, email: record.email, phone: record.phone },
      callbackUrl,
      expireBy,
    });
  } catch (err) {
    await db().query(`UPDATE payment_orders SET status = 'failed', note = $2, updated_at = now() WHERE id = $1`, [id, String(err.message).slice(0, 300)]);
    console.error('[payments] Payment link creation failed:', err.status || '', err.message);
    if (err.status === 401 || err.status === 403) {
      return { status: 502, contactOrganiser: true, error: 'The payment gateway (Razorpay) rejected the organiser’s account credentials, so the payment could not be started. No money has been taken.' };
    }
    if (err.status === 400) {
      const detail = /phone|contact/i.test(err.message) ? ' Please check that your contact number is a valid 10-digit mobile number.' : /email/i.test(err.message) ? ' Please check that your email address is correct.' : '';
      return { status: 400, contactOrganiser: !detail, error: `Razorpay could not create the payment with these details.${detail || ' The organiser’s payment settings may need attention.'} No money has been taken.` };
    }
    return { status: 502, error: 'The payment gateway (Razorpay) is not responding right now. Please wait a minute and press the button again. No money has been taken.' };
  }

  if (link.amount !== amountPaise || link.reference_id !== referenceId || !/^https:\/\//.test(String(link.short_url || ''))) {
    await db().query(`UPDATE payment_orders SET status = 'failed', note = 'Unexpected payment link response', updated_at = now() WHERE id = $1`, [id]);
    return { status: 502, contactOrganiser: true, error: 'The payment gateway returned an unexpected response, so the payment was not started. No money has been taken.' };
  }
  await db().query(`UPDATE payment_orders SET razorpay_link_id = $2, short_url = $3, updated_at = now() WHERE id = $1`, [id, link.id, link.short_url]);
  await audit(id, 'checkout_created', { linkId: link.id, amountPaise });
  return { paymentUrl: link.short_url };
}

// Confirms a payment against Razorpay's API (never trusting the browser alone),
// then hands the stored registration to `commit` exactly once.
async function confirmPayment({ linkId, source }, commit) {
  await ensureSchema();
  const found = await db().query('SELECT * FROM payment_orders WHERE razorpay_link_id = $1', [linkId]);
  const order = found.rows[0];
  if (!order) return { state: 'unknown' };

  if (!finalizing.has(order.id)) {
    // In-process map joins duplicate callbacks; the advisory lock blocks a second server instance.
    const run = withLock(`finalize:${order.id}`, false, 'pending', () => finalize(order, source, commit));
    finalizing.set(order.id, run.finally(() => finalizing.delete(order.id)));
  }
  const state = await finalizing.get(order.id);
  return { state, eventId: order.event_id };
}

async function finalize(order, source, commit) {
  const link = await razorpay.fetchPaymentLink(order.razorpay_link_id);
  await audit(order.id, source, { linkStatus: link.status, amountPaid: link.amount_paid });

  const fullyPaid = link.status === 'paid'
    && link.id === order.razorpay_link_id
    && link.reference_id === order.reference_id
    && link.currency === order.currency
    && Number(link.amount_paid) === Number(order.amount_paise);
  if (!fullyPaid) {
    if (['cancelled', 'expired'].includes(link.status)) {
      await db().query(`UPDATE payment_orders SET status = $2, updated_at = now() WHERE id = $1 AND status = 'created'`, [order.id, link.status]);
      return 'failed';
    }
    return 'pending';
  }

  const captured = (link.payments || []).find(p => p && p.status === 'captured') || (link.payments || [])[0];
  await db().query(
    `UPDATE payment_orders SET status = 'paid', razorpay_payment_id = COALESCE(razorpay_payment_id, $2), paid_at = COALESCE(paid_at, now()), updated_at = now()
     WHERE id = $1 AND status IN ('created', 'expired', 'cancelled', 'failed')`,
    [order.id, captured?.payment_id || null],
  );

  const current = (await db().query('SELECT * FROM payment_orders WHERE id = $1', [order.id])).rows[0];
  if (current.status === 'refund_required') return 'refund_required';
  if (current.status !== 'paid') return 'pending';
  if (current.registration_saved) return 'success';

  const record = {
    ...current.registration,
    paymentStatus: 'Paid',
    paymentId: current.razorpay_payment_id || '',
    paymentLinkId: current.razorpay_link_id,
    paidAt: new Date(current.paid_at || Date.now()).toISOString(),
  };
  const outcome = await commit(record);
  if (outcome.saved) {
    await db().query(`UPDATE payment_orders SET registration_saved = true, sheet_synced = $2, updated_at = now() WHERE id = $1`, [order.id, Boolean(outcome.sheetSynced)]);
    return 'success';
  }
  await db().query(`UPDATE payment_orders SET status = 'refund_required', note = $2, updated_at = now() WHERE id = $1`, [order.id, outcome.reason || 'Registration could not be saved']);
  console.error(`[payments] Order ${order.id} paid but not registered (${outcome.reason}). Refund required.`);
  return 'refund_required';
}

module.exports = { configured, startCheckout, confirmPayment, checkConnection };
