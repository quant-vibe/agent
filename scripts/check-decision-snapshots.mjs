import fs from "node:fs";
import { spawn, spawnSync } from "node:child_process";
import { DatabaseSync } from "node:sqlite";
import { createHash, randomBytes } from "node:crypto";
import { createServer } from "node:net";
import { once } from "node:events";
import assert from "node:assert/strict";
import { setTimeout } from "node:timers/promises";
import path from "node:path";

process.umask(0o077);
function requiredPath(name) {
  const value = process.env[name];
  assert.ok(
    value && path.isAbsolute(value),
    name + " must be an absolute path",
  );
  return fs.realpathSync(value);
}

const binary = requiredPath("QUANT_TERMINAL_API_BIN");
const archive = requiredPath("QUANT_E2E_MARKET_ARCHIVE");
const scratch = requiredPath("TMPDIR");
fs.accessSync(binary, fs.constants.X_OK);
const inputs = ["SPY.parquet", "MSFT.parquet", "live_quotes/snapshot.json"];
for (const file of inputs)
  fs.accessSync(path.join(archive, file), fs.constants.R_OK);
const bind = createServer().listen(0, "127.0.0.1");
await once(bind, "listening");
const port = bind.address().port;
const url = "http://127.0.0.1:" + port;
bind.close();
await once(bind, "close");
const dir = fs.mkdtempSync(path.join(scratch, "check-snapshots-"));
let server;
try {
  const key = "qv_agent_local_" + randomBytes(20).toString("hex");
  const read = "qv_agent_local_" + randomBytes(20).toString("hex");
  const data = dir + "/data";
  fs.mkdirSync(data + "/live_quotes", { recursive: true });
  fs.mkdirSync(dir + "/dist");
  for (const file of inputs) {
    fs.copyFileSync(path.join(archive, file), path.join(data, file));
  }
  const db = new DatabaseSync(data + "/users.db");
  db.exec(`
  CREATE TABLE users (
    user_id TEXT PRIMARY KEY, email TEXT NOT NULL UNIQUE, display_name TEXT NOT NULL DEFAULT '',
    role TEXT NOT NULL DEFAULT 'member', status TEXT NOT NULL DEFAULT 'active', is_active INTEGER NOT NULL DEFAULT 1,
    created_at_utc TEXT NOT NULL DEFAULT '2026-12-01T00:00:00Z'
  );
  CREATE TABLE sessions (
    session_id TEXT PRIMARY KEY, session_hash TEXT NOT NULL UNIQUE, user_id TEXT NOT NULL,
    expires_at_utc TEXT NOT NULL DEFAULT '', revoked_at_utc TEXT NOT NULL DEFAULT ''
  );
  CREATE TABLE api_keys (
    key_id TEXT PRIMARY KEY, key_hash TEXT NOT NULL UNIQUE, user_id TEXT NOT NULL,
    scope TEXT NOT NULL DEFAULT 'read_only', key_kind TEXT NOT NULL DEFAULT 'pat',
    scopes_json TEXT NOT NULL DEFAULT '[]', bound_agent_id TEXT NOT NULL DEFAULT '',
    rate_limit_rpm INTEGER NOT NULL DEFAULT 60, expires_at_utc TEXT NOT NULL DEFAULT '',
    revoked_at_utc TEXT NOT NULL DEFAULT '', grace_expires_at_utc TEXT NOT NULL DEFAULT ''
  );
  CREATE TABLE user_intel_subscriptions (
    user_id TEXT NOT NULL, pack_id TEXT NOT NULL, enabled INTEGER NOT NULL DEFAULT 0,
    updated_at_utc TEXT NOT NULL DEFAULT '', PRIMARY KEY (user_id, pack_id)
  );
  INSERT INTO users (user_id,email,display_name) VALUES ('usr_local','local@example.com','Local');
  INSERT INTO user_intel_subscriptions VALUES ('usr_local','ai_desk_committee_catalysts',1,'2026-12-01T00:00:00Z');
`);
  const insert =
    db.prepare(`INSERT INTO api_keys (key_id,key_hash,user_id,scope,key_kind,scopes_json,bound_agent_id,expires_at_utc)
  VALUES (?,?,'usr_local',?,'agent',?,'ag_local','2099-01-01T00:00:00Z')`);
  for (const [token, scope, scopes] of [
    [key, "workspace_rw", ["data:read", "arena:telemetry:write"]],
    [read, "read_only", ["data:read"]],
  ]) {
    insert.run(
      scope,
      createHash("sha256").update(token).digest("hex"),
      scope,
      JSON.stringify(scopes),
    );
  }
  db.close();
  server = spawn(
    binary,
    [
      "serve",
      "--host",
      "127.0.0.1",
      "--port",
      String(port),
      "--data-dir",
      data,
      "--dist-dir",
      dir + "/dist",
    ],
    {
      cwd: dir,
      env: {
        HOME: dir,
        TMPDIR: dir,
        PATH: process.env.PATH,
        QUANT_LEGAL_SIGNING_SECRET: randomBytes(32).toString("hex"),
        QUANT_LEGAL_RECEIPT_SIGNING_KEY: randomBytes(32).toString("base64"),
        QUANT_DB_BACKEND: "sqlite",
        QUANT_MULTI_TENANT: "1",
        QUANT_PUBLIC_GUEST_MODE: "1",
        QUANT_PUBLIC_BASE_URL: url,
        QUANT_ALLOWED_ORIGINS: url,
      },
      stdio: "ignore",
    },
  );
  await once(server, "spawn");
  const endpoint = url + "/api/v1/platform/ground-truth/SPY";
  let probe;
  for (let i = 0; i < 80 && server.exitCode === null; i++) {
    try {
      probe = await fetch(endpoint, {
        method: "OPTIONS",
        signal: AbortSignal.timeout(1500),
      });
      break;
    } catch {
      await setTimeout(150);
    }
  }
  assert(probe, "server not ready");
  console.log("OPTIONS", probe.status, probe.headers.get("allow"));
  assert.ok(
    probe.ok || probe.status === 405,
    "Terminal did not advertise a healthy snapshot route",
  );
  assert.match(probe.headers.get("allow") || "", /\bPOST\b/);
  const run = spawnSync(
    "cargo",
    [
      "test",
      "--offline",
      "--locked",
      "--features",
      "live-harness-e2e",
      "--lib",
      "quantvibe_client::snapshot_methods::tests",
      "--",
      "--nocapture",
      "--test-threads=1",
    ],
    {
      cwd: path.resolve(import.meta.dirname, ".."),
      env: {
        ...process.env,
        QUANT_E2E_TERMINAL_PORT: String(port),
        QUANT_E2E_AGENT_KEY: key,
        QUANT_E2E_READ_KEY: read,
      },
      encoding: "utf8",
      stdio: ["ignore", "pipe", "pipe"],
    },
  );
  if (run.error) throw run.error;
  const redact = (output) =>
    output.replaceAll(key, "[redacted]").replaceAll(read, "[redacted]");
  process.stdout.write(redact(run.stdout));
  if (run.status !== 0) process.stderr.write(redact(run.stderr));
  assert.equal(run.status, 0);
  const id = /persisted snapshot (gt_\S+)/.exec(run.stdout)?.[1];
  assert(id);
  const platform = new DatabaseSync(data + "/platform.db", { readOnly: true });
  const rows = platform
    .prepare("SELECT snapshot_id,symbol FROM ground_truth_snapshots")
    .all();
  platform.close();
  assert.equal(rows.length, 1);
  assert.equal(rows[0].snapshot_id, id);
  assert.equal(rows[0].symbol, "SPY");
  console.log("PASS exact persisted snapshot, no second-symbol write");
} finally {
  if (server?.pid && server.exitCode === null && server.signalCode === null) {
    const exited = once(server, "exit");
    server.kill();
    const deadline = setTimeout(2000).then(() => {
      if (server.exitCode === null && server.signalCode === null)
        server.kill("SIGKILL");
    });
    await Promise.race([exited, deadline]);
    await exited;
  }
  fs.rmSync(dir, { recursive: true, force: true });
}
