import assert from "node:assert/strict";
import { appendFileSync, mkdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { setTimeout as wait } from "node:timers/promises";
import dotenv from "dotenv";
import mysql from "mysql2/promise";

const folder = path.resolve(process.argv[2] || "test-results/connection-probe");
mkdirSync(folder, { recursive: true });
const settings = dotenv.parse(readFileSync(path.resolve("server/.env")));
const names = ["Hera", "Artemis", "Athena"];
const profiles = [
  { name: "idle-120", idleSeconds: 120 },
  { name: "idle-180", idleSeconds: 180 },
  { name: "idle-225", idleSeconds: 225 },
  { name: "tcp-keepalive-225", idleSeconds: 225, keepAliveInitialDelay: 30000 },
  { name: "sql-heartbeat-225", idleSeconds: 225, heartbeat: true },
];

function log(event) {
  appendFileSync(path.join(folder, "connection-probe.jsonl"), JSON.stringify({
    timestamp: new Date().toISOString(),
    ...event,
  }) + "\n");
}

function options(node) {
  const prefix = node.toUpperCase() + "_DB_";
  return {
    host: settings[prefix + "HOST"],
    port: Number(settings[prefix + "PORT"]),
    user: settings[prefix + "USER"],
    password: settings[prefix + "PASSWORD"],
    database: "railway_db",
    connectTimeout: 5000,
  };
}

async function query(connection, sql = "SELECT CONNECTION_ID() AS sessionId") {
  const start = performance.now();
  try {
    const [[row]] = await connection.query({ sql, timeout: 6500 });
    return { ...row, ok: true, elapsedMs: Math.round(performance.now() - start) };
  } catch (error) {
    return { ok: false, code: error.code ?? error.name, elapsedMs: Math.round(performance.now() - start) };
  }
}

async function observeFresh(node, sessionId) {
  const connection = await mysql.createConnection(options(node));
  try {
    const probe = await query(connection);
    const [rows] = await connection.execute(
      "SELECT COMMAND AS command, TIME AS idleSeconds FROM information_schema.PROCESSLIST WHERE ID = ?",
      [sessionId]
    );
    return { ...probe, agedServerSession: rows[0] ?? null };
  } finally {
    connection.destroy();
  }
}

async function probe(node, profile) {
  const connection = await mysql.createConnection({
    ...options(node),
    ...(profile.keepAliveInitialDelay && { keepAliveInitialDelay: profile.keepAliveInitialDelay }),
  });
  const stream = connection.connection.stream;
  const events = [];
  connection.on("error", (error) => events.push({ type: "error", code: error.code ?? error.name }));
  stream.on("close", () => events.push({ type: "socket-close" }));
  try {
    const initial = await query(connection);
    assert(initial.ok, "The initial read did not complete.");
    log({ node, profile: profile.name, event: "opened", ...initial });
    const started = performance.now();
    if (profile.heartbeat) {
      for (let interval = 1; interval <= 5; interval++) {
        await wait(Math.max(0, interval * 45000 - (performance.now() - started)));
        if (interval < 5) {
          const heartbeat = await query(connection, "SELECT 1 AS heartbeat");
          log({ node, profile: profile.name, event: "heartbeat", ...heartbeat });
          assert(heartbeat.ok, "A query on the periodic heartbeat connection timed out.");
        }
      }
    } else {
      await wait(profile.idleSeconds * 1000);
    }
    const agedMs = Math.round(performance.now() - started);
    const socketBefore = { readyState: stream.readyState, bytesRead: stream.bytesRead, bytesWritten: stream.bytesWritten };
    const [reused, fresh] = await Promise.all([query(connection), observeFresh(node, initial.sessionId)]);
    const result = {
      node, profile: profile.name, event: "compared", agedMs, reused, fresh, socketBefore,
      socketAfter: { readyState: stream.readyState, bytesRead: stream.bytesRead, bytesWritten: stream.bytesWritten },
      events,
    };
    log(result);
    console.log(JSON.stringify({ node, profile: profile.name, agedMs, reused: reused.ok, code: reused.code, fresh: fresh.ok }));
    return result;
  } finally {
    connection.destroy();
  }
}

const outcomes = await Promise.allSettled(names.flatMap(node => profiles.map(profile => probe(node, profile))));
for (const item of outcomes) {
  if (item.status === "rejected") log({ event: "probe-error", code: item.reason.code ?? item.reason.name });
}
if (outcomes.some(item => item.status === "rejected")) process.exitCode = 1;
