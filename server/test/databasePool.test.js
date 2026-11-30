import assert from "node:assert/strict";
import test from "node:test";
import { setImmediate } from "node:timers/promises";
import { manageDatabasePool, retryTransientRead } from "../src/lib/databasePool.js";

test("returns a late checkout to the pool after the caller times out", async () => {
  let resolveCheckout;
  const checkout = new Promise((resolve) => { resolveCheckout = resolve; });
  let releases = 0;
  const pool = manageDatabasePool({ getConnection: () => checkout }, { acquireTimeoutMs: 20 });

  await assert.rejects(pool.getConnection(), { code: "DB_ACQUIRE_TIMEOUT", statusCode: 503 });
  resolveCheckout({ release: () => { releases++; } });
  await setImmediate();
  assert.equal(releases, 1);
});

test("destroys a connection on command timeout and keeps it out of the pool", async () => {
  let destroyed = 0;
  let released = 0;
  const raw = {
    query: () => new Promise(() => {}),
    destroy: () => { destroyed++; },
    release: () => { released++; },
  };
  const pool = manageDatabasePool({ getConnection: async () => raw }, { commandTimeoutMs: 20 });
  await assert.rejects(pool.query("SELECT 1"), { code: "DB_COMMAND_TIMEOUT", statusCode: 503 });
  assert.equal(destroyed, 1);
  assert.equal(released, 0);
});

test("a lost commit acknowledgement is reported after one attempt", async () => {
  let commits = 0;
  let destroyed = 0;
  const raw = {
    commit: () => {
      commits++;
      return new Promise(() => {});
    },
    destroy: () => { destroyed++; },
  };
  const pool = manageDatabasePool({ getConnection: async () => raw }, { commandTimeoutMs: 20 });
  const lease = await pool.getConnection();
  await assert.rejects(lease.commit(), { code: "DB_COMMAND_TIMEOUT" });
  await assert.rejects(lease.rollback(), { code: "DB_CONNECTION_CLOSED" });
  lease.release();
  assert.equal(commits, 1);
  assert.equal(destroyed, 1);
});

test("only an explicit read retries a transient error", async () => {
  let calls = 0;
  const results = await retryTransientRead(async () => {
    if (++calls === 1) throw Object.assign(new Error("transport reset"), { code: "ECONNRESET" });
    return ["fresh result"];
  });
  assert.deepEqual(results, ["fresh result"]);
  assert.equal(calls, 2);

  let failures = 0;
  await assert.rejects(retryTransientRead(async () => {
    failures++;
    throw Object.assign(new Error("invalid SQL"), { code: "ER_PARSE_ERROR" });
  }), { code: "ER_PARSE_ERROR" });
  assert.equal(failures, 1);
});
