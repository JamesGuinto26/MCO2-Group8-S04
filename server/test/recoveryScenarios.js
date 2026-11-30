import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { parseArgs } from "node:util";

const usage = `Usage: node server/test/recoveryScenarios.js --base-url <url>
  --artemis-stop-id <id> --athena-stop-id <id> --confirm-fixtures

Run all four recovery cases three times against the class demo deployment.
Supply pre-seeded, disposable records with the indicated owning shards and set RECOVERY_DEMO_TOKEN.
The script simulates node outages and logs results as JSON lines on stdout.`;

function fixtureId(value, name) {
  const id = Number(value);
  assert(Number.isSafeInteger(id) && id > 0, `${name} requires a positive stop ID.`);
  return id;
}

function logResult(result) {
  console.log(JSON.stringify({ timestamp: new Date().toISOString(), ...result }));
}

function assertReplicas(inspection, fragment, expectedRow) {
  const otherFragment = fragment === "Artemis" ? "Athena" : "Artemis";
  assert.equal(inspection.consistent, true, "The replica inspection reported a mismatch.");
  assert.equal(inspection.expectedFragment, fragment, "The fixture belongs to a different fragment.");
  assert.equal(inspection.replicas.Hera.reachable, true, "Hera is unreachable.");
  assert.equal(inspection.replicas[fragment].reachable, true, `${fragment} is unreachable.`);
  assert.equal(inspection.replicas[otherFragment].reachable, true, `${otherFragment} is unreachable.`);
  assert.equal(inspection.replicas[otherFragment].exists, false, "The non-owning fragment has the fixture.");
  assert.deepEqual(inspection.replicas.Hera.row, expectedRow, "Hera does not have the expected fixture.");
  assert.deepEqual(inspection.replicas[fragment].row, expectedRow, "The shard does not have the expected fixture.");
}

async function main() {
  const { values } = parseArgs({
    options: {
      "base-url": { type: "string" },
      "artemis-stop-id": { type: "string" },
      "athena-stop-id": { type: "string" },
      "confirm-fixtures": { type: "boolean" },
      help: { type: "boolean" },
    },
  });
  if (values.help) {
    console.log(usage);
    return;
  }

  assert(values["confirm-fixtures"], "Confirm that both IDs are disposable demo fixtures with --confirm-fixtures.");
  const token = process.env.RECOVERY_DEMO_TOKEN;
  assert(token, "Set RECOVERY_DEMO_TOKEN to the deployed operator token.");
  const baseUrl = new URL(values["base-url"] ?? "");
  assert(["http:", "https:"].includes(baseUrl.protocol), "The base URL must use HTTP or HTTPS.");
  assert(!baseUrl.username && !baseUrl.password, "Use a base URL without credentials.");
  const artemisStopId = fixtureId(values["artemis-stop-id"], "--artemis-stop-id");
  const athenaStopId = fixtureId(values["athena-stop-id"], "--athena-stop-id");
  assert.notEqual(artemisStopId, athenaStopId, "Use a different fixture on each shard.");

  async function request(path, method = "GET", payload) {
    const operatorAction = method === "POST" && path.startsWith("/api/recovery/");
    const response = await fetch(new URL(path, baseUrl), {
      method,
      headers: {
        ...(payload && { "Content-Type": "application/json" }),
        ...(operatorAction && { Authorization: `Bearer ${token}` }),
      },
      body: payload ? JSON.stringify(payload) : undefined,
      signal: AbortSignal.timeout(20000),
      redirect: "error",
    });
    const body = await response.json().catch(() => null);
    assert(response.ok && body, `${method} ${path} returned HTTP ${response.status}: ${body?.message ?? "no JSON result"}`);
    return { status: response.status, body };
  }

  async function inspect(stopId) {
    const { body } = await request(`/api/concurrency/inspect/${stopId}`);
    assert.equal(body.success, true, "Replica inspection failed.");
    return body;
  }

  async function readFromSurvivor(stopId, source, target, stationCode) {
    const { body } = await request(`/api/services/${stopId}?originNode=${target}`);
    assert.equal(body.transaction?.status, "COMMITTED", "The read did not commit during recovery.");
    assert.equal(body.transaction.targetNode, source, "The read did not use the surviving writer.");
    const row = body.transaction.readSnapshots?.[0]?.row;
    assert.equal(row?.station_code, stationCode, "The read returned a stale or missing fixture.");
    return { node: source, row };
  }

  const baselines = {};
  const { body: initialStatus } = await request("/api/recovery/status");
  assert.equal(initialStatus.enabled, true, "The deployment has not enabled recovery.");
  assert.equal(initialStatus.phase, "HEALTHY", "Complete any active recovery before starting the test.");
  assert.equal(initialStatus.pendingCount, 0, "Replay previously pending writes before starting the test.");
  for (const [fragment, id] of [["Artemis", artemisStopId], ["Athena", athenaStopId]]) {
    const inspection = await inspect(id);
    const row = inspection.replicas.Hera.row;
    assert.equal(Number(row?.stop_id), id, `${fragment} fixture is missing on Hera.`);
    assertReplicas(inspection, fragment, row);
    baselines[fragment] = { id, row };
  }

  async function runPair({ attempt, fragment, source, target, failureCase, recoveryCase }) {
    const { id, row } = baselines[fragment];
    const details = { attempt, stopId: id, fragment, source, target };
    let caseNumber = failureCase;
    try {
      assertReplicas(await inspect(id), fragment, row);
      const { body: switched } = await request("/api/recovery/switchover", "POST", { offlineNode: target });
      assert.equal(switched.phase, "DEGRADED");
      assert.equal(switched.nodes[target], "UNAVAILABLE");

      const writes = [];
      for (let index = 0; index < 2; index++) {
        const stationCode = `QA_${randomUUID().slice(0, 8)}`;
        const { status, body } = await request(`/api/services/${id}`, "PUT", {
          originNode: source,
          station_code: stationCode,
        });
        assert.equal(status, 202, "Expected the write to be accepted locally while replication is pending.");
        assert.equal(body.transaction?.status, "REPLICATION_PENDING");
        assert(body.transaction.operationId, "The write did not return a recovery operation ID.");
        const read = await readFromSurvivor(id, source, target, stationCode);
        writes.push({ stationCode, operationId: body.transaction.operationId, httpStatus: status, read });
      }

      const { body: journal } = await request("/api/recovery/status");
      const pending = journal.pending.filter((entry) => entry.stopId === id && entry.sourceNode === source && entry.targetNode === target);
      assert.deepEqual(pending.map((entry) => entry.operationId), writes.map((write) => write.operationId));
      assert.notEqual(writes[0].operationId, writes[1].operationId);
      logResult({ ...details, caseNumber, outcome: "PASS", before: row, writes });

      caseNumber = recoveryCase;
      const expectedRow = { ...row, station_code: writes.at(-1).stationCode };
      let readDuringReplay;
      if (recoveryCase === 2 && attempt === 1) {
        const { body: paused } = await request("/api/recovery/replay", "POST", { limit: 1 });
        assert.equal(paused.phase, "REPLAYING");
        assert.equal(paused.nodes[target], "RECOVERING");
        assert.equal(paused.verifiedWrites, 1);
        assert.deepEqual(paused.pending.map((entry) => entry.operationId), [writes[1].operationId]);
        readDuringReplay = await readFromSurvivor(id, source, target, expectedRow.station_code);
      }
      const { body: recovered } = await request("/api/recovery/replay", "POST", {});
      assert.equal(recovered.phase, "HEALTHY");
      assert.equal(recovered.nodes[target], "AVAILABLE");
      assert.equal(recovered.pendingCount, 0);
      const afterReplay = await inspect(id);
      assertReplicas(afterReplay, fragment, expectedRow);

      const restored = await request(`/api/services/${id}`, "PUT", { originNode: "Hera", station_code: row.station_code });
      assert.equal(restored.body.transaction?.status, "COMMITTED", "Fixture reset did not commit.");
      assertReplicas(await inspect(id), fragment, row);
      logResult({ ...details, caseNumber, outcome: "PASS", afterReplay: afterReplay.replicas, readDuringReplay });
    } catch (error) {
      logResult({ ...details, caseNumber, outcome: "FAIL", error: error.message });
      throw error;
    }
  }

  for (const [index, fragment] of ["Artemis", "Athena", "Artemis"].entries()) {
    const attempt = index + 1;
    await runPair({ attempt, fragment, source: fragment, target: "Hera", failureCase: 1, recoveryCase: 2 });
    await runPair({ attempt, fragment, source: "Hera", target: fragment, failureCase: 3, recoveryCase: 4 });
  }
}

try {
  await main();
} catch (error) {
  console.error(error.message);
  process.exitCode = 1;
}
