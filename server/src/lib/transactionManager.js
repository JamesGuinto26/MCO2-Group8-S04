import { randomUUID } from "node:crypto";
import { nodePools, NODE_NAMES } from "../db.js";
import {
  RECOVERY_ENABLED,
  RecoveryError,
  checkJournalCommit,
  confirmReplicaCommit,
  hasPendingWrites,
  recordRecoveryWrite,
  trackReplicaCommit,
  withRecoveryReadState,
  withRecoveryState,
} from "./recovery.js";
import {
  cleanServiceRow,
  getFragmentForDate,
  locateStopAcrossNodes,
  normalizeIsolationLevel,
  normalizeNode,
  rowsEqual,
  validateServiceDate,
} from "./routing.js";

const LOCK_TIMEOUT_SECONDS = 12;
const MAX_HOLD_MS = 5000;

const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const clampHoldMs = (ms) => {
  const num = Number(ms);
  if (!Number.isFinite(num) || num <= 0) return 0;
  return Math.min(MAX_HOLD_MS, Math.round(num));
};

async function openTxConnection(nodeName, isolationLevel) {
  const pool = nodePools[nodeName];
  if (!pool) {
    throw new Error(`Unknown database node: ${nodeName}`);
  }
  const conn = await pool.getConnection();
  try {
    await conn.query(
      `SET SESSION innodb_lock_wait_timeout = ${LOCK_TIMEOUT_SECONDS}`
    );
    await conn.query(
      `SET TRANSACTION ISOLATION LEVEL ${isolationLevel}`
    );
    await conn.query("START TRANSACTION");
    return conn;
  } catch (err) {
    conn.destroy();
    throw err;
  }
}

async function safeRollbackAndRelease(conn, lockKey) {
  if (!conn) return;
  try {
    await conn.query("ROLLBACK");
    await releaseHeraAdvisoryLock(conn, lockKey);
  } catch {
    conn.destroy();
  } finally {
    conn.release();
  }
}

async function acquireHeraAdvisoryLock(conn, stopId) {
  const lockKey = `railway_stop_${stopId}`;
  const [rows] = await conn.query("SELECT GET_LOCK(?, ?) AS acquired", [
    lockKey,
    LOCK_TIMEOUT_SECONDS,
  ]);
  const acquired = Number(rows?.[0]?.acquired) === 1;
  if (!acquired) {
    throw new Error(
      `Lock timeout waiting for Hera coordinator lock on stop_id=${stopId}`
    );
  }
  return lockKey;
}

async function releaseHeraAdvisoryLock(conn, lockKey) {
  if (!conn || !lockKey) return;
  try {
    await conn.query("DO RELEASE_LOCK(?)", [lockKey]);
  } catch {
    conn.destroy();
  }
}

async function selectStopOnConn(conn, stopId, forUpdate = false) {
  const suffix = forUpdate ? " FOR UPDATE" : "";
  const [rows] = await conn.execute(
    `SELECT stop_id, service_id, service_date, service_type,
            TRIM(TRAILING '\r' FROM station_code) AS station_code
     FROM railway_services
     WHERE stop_id = ?${suffix}`,
    [stopId]
  );
  return rows.length > 0 ? cleanServiceRow(rows[0]) : null;
}

/**
 * Inspects all 3 nodes (Hera, Artemis, Athena) for a given stop_id and
 * verifies distributed consistency invariants.
 */
export async function inspectAndVerifyStop(stopId) {
  return withRecoveryState((state) => inspectReplicas(stopId, state.offlineNode));
}

async function inspectReplicas(stopId, offlineNode) {
  const numericStopId = Number(stopId);
  const queries = await Promise.all(
    NODE_NAMES.map(async (node) => {
      try {
        if (node === offlineNode) throw new Error("Simulated outage or catch-up in progress.");
        const [rows] = await nodePools[node].execute(
          `SELECT stop_id, service_id, service_date, service_type,
                  TRIM(TRAILING '\r' FROM station_code) AS station_code
           FROM railway_services
           WHERE stop_id = ?`,
          [numericStopId]
        );
        return [
          node,
          {
            reachable: true,
            exists: rows.length > 0,
            row: rows.length > 0 ? cleanServiceRow(rows[0]) : null,
            error: null,
          },
        ];
      } catch (err) {
        return [
          node,
          {
            reachable: false,
            exists: false,
            row: null,
            error: err.message,
          },
        ];
      }
    })
  );

  const replicas = Object.fromEntries(queries);
  const checks = [];
  let consistent = true;

  const allReachable = NODE_NAMES.every((n) => replicas[n].reachable);
  checks.push({
    name: "All 3 nodes reachable",
    passed: allReachable,
    detail: allReachable
      ? "Hera, Artemis, and Athena responded."
      : "One or more nodes could not be reached.",
  });
  if (!allReachable) consistent = false;

  const heraRow = replicas.Hera.row;
  if (heraRow) {
    const expectedFragment = getFragmentForDate(heraRow.service_date);
    const otherFragment = expectedFragment === "Artemis" ? "Athena" : "Artemis";

    const matchesOwner = rowsEqual(heraRow, replicas[expectedFragment].row);
    checks.push({
      name: `Central (Hera) matches owning fragment (${expectedFragment})`,
      passed: matchesOwner,
      detail: matchesOwner
        ? `Hera and ${expectedFragment} hold identical values for stop_id=${numericStopId}.`
        : `Mismatch between Hera and ${expectedFragment}.`,
    });
    if (!matchesOwner) consistent = false;

    const absentFromOther = !replicas[otherFragment].exists;
    checks.push({
      name: `Absent from non-owning fragment (${otherFragment})`,
      passed: absentFromOther,
      detail: absentFromOther
        ? `${otherFragment} does not hold out-of-range record.`
        : `Duplicate or stale row found on ${otherFragment}.`,
    });
    if (!absentFromOther) consistent = false;
  } else {
    const absentEverywhere =
      !replicas.Artemis.exists && !replicas.Athena.exists;
    checks.push({
      name: "Deleted / absent across all replicas",
      passed: absentEverywhere,
      detail: absentEverywhere
        ? `stop_id=${numericStopId} is absent on Hera, Artemis, and Athena.`
        : `Orphan replica found despite absence on Hera.`,
    });
    if (!absentEverywhere) consistent = false;
  }

  return {
    stopId: numericStopId,
    consistent,
    expectedFragment: heraRow ? getFragmentForDate(heraRow.service_date) : null,
    replicas,
    checks,
  };
}

/**
 * Executes a transactional READ from originNode with location transparency.
 * Optionally performs a second read inside the same transaction (for Case #2
 * isolation-level demonstration).
 */
export async function runReadTransaction(options) {
  return withRecoveryReadState((state) => readTransaction(options, state));
}

async function readTransaction({
  txId = "Tx-Read",
  originNode = "Hera",
  stopId,
  isolationLevel = "REPEATABLE READ",
  secondReadDelayMs = 0,
  onEvent = () => {},
}, state) {
  const origin = normalizeNode(originNode);
  const level = normalizeIsolationLevel(isolationLevel);
  if (!origin) throw new Error(`Invalid originNode: ${originNode}`);
  if (!level) throw new Error(`Invalid isolationLevel: ${isolationLevel}`);

  const location = await locateStopAcrossNodes(stopId, state);
  let targetNode = origin;
  let routedVia = null;

  if (state.offlineNode === "Hera") {
    targetNode = location.fragment || (origin === "Hera" ? "Artemis" : origin);
  } else if (state.preferHera || origin === state.offlineNode ||
      (state.offlineNode && location.fragment === state.offlineNode)) {
    targetNode = "Hera";
  } else if (origin !== "Hera") {
    if (location.exists && location.fragment && location.fragment !== origin) {
      // Location transparency: origin fragment does not store this date range
      targetNode = location.fragment;
      routedVia = `${origin} → ${targetNode} (Location Transparency)`;
    } else if (!location.exists) {
      targetNode = "Hera";
      routedVia = `${origin} → Hera (Central Lookup)`;
    }
  }
  if (targetNode !== origin && !routedVia) {
    routedVia = `${origin} → ${targetNode} (Recovery Routing)`;
  }

  let conn = null;
  const readSnapshots = [];
  const startedAt = performance.now();

  try {
    onEvent({
      txId,
      originNode: origin,
      targetNode,
      phase: "START",
      detail: `Started ${level} READ transaction on ${targetNode}${routedVia ? ` (routed from ${origin})` : ""}.`,
    });

    conn = await openTxConnection(targetNode, level);

    const read1Start = performance.now();
    const row1 = await selectStopOnConn(conn, stopId, false);
    const read1WaitMs = Math.round(performance.now() - read1Start);

    readSnapshots.push({
      readIndex: 1,
      waitMs: read1WaitMs,
      row: row1,
    });

    onEvent({
      txId,
      originNode: origin,
      targetNode,
      phase: "READ_1",
      detail:
        read1WaitMs > 80
          ? `Read #1 completed after ${read1WaitMs}ms lock wait (station=${row1?.station_code ?? "NULL"}).`
          : `Read #1 returned ${row1 ? `station=${row1.station_code}, type=${row1.service_type}` : "NOT FOUND"}.`,
      rowSnapshot: row1,
    });

    const delayMs = clampHoldMs(secondReadDelayMs);
    if (delayMs > 0) {
      await delay(delayMs);
      const read2Start = performance.now();
      const row2 = await selectStopOnConn(conn, stopId, false);
      const read2WaitMs = Math.round(performance.now() - read2Start);

      readSnapshots.push({
        readIndex: 2,
        waitMs: read2WaitMs,
        row: row2,
      });

      const changed = !rowsEqual(row1, row2);
      onEvent({
        txId,
        originNode: origin,
        targetNode,
        phase: "READ_2",
        detail: changed
          ? `Read #2 observed CHANGED value (station=${row2?.station_code ?? "NULL"}) — Non-Repeatable Read.`
          : `Read #2 matched Read #1 (station=${row2?.station_code ?? "NULL"}) — Consistent Snapshot.`,
        rowSnapshot: row2,
      });
    }

    await conn.query("COMMIT");
    const totalMs = Math.round(performance.now() - startedAt);

    onEvent({
      txId,
      originNode: origin,
      targetNode,
      phase: "COMMIT",
      detail: `Read transaction committed in ${totalMs}ms.`,
    });

    return {
      txId,
      operation: "READ",
      originNode: origin,
      targetNode,
      routedVia,
      isolationLevel: level,
      status: "COMMITTED",
      lockWaitMs: read1WaitMs > 80 ? read1WaitMs : 0,
      durationMs: totalMs,
      readSnapshots,
      replicatedTo: [],
      error: null,
    };
  } catch (err) {
    await safeRollbackAndRelease(conn);
    conn = null;
    onEvent({
      txId,
      originNode: origin,
      targetNode,
      phase: "ROLLBACK",
      detail: `Read transaction rolled back: ${err.message}`,
    });
    return {
      txId,
      operation: "READ",
      originNode: origin,
      targetNode,
      routedVia,
      isolationLevel: level,
      status: "ROLLED_BACK",
      lockWaitMs: 0,
      durationMs: Math.round(performance.now() - startedAt),
      readSnapshots,
      replicatedTo: [],
      error: err.message,
    };
  } finally {
    if (conn) conn.release();
  }
}

function nextServiceRow(operation, stopId, existing, payload) {
  if (operation === "DELETE") return null;
  const serviceId = Number(payload.service_id ?? existing?.service_id);
  if ((operation === "INSERT" || payload.service_id !== undefined) &&
      (!Number.isSafeInteger(serviceId) || serviceId <= 0 || payload.service_id === null)) {
    throw new Error("service_id must be a positive safe integer.");
  }
  if (operation === "INSERT") {
    if (existing) throw new Error(`Record stop_id=${stopId} already exists.`);
    if (!validateServiceDate(payload.service_date)) {
      throw new Error("service_date must be a valid date in 2023 (YYYY-MM-DD).");
    }
    return {
      stop_id: stopId,
      service_id: serviceId,
      service_date: payload.service_date,
      service_type: payload.service_type ?? "Express",
      station_code: payload.station_code ?? "CEN",
    };
  }

  if (!existing) throw new Error(`Record stop_id=${stopId} not found.`);
  const serviceDate = payload.service_date || existing.service_date;
  if (!validateServiceDate(serviceDate)) {
    throw new Error("service_date must be a valid date in 2023 (YYYY-MM-DD).");
  }
  return {
    stop_id: stopId,
    service_id: serviceId,
    service_date: serviceDate,
    service_type: payload.service_type === undefined ? existing.service_type : payload.service_type,
    station_code: payload.station_code === undefined ? existing.station_code : payload.station_code,
  };
}

async function commitReplicatedWrite(source, stopId, changes, commit) {
  if (commit) {
    await recordRecoveryWrite(source, commit.operationId, stopId, changes);
    for (const { connection } of changes) await trackReplicaCommit(connection, commit.operationId);
    commit.attempted = true;
    await source.query("COMMIT");
    commit.confirmed = true;
  }

  for (const { connection, target } of changes) {
    await connection.query("COMMIT");
    if (commit) await confirmReplicaCommit(source, commit.operationId, target);
  }
  if (!commit) await source.query("COMMIT");
}

async function outcomeAfterCommitError(commit, sourceNode) {
  if (!commit?.attempted) return "ROLLED_BACK";
  if (commit.confirmed) return "REPLICATION_PENDING";
  try {
    if (await checkJournalCommit(sourceNode, commit.operationId)) return "REPLICATION_PENDING";
  } catch {
    // The commit acknowledgment may have been lost. Leave the result uncertain.
  }
  return "COMMIT_UNKNOWN";
}

async function writeDuringOutage(options, { node, target, existing, finalRow, startedAt, lockWaitMs }) {
  const { txId, operation, originNode, isolationLevel, stopId, holdMs, onEvent } = options;
  const commit = { operationId: randomUUID() };
  let connection;
  let status;
  let error = null;
  try {
    onEvent({ txId, originNode, targetNode: node, phase: "START", detail: `Started ${operation} on surviving writer ${node}.` });
    connection = await openTxConnection(node, isolationLevel);
    await selectStopOnConn(connection, stopId, true);
    if (operation === "INSERT") {
      await connection.execute(
        `INSERT INTO railway_services (stop_id, service_id, service_date, service_type, station_code)
         VALUES (?, ?, ?, ?, ?)`,
        [stopId, finalRow.service_id, finalRow.service_date, finalRow.service_type, finalRow.station_code]
      );
    } else if (operation === "UPDATE") {
      await connection.execute(
        `UPDATE railway_services SET service_id = ?, service_date = ?, service_type = ?, station_code = ?
         WHERE stop_id = ?`,
        [finalRow.service_id, finalRow.service_date, finalRow.service_type, finalRow.station_code, stopId]
      );
    } else if (existing) {
      await connection.execute("DELETE FROM railway_services WHERE stop_id = ?", [stopId]);
    }
    const changed = operation !== "DELETE" || Boolean(existing);
    if (changed) await recordRecoveryWrite(connection, commit.operationId, stopId, [{ target, row: finalRow }]);
    const pause = clampHoldMs(holdMs);
    if (pause) await delay(pause);
    commit.attempted = changed;
    await connection.commit();
    status = changed ? "REPLICATION_PENDING" : "COMMITTED";
  } catch (err) {
    error = err.message;
    await safeRollbackAndRelease(connection);
    connection = null;
    status = await outcomeAfterCommitError(commit, node);
  } finally {
    if (connection) connection.release();
  }

  const detail = status === "REPLICATION_PENDING"
    ? `Committed on ${node}. Replication to ${target} is pending.`
    : error ?? `No record to delete on ${node}.`;
  onEvent({ txId, originNode, targetNode: node, phase: status, detail, rowSnapshot: finalRow });
  return {
    txId, operation, originNode, targetNode: node, isolationLevel, status, lockWaitMs,
    routedVia: originNode === node ? null : `${originNode} → ${node} (Recovery Routing)`,
    durationMs: Math.round(performance.now() - startedAt),
    finalRow: status === "REPLICATION_PENDING" ? finalRow : null,
    replicatedTo: [], error,
    ...(commit.attempted && { operationId: commit.operationId }),
  };
}

export async function runWriteTransaction(options) {
  if (!RECOVERY_ENABLED) return writeReplicas(options);

  const originNode = normalizeNode(options.originNode ?? "Hera");
  const isolationLevel = normalizeIsolationLevel(options.isolationLevel);
  const operation = String(options.operation ?? "UPDATE").toUpperCase();
  const stopId = Number(options.stopId);
  if (!originNode || !isolationLevel) throw new RecoveryError(400, "Invalid origin node or isolation level.");
  if (!["INSERT", "UPDATE", "DELETE"].includes(operation) || !Number.isSafeInteger(stopId) || stopId <= 0) {
    throw new RecoveryError(400, "A valid write operation and stop ID are required.");
  }
  const normalized = { txId: "Tx-Write", payload: {}, onEvent: () => {}, ...options, originNode, isolationLevel, operation, stopId };

  return withRecoveryState(async (state, coordinator) => {
    const startedAt = performance.now();
    const lockKey = await acquireHeraAdvisoryLock(coordinator, stopId);
    const lockWaitMs = Math.round(performance.now() - startedAt);
    try {
      const { phase, offlineNode } = state;
      if (!offlineNode) {
        if (phase === "REPLAYING" || await hasPendingWrites(nodePools.Hera, stopId)) {
          throw new RecoveryError(503, "This record is awaiting replica catch-up. Retry after replay.");
        }
        return await writeReplicas(normalized, { lockWaitMs, startedAt });
      }

      const { row: existing } = await locateStopAcrossNodes(stopId, { offlineNode, preferHera: offlineNode !== "Hera" });
      const finalRow = nextServiceRow(operation, stopId, existing, normalized.payload);
      const previousFragment = existing ? getFragmentForDate(existing.service_date) : null;
      const nextFragment = finalRow ? getFragmentForDate(finalRow.service_date) : null;
      const affected = offlineNode === "Hera" || [previousFragment, nextFragment].includes(offlineNode);
      if (!affected) {
        if (await hasPendingWrites(nodePools.Hera, stopId)) {
          throw new RecoveryError(503, "This record is awaiting replica catch-up. Retry after replay.");
        }
        return await writeReplicas(normalized, { lockWaitMs, startedAt });
      }
      if (phase === "REPLAYING") throw new RecoveryError(503, "The replica is catching up. Retry the write after replay.");
      if (previousFragment && nextFragment && previousFragment !== nextFragment) {
        throw new RecoveryError(503, "Changes that move records between fragments require all nodes to be available.");
      }

      const fragment = previousFragment || nextFragment || "Artemis";
      const node = offlineNode === "Hera" ? fragment : "Hera";
      return await writeDuringOutage(normalized, {
        node, target: offlineNode, existing, finalRow, startedAt, lockWaitMs,
      });
    } finally {
      await releaseHeraAdvisoryLock(coordinator, lockKey);
    }
  });
}

async function writeReplicas({
  txId = "Tx-Write",
  originNode = "Hera",
  operation = "UPDATE",
  stopId,
  payload = {},
  isolationLevel = "REPEATABLE READ",
  holdMs = 0,
  onEvent = () => {},
}, coordinator) {
  const origin = normalizeNode(originNode);
  const level = normalizeIsolationLevel(isolationLevel);
  const op = String(operation).toUpperCase();
  const numericStopId = Number(stopId);

  if (!origin) throw new Error(`Invalid originNode: ${originNode}`);
  if (!level) throw new Error(`Invalid isolationLevel: ${isolationLevel}`);
  if (!["INSERT", "UPDATE", "DELETE"].includes(op)) {
    throw new Error(`Unsupported write operation: ${operation}`);
  }
  if (!Number.isSafeInteger(numericStopId) || numericStopId <= 0) {
    throw new Error(`Invalid stop_id: ${stopId}`);
  }

  let heraConn = null;
  let fragConn = null;
  let newFragConn = null;
  let lockKey = null;
  const startedAt = coordinator?.startedAt ?? performance.now();
  let lockWaitMs = 0;
  let replicatedTo = [];
  let targetFragment = null;
  let finalRow = null;
  const commit = coordinator ? { operationId: randomUUID() } : null;

  try {
    onEvent({
      txId,
      originNode: origin,
      targetNode: "Hera",
      phase: "START",
      detail: `Started ${level} ${op} from ${origin} for stop_id=${numericStopId}.`,
    });

    // Step 1: Canonical Lock Acquisition on Hera FIRST (prevents distributed deadlocks)
    const lockStart = performance.now();
    heraConn = await openTxConnection("Hera", level);
    if (!coordinator) lockKey = await acquireHeraAdvisoryLock(heraConn, numericStopId);
    const existingOnHera = await selectStopOnConn(heraConn, numericStopId, true);
    lockWaitMs = (coordinator?.lockWaitMs ?? 0) + Math.round(performance.now() - lockStart);

    onEvent({
      txId,
      originNode: origin,
      targetNode: "Hera",
      phase: "LOCK_ACQUIRED",
      detail: `Acquired Hera coordinator X-lock in ${lockWaitMs}ms.`,
    });

    if (op === "INSERT") {
      const newRow = nextServiceRow(op, numericStopId, existingOnHera, payload);
      targetFragment = getFragmentForDate(newRow.service_date);
      fragConn = await openTxConnection(targetFragment, level);

      const writeNodes =
        origin === targetFragment
          ? [targetFragment, "Hera"]
          : ["Hera", targetFragment];
      replicatedTo = [writeNodes[1]];

      for (const node of writeNodes) {
        const c = node === "Hera" ? heraConn : fragConn;
        await c.execute(
          `INSERT INTO railway_services (stop_id, service_id, service_date, service_type, station_code)
           VALUES (?, ?, ?, ?, ?)`,
          [
            newRow.stop_id,
            newRow.service_id,
            newRow.service_date,
            newRow.service_type,
            newRow.station_code,
          ]
        );
      }

      finalRow = newRow;
      onEvent({
        txId,
        originNode: origin,
        targetNode: writeNodes[1],
        phase: "REPLICATE",
        detail: `Inserted on ${writeNodes[0]} and replicated to ${writeNodes[1]}.`,
        rowSnapshot: finalRow,
      });
    } else if (op === "UPDATE") {
      finalRow = nextServiceRow(op, numericStopId, existingOnHera, payload);
      const { service_id: nextServiceId, service_date: nextDate, service_type: nextType, station_code: nextStation } = finalRow;

      const oldFragment = getFragmentForDate(existingOnHera.service_date);
      const newFragment = getFragmentForDate(nextDate);
      targetFragment = newFragment;

      fragConn = await openTxConnection(oldFragment, level);
      await selectStopOnConn(fragConn, numericStopId, true);

      if (oldFragment === newFragment) {
        const primaryNode = origin === oldFragment ? oldFragment : "Hera";
        const replicaNode = primaryNode === "Hera" ? oldFragment : "Hera";
        replicatedTo = [replicaNode];

        for (const node of [primaryNode, replicaNode]) {
          const c = node === "Hera" ? heraConn : fragConn;
          await c.execute(
            `UPDATE railway_services
             SET service_id = ?, service_date = ?, service_type = ?, station_code = ?
             WHERE stop_id = ?`,
            [nextServiceId, nextDate, nextType, nextStation, numericStopId]
          );
        }

        onEvent({
          txId,
          originNode: origin,
          targetNode: replicaNode,
          phase: "REPLICATE",
          detail: `Updated on ${primaryNode} (station=${nextStation}) and replicated to ${replicaNode}.`,
          rowSnapshot: finalRow,
        });
      } else {
        // Cross-shard migration (e.g., H1 <-> H2)
        newFragConn = await openTxConnection(newFragment, level);
        replicatedTo = [oldFragment, newFragment].filter((n) => n !== origin);

        await heraConn.execute(
          `UPDATE railway_services
           SET service_id = ?, service_date = ?, service_type = ?, station_code = ?
           WHERE stop_id = ?`,
          [nextServiceId, nextDate, nextType, nextStation, numericStopId]
        );
        await fragConn.execute(
          `DELETE FROM railway_services WHERE stop_id = ?`,
          [numericStopId]
        );
        await newFragConn.execute(
          `INSERT INTO railway_services (stop_id, service_id, service_date, service_type, station_code)
           VALUES (?, ?, ?, ?, ?)`,
          [numericStopId, nextServiceId, nextDate, nextType, nextStation]
        );

        onEvent({
          txId,
          originNode: origin,
          targetNode: newFragment,
          phase: "REPLICATE",
          detail: `Migrated stop_id=${numericStopId} from ${oldFragment} → ${newFragment} and updated Hera.`,
          rowSnapshot: finalRow,
        });
      }
    } else if (op === "DELETE") {
      if (!existingOnHera) {
        onEvent({
          txId,
          originNode: origin,
          targetNode: "Hera",
          phase: "NOOP",
          detail: `Record stop_id=${numericStopId} already deleted by an earlier transaction.`,
        });
        await heraConn.query("COMMIT");
        return {
          txId,
          operation: "DELETE",
          originNode: origin,
          targetNode: "Hera",
          routedVia: null,
          isolationLevel: level,
          status: "COMMITTED",
          alreadyDeleted: true,
          lockWaitMs,
          durationMs: Math.round(performance.now() - startedAt),
          finalRow: null,
          replicatedTo: [],
          error: null,
        };
      }

      targetFragment = getFragmentForDate(existingOnHera.service_date);
      fragConn = await openTxConnection(targetFragment, level);
      await selectStopOnConn(fragConn, numericStopId, true);

      const primaryNode = origin === targetFragment ? targetFragment : "Hera";
      const replicaNode = primaryNode === "Hera" ? targetFragment : "Hera";
      replicatedTo = [replicaNode];

      for (const node of [primaryNode, replicaNode]) {
        const c = node === "Hera" ? heraConn : fragConn;
        await c.execute(`DELETE FROM railway_services WHERE stop_id = ?`, [
          numericStopId,
        ]);
      }

      finalRow = null;
      onEvent({
        txId,
        originNode: origin,
        targetNode: replicaNode,
        phase: "REPLICATE",
        detail: `Deleted on ${primaryNode} and replicated DELETE to ${replicaNode}.`,
        rowSnapshot: null,
      });
    }

    // Optional hold before COMMIT to keep locks & uncommitted writes overlapping
    const clampedHold = clampHoldMs(holdMs);
    if (clampedHold > 0) {
      onEvent({
        txId,
        originNode: origin,
        targetNode: origin,
        phase: "HOLD",
        detail: `Holding uncommitted lock for ${clampedHold}ms...`,
      });
      await delay(clampedHold);
    }

    const changes = [{ target: targetFragment, connection: fragConn, row: finalRow }];
    if (newFragConn) {
      changes[0].connection = newFragConn;
      changes.push({ target: getFragmentForDate(existingOnHera.service_date), connection: fragConn, row: null });
    }
    await commitReplicatedWrite(heraConn, numericStopId, changes, commit);

    const totalMs = Math.round(performance.now() - startedAt);
    onEvent({
      txId,
      originNode: origin,
      targetNode: targetFragment || "Hera",
      phase: "COMMIT",
      detail: `Committed on ${["Hera", ...changes.map(({ target }) => target)].join(", ")} in ${totalMs}ms.`,
      rowSnapshot: finalRow,
    });

    return {
      txId,
      operation: op,
      originNode: origin,
      targetNode: targetFragment || "Hera",
      routedVia:
        origin !== "Hera" && targetFragment && origin !== targetFragment
          ? `${origin} → ${targetFragment} (Location Transparency)`
          : null,
      isolationLevel: level,
      status: "COMMITTED",
      lockWaitMs,
      durationMs: totalMs,
      finalRow,
      replicatedTo,
      error: null,
    };
  } catch (err) {
    await safeRollbackAndRelease(newFragConn);
    newFragConn = null;
    await safeRollbackAndRelease(fragConn);
    fragConn = null;
    await safeRollbackAndRelease(heraConn, lockKey);
    heraConn = null;
    const status = await outcomeAfterCommitError(commit, "Hera");

    onEvent({
      txId,
      originNode: origin,
      targetNode: "Hera",
      phase: status === "ROLLED_BACK" ? "ROLLBACK" : status,
      detail: status === "REPLICATION_PENDING" ? "Committed on Hera. Replica catch-up is pending." : err.message,
    });

    return {
      txId,
      operation: op,
      originNode: origin,
      targetNode: targetFragment || "Hera",
      routedVia: null,
      isolationLevel: level,
      status,
      lockWaitMs,
      durationMs: Math.round(performance.now() - startedAt),
      finalRow: status === "REPLICATION_PENDING" ? finalRow : null,
      replicatedTo: [],
      error: err.message,
      ...(commit?.attempted && { operationId: commit.operationId }),
    };
  } finally {
    await releaseHeraAdvisoryLock(heraConn, lockKey);
    if (newFragConn) newFragConn.release();
    if (fragConn) fragConn.release();
    if (heraConn) heraConn.release();
  }
}

/**
 * Restores a stop_id back to a captured snapshot across Hera and its fragment(s).
 */
export async function restoreStopSnapshot(stopId, snapshotRow) {
  await withRecoveryState(async (state, coordinator) => {
    if (state.phase !== "HEALTHY") {
      throw new RecoveryError(503, "Restore the test fixture after recovery is complete.");
    }
    const lockKey = coordinator ? await acquireHeraAdvisoryLock(coordinator, stopId) : null;
    try {
      if (coordinator && await hasPendingWrites(nodePools.Hera, stopId)) {
        throw new RecoveryError(503, "Replay the pending writes before restoring this record.");
      }
      await restoreReplicas(stopId, snapshotRow, Boolean(coordinator));
    } finally {
      await releaseHeraAdvisoryLock(coordinator, lockKey);
    }
  });
  return inspectAndVerifyStop(stopId);
}

async function restoreReplicas(stopId, snapshotRow, journaled) {
  const numericStopId = Number(stopId);
  if (!Number.isSafeInteger(numericStopId) || numericStopId <= 0) {
    throw new RecoveryError(400, "A valid positive safe integer stop ID is required.");
  }
  if (snapshotRow && Number(snapshotRow.stop_id) !== numericStopId) {
    throw new RecoveryError(400, "The snapshot must belong to the selected stop ID.");
  }
  if (snapshotRow && (!Number.isSafeInteger(Number(snapshotRow.service_id)) || Number(snapshotRow.service_id) <= 0)) {
    throw new RecoveryError(400, "The snapshot must have a positive safe integer service ID.");
  }
  let heraConn = null;
  let artConn = null;
  let athConn = null;
  let lockKey = null;

  try {
    heraConn = await openTxConnection("Hera", "REPEATABLE READ");
    if (!journaled) lockKey = await acquireHeraAdvisoryLock(heraConn, numericStopId);
    artConn = await openTxConnection("Artemis", "REPEATABLE READ");
    athConn = await openTxConnection("Athena", "REPEATABLE READ");

    for (const c of [heraConn, artConn, athConn]) {
      await c.execute("DELETE FROM railway_services WHERE stop_id = ?", [
        numericStopId,
      ]);
    }

    const clean = cleanServiceRow(snapshotRow);
    const fragment = clean ? getFragmentForDate(clean.service_date) : null;
    if (clean) {
      const fragConn = fragment === "Artemis" ? artConn : athConn;

      for (const c of [heraConn, fragConn]) {
        await c.execute(
          `INSERT INTO railway_services (stop_id, service_id, service_date, service_type, station_code)
           VALUES (?, ?, ?, ?, ?)`,
          [
            clean.stop_id,
            clean.service_id,
            clean.service_date,
            clean.service_type,
            clean.station_code,
          ]
        );
      }
    }

    const changes = [
      { target: "Artemis", connection: artConn, row: fragment === "Artemis" ? clean : null },
      { target: "Athena", connection: athConn, row: fragment === "Athena" ? clean : null },
    ];
    await commitReplicatedWrite(heraConn, numericStopId, changes, journaled ? { operationId: randomUUID() } : null);
  } catch (err) {
    await safeRollbackAndRelease(artConn);
    artConn = null;
    await safeRollbackAndRelease(athConn);
    athConn = null;
    await safeRollbackAndRelease(heraConn, lockKey);
    heraConn = null;
    throw err;
  } finally {
    await releaseHeraAdvisoryLock(heraConn, lockKey);
    if (artConn) artConn.release();
    if (athConn) athConn.release();
    if (heraConn) heraConn.release();
  }
}
