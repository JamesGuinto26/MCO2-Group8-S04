import { nodePools, NODE_NAMES } from "../db.js";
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
      `SET SESSION TRANSACTION ISOLATION LEVEL ${isolationLevel}`
    );
    await conn.query(
      `SET SESSION innodb_lock_wait_timeout = ${LOCK_TIMEOUT_SECONDS}`
    );
    await conn.query("START TRANSACTION");
    return conn;
  } catch (err) {
    conn.release();
    throw err;
  }
}

async function safeRollbackAndRelease(conn) {
  if (!conn) return;
  try {
    await conn.query("ROLLBACK");
  } catch {
    // Ignore rollback errors on closed connections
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
    // Connection may already be closed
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
  const numericStopId = Number(stopId);
  const queries = await Promise.all(
    NODE_NAMES.map(async (node) => {
      try {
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
export async function runReadTransaction({
  txId = "Tx-Read",
  originNode = "Hera",
  stopId,
  isolationLevel = "REPEATABLE READ",
  secondReadDelayMs = 0,
  onEvent = () => {},
}) {
  const origin = normalizeNode(originNode);
  const level = normalizeIsolationLevel(isolationLevel);
  if (!origin) throw new Error(`Invalid originNode: ${originNode}`);
  if (!level) throw new Error(`Invalid isolationLevel: ${isolationLevel}`);

  const location = await locateStopAcrossNodes(stopId);
  let targetNode = origin;
  let routedVia = null;

  if (origin !== "Hera") {
    if (location.exists && location.fragment && location.fragment !== origin) {
      // Location transparency: origin fragment does not store this date range
      targetNode = location.fragment;
      routedVia = `${origin} → ${targetNode} (Location Transparency)`;
    } else if (!location.exists) {
      targetNode = "Hera";
      routedVia = `${origin} → Hera (Central Lookup)`;
    }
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

/**
 * Executes a transactional WRITE (INSERT, UPDATE, or DELETE) using
 * Eager Update-Anywhere + Hera-First Canonical Strict 2PL and bidirectional replication.
 */
export async function runWriteTransaction({
  txId = "Tx-Write",
  originNode = "Hera",
  operation = "UPDATE",
  stopId,
  payload = {},
  isolationLevel = "REPEATABLE READ",
  holdMs = 0,
  onEvent = () => {},
}) {
  const origin = normalizeNode(originNode);
  const level = normalizeIsolationLevel(isolationLevel);
  const op = String(operation).toUpperCase();
  const numericStopId = Number(stopId);

  if (!origin) throw new Error(`Invalid originNode: ${originNode}`);
  if (!level) throw new Error(`Invalid isolationLevel: ${isolationLevel}`);
  if (!["INSERT", "UPDATE", "DELETE"].includes(op)) {
    throw new Error(`Unsupported write operation: ${operation}`);
  }
  if (!Number.isInteger(numericStopId) || numericStopId <= 0) {
    throw new Error(`Invalid stop_id: ${stopId}`);
  }

  let heraConn = null;
  let fragConn = null;
  let newFragConn = null;
  let lockKey = null;
  const startedAt = performance.now();
  let lockWaitMs = 0;
  let replicatedTo = [];
  let targetFragment = null;
  let finalRow = null;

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
    lockKey = await acquireHeraAdvisoryLock(heraConn, numericStopId);
    const existingOnHera = await selectStopOnConn(heraConn, numericStopId, true);
    lockWaitMs = Math.round(performance.now() - lockStart);

    onEvent({
      txId,
      originNode: origin,
      targetNode: "Hera",
      phase: "LOCK_ACQUIRED",
      detail: `Acquired Hera coordinator X-lock in ${lockWaitMs}ms.`,
    });

    if (op === "INSERT") {
      if (existingOnHera) {
        throw new Error(`Record stop_id=${numericStopId} already exists.`);
      }
      const { service_id, service_date, service_type, station_code } = payload;
      if (!Number.isInteger(Number(service_id)) || Number(service_id) <= 0) {
        throw new Error("service_id must be a positive integer.");
      }
      if (!validateServiceDate(service_date)) {
        throw new Error("service_date must be a valid date in 2023 (YYYY-MM-DD).");
      }

      targetFragment = getFragmentForDate(service_date);
      fragConn = await openTxConnection(targetFragment, level);

      const newRow = {
        stop_id: numericStopId,
        service_id: Number(service_id),
        service_date,
        service_type: service_type ?? "Express",
        station_code: station_code ?? "CEN",
      };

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
      if (!existingOnHera) {
        throw new Error(`Record stop_id=${numericStopId} not found.`);
      }

      const nextServiceId =
        payload.service_id !== undefined
          ? Number(payload.service_id)
          : existingOnHera.service_id;
      const nextDate = payload.service_date || existingOnHera.service_date;
      if (!validateServiceDate(nextDate)) {
        throw new Error("service_date must be a valid date in 2023 (YYYY-MM-DD).");
      }
      const nextType =
        payload.service_type !== undefined
          ? payload.service_type
          : existingOnHera.service_type;
      const nextStation =
        payload.station_code !== undefined
          ? payload.station_code
          : existingOnHera.station_code;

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

        finalRow = {
          stop_id: numericStopId,
          service_id: nextServiceId,
          service_date: nextDate,
          service_type: nextType,
          station_code: nextStation,
        };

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

        finalRow = {
          stop_id: numericStopId,
          service_id: nextServiceId,
          service_date: nextDate,
          service_type: nextType,
          station_code: nextStation,
        };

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

    // Commit fragments first, then Hera (releasing Hera X-lock last)
    if (newFragConn) await newFragConn.query("COMMIT");
    if (fragConn) await fragConn.query("COMMIT");
    await heraConn.query("COMMIT");

    const totalMs = Math.round(performance.now() - startedAt);
    onEvent({
      txId,
      originNode: origin,
      targetNode: targetFragment || "Hera",
      phase: "COMMIT",
      detail: `Committed atomically across Hera and ${targetFragment || "fragment"} in ${totalMs}ms.`,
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
    await safeRollbackAndRelease(heraConn);
    heraConn = null;

    onEvent({
      txId,
      originNode: origin,
      targetNode: "Hera",
      phase: "ROLLBACK",
      detail: `Rolled back ${op}: ${err.message}`,
    });

    return {
      txId,
      operation: op,
      originNode: origin,
      targetNode: targetFragment || "Hera",
      routedVia: null,
      isolationLevel: level,
      status: "ROLLED_BACK",
      lockWaitMs,
      durationMs: Math.round(performance.now() - startedAt),
      finalRow: null,
      replicatedTo: [],
      error: err.message,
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
  const numericStopId = Number(stopId);
  let heraConn = null;
  let artConn = null;
  let athConn = null;
  let lockKey = null;

  try {
    heraConn = await openTxConnection("Hera", "REPEATABLE READ");
    lockKey = await acquireHeraAdvisoryLock(heraConn, numericStopId);
    artConn = await openTxConnection("Artemis", "REPEATABLE READ");
    athConn = await openTxConnection("Athena", "REPEATABLE READ");

    for (const c of [heraConn, artConn, athConn]) {
      await c.execute("DELETE FROM railway_services WHERE stop_id = ?", [
        numericStopId,
      ]);
    }

    if (snapshotRow) {
      const clean = cleanServiceRow(snapshotRow);
      const frag = getFragmentForDate(clean.service_date);
      const fragConn = frag === "Artemis" ? artConn : athConn;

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

    await artConn.query("COMMIT");
    await athConn.query("COMMIT");
    await heraConn.query("COMMIT");

    return await inspectAndVerifyStop(numericStopId);
  } catch (err) {
    await safeRollbackAndRelease(artConn);
    artConn = null;
    await safeRollbackAndRelease(athConn);
    athConn = null;
    await safeRollbackAndRelease(heraConn);
    heraConn = null;
    throw err;
  } finally {
    await releaseHeraAdvisoryLock(heraConn, lockKey);
    if (artConn) artConn.release();
    if (athConn) athConn.release();
    if (heraConn) heraConn.release();
  }
}
