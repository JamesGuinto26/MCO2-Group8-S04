import { createHash, timingSafeEqual } from "node:crypto";
import { nodePools, NODE_NAMES, recoveryControlDB } from "../db.js";
import { DB_PROBE_TIMEOUT_MS, retryTransientRead } from "./databasePool.js";
import { cleanServiceRow, rowsEqual } from "./routing.js";

const demoToken = process.env.RECOVERY_DEMO_TOKEN;
export const RECOVERY_ENABLED = Boolean(demoToken);
const HEALTHY = { phase: "HEALTHY", offlineNode: null };
const REPLAY_LOCK = "railway_recovery_replay";

export class RecoveryError extends Error {
  constructor(statusCode, message) {
    super(message);
    this.statusCode = statusCode;
  }
}

export function canOperateRecovery(token) {
  if (!demoToken || !token) return false;
  const digest = (value) => createHash("sha256").update(value).digest();
  return timingSafeEqual(digest(token), digest(demoToken));
}

async function openRecoveryState(exclusive) {
  const timeoutMs = exclusive ? undefined : DB_PROBE_TIMEOUT_MS;
  const connection = await recoveryControlDB.getConnection(timeoutMs);
  try {
    await connection.beginTransaction(timeoutMs);
    const lock = exclusive ? "FOR UPDATE" : "FOR SHARE";
    const [[state]] = await connection.query(
      `SELECT phase, offline_node AS offlineNode FROM recovery_control WHERE id = 1 ${lock}`,
      [], timeoutMs
    );
    if (!state) throw new RecoveryError(503, "Initialize the recovery tables before enabling recovery.");
    return { connection, state };
  } catch (error) {
    connection.destroy();
    throw error;
  }
}

export async function withRecoveryState(run, exclusive = false) {
  if (!RECOVERY_ENABLED) return run(HEALTHY);
  // Only retry obtaining the lock and reading state. The callback can commit writes.
  const { connection, state } = await retryTransientRead(() => openRecoveryState(exclusive));
  try {
    const result = await run(state, connection);
    if (exclusive) {
      await connection.commit();
    } else {
      try {
        await connection.rollback(DB_PROBE_TIMEOUT_MS);
      } catch {
        connection.destroy();
      }
    }
    return result;
  } catch (error) {
    try {
      await connection.rollback(DB_PROBE_TIMEOUT_MS);
    } catch {
      connection.destroy();
    }
    throw error;
  } finally {
    connection.release();
  }
}

function journalSources(state) {
  return state.offlineNode === "Hera" ? ["Artemis", "Athena"] : ["Hera"];
}

export async function hasPendingWrites(connection, stopId) {
  const forStop = stopId === undefined ? "" : "AND stop_id = ?";
  const [[row]] = await connection.execute(
    `SELECT 1 AS pending FROM recovery_journal WHERE applied_at IS NULL ${forStop} LIMIT 1`,
    stopId === undefined ? [] : [stopId]
  );
  return Boolean(row);
}

export async function withRecoveryReadState(run) {
  return withRecoveryState(async (state) => {
    const preferHera = RECOVERY_ENABLED && state.offlineNode !== "Hera" &&
      ((!state.offlineNode && state.phase === "REPLAYING") || await hasPendingWrites(nodePools.Hera));
    return run({ ...state, preferHera });
  });
}

export async function recordRecoveryWrite(connection, operationId, stopId, changes) {
  for (const { target, row } of changes) {
    await connection.execute(
      `INSERT INTO recovery_journal (operation_id, stop_id, target_node, row_data)
       VALUES (?, ?, ?, ?)`,
      [operationId, stopId, target, row ? JSON.stringify(row) : null]
    );
  }
}

export async function trackReplicaCommit(connection, operationId) {
  await connection.execute("INSERT INTO recovery_applied (operation_id) VALUES (?)", [operationId]);
}

export async function confirmReplicaCommit(connection, operationId, target) {
  await connection.execute(
    `UPDATE recovery_journal SET applied_at = CURRENT_TIMESTAMP(6)
     WHERE operation_id = ? AND target_node = ? AND applied_at IS NULL`,
    [operationId, target]
  );
}

export async function checkJournalCommit(node, operationId) {
  const [[entry]] = await nodePools[node].execute(
    "SELECT 1 AS committed FROM recovery_journal WHERE operation_id = ? LIMIT 1", [operationId]
  );
  return Boolean(entry);
}

async function pendingEntries(state, limit) {
  const forTarget = state.offlineNode ? "AND target_node = ?" : "";
  const groups = await Promise.all(journalSources(state).map(async (sourceNode) => {
    const [entries] = await retryTransientRead(() => nodePools[sourceNode].execute(
      `SELECT operation_id AS operationId, stop_id AS stopId, target_node AS targetNode, row_data AS rowData
       FROM recovery_journal WHERE applied_at IS NULL ${forTarget} ORDER BY sequence_id LIMIT ?`,
      state.offlineNode ? [state.offlineNode, limit] : [limit], DB_PROBE_TIMEOUT_MS
    ));
    return entries.map((entry) => ({ ...entry, sourceNode }));
  }));
  return groups.flat().slice(0, limit);
}

async function applyEntry(entry) {
  const row = typeof entry.rowData === "string" ? JSON.parse(entry.rowData) : entry.rowData;
  const target = await nodePools[entry.targetNode].getConnection();
  try {
    await target.beginTransaction();
    const [[applied]] = await target.execute(
      "SELECT operation_id FROM recovery_applied WHERE operation_id = ?", [entry.operationId]
    );
    if (!applied) {
      if (row) {
        await target.execute(
          `INSERT INTO railway_services (stop_id, service_id, service_date, service_type, station_code)
           VALUES (?, ?, ?, ?, ?) AS incoming ON DUPLICATE KEY UPDATE
           service_id = incoming.service_id, service_date = incoming.service_date,
           service_type = incoming.service_type, station_code = incoming.station_code`,
          [row.stop_id, row.service_id, row.service_date, row.service_type, row.station_code]
        );
      } else {
        await target.execute("DELETE FROM railway_services WHERE stop_id = ?", [entry.stopId]);
      }
      await trackReplicaCommit(target, entry.operationId);
    }
    const [[saved]] = await target.execute(
      "SELECT stop_id, service_id, service_date, service_type, station_code FROM railway_services WHERE stop_id = ?",
      [entry.stopId]
    );
    if (!rowsEqual(cleanServiceRow(row), cleanServiceRow(saved))) {
      throw new RecoveryError(409, `Replica verification failed for stop_id=${entry.stopId} on ${entry.targetNode}.`);
    }
    await target.commit();
  } catch (error) {
    try {
      await target.rollback();
    } catch {
      target.destroy();
    }
    throw error;
  } finally {
    target.release();
  }
  await confirmReplicaCommit(nodePools[entry.sourceNode], entry.operationId, entry.targetNode);
}

export async function getRecoveryStatus() {
  return withRecoveryState(async (state) => {
    const sources = RECOVERY_ENABLED ? journalSources(state) : [];
    const [queuedCounts, pending] = await Promise.all([
      Promise.all(sources.map(async (source) => {
        const [[row]] = await retryTransientRead(() => nodePools[source].execute(
          `SELECT COUNT(*) AS count FROM recovery_journal WHERE applied_at IS NULL ${state.offlineNode ? "AND target_node = ?" : ""}`,
          state.offlineNode ? [state.offlineNode] : [], DB_PROBE_TIMEOUT_MS
        ));
        return Number(row.count);
      })),
      RECOVERY_ENABLED ? pendingEntries(state, 50) : [],
    ]);

    return {
      enabled: RECOVERY_ENABLED,
      ...state,
      nodes: Object.fromEntries(NODE_NAMES.map((node) => [node, node === state.offlineNode
        ? (state.phase === "REPLAYING" ? "RECOVERING" : "UNAVAILABLE")
        : "AVAILABLE"])),
      pendingCount: queuedCounts.reduce((total, count) => total + count, 0),
      pending: pending.map(({ rowData, ...entry }) => entry),
    };
  });
}

export async function switchToSurvivingNodes(offlineNode) {
  if (!NODE_NAMES.includes(offlineNode)) throw new RecoveryError(400, "Select a valid node.");
  await withRecoveryState(async (state, connection) => {
    if (state.phase !== "HEALTHY" || await hasPendingWrites(nodePools.Hera)) {
      throw new RecoveryError(409, "Complete the current recovery before starting another outage.");
    }
    await connection.execute(
      "UPDATE recovery_control SET phase = 'DEGRADED', offline_node = ? WHERE id = 1", [offlineNode]
    );
  }, true);
  return getRecoveryStatus();
}

export async function replayRecoveryWrites(limit = 100) {
  const coordinator = await recoveryControlDB.getConnection();
  let locked = false;
  try {
    const [[result]] = await coordinator.query("SELECT GET_LOCK(?, 0) AS acquired", [REPLAY_LOCK]);
    locked = Number(result.acquired) === 1;
    if (!locked) throw new RecoveryError(409, "Recovery replay is already running.");
    const state = await withRecoveryState(async (current, connection) => {
      await connection.query("UPDATE recovery_control SET phase = 'REPLAYING' WHERE id = 1");
      return current;
    }, true);

    const entries = await pendingEntries(state, limit);
    for (const entry of entries) await applyEntry(entry);

    if ((await pendingEntries(state, 1)).length === 0) {
      if (state.offlineNode) await nodePools[state.offlineNode].query("SELECT 1");
      await withRecoveryState(async (_, connection) => {
        await connection.query("UPDATE recovery_control SET phase = 'HEALTHY', offline_node = NULL WHERE id = 1");
      }, true);
    }
    return { ...await getRecoveryStatus(), verifiedWrites: entries.length };
  } finally {
    try {
      if (locked) await coordinator.query("DO RELEASE_LOCK(?)", [REPLAY_LOCK]);
    } catch {
      coordinator.destroy();
    } finally {
      coordinator.release();
    }
  }
}
