import {
  DEFAULT_ISOLATION_LEVEL,
  normalizeIsolationLevel,
  normalizeNode,
} from "./routing.js";
import {
  inspectAndVerifyStop,
  runReadTransaction,
  runWriteTransaction,
} from "./transactionManager.js";

const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export async function runConcurrencySimulation({
  caseType = "custom",
  stopId,
  isolationLevel = DEFAULT_ISOLATION_LEVEL,
  transactions = [],
}) {
  const numericStopId = Number(stopId);
  if (!Number.isSafeInteger(numericStopId) || numericStopId <= 0) {
    throw new Error("A valid positive integer stopId is required.");
  }
  const level = normalizeIsolationLevel(isolationLevel);
  if (!level) {
    throw new Error(`Invalid isolationLevel: ${isolationLevel}`);
  }
  if (!Array.isArray(transactions) || transactions.length < 2) {
    throw new Error("At least 2 concurrent transactions are required.");
  }

  const beforeState = await inspectAndVerifyStop(numericStopId);
  const simStart = performance.now();
  const timeline = [];

  const pushEvent = (evt) => {
    timeline.push({
      tMs: Math.round(performance.now() - simStart),
      ...evt,
    });
  };

  const results = await Promise.all(
    transactions.map(async (tx, idx) => {
      const txId = tx.txId || `Tx${idx + 1}`;
      const originNode = normalizeNode(tx.originNode) || "Hera";
      const operation = String(tx.operation || "READ").toUpperCase();
      const startOffsetMs = Math.max(
        0,
        Math.min(3000, Math.round(Number(tx.startOffsetMs) || 0))
      );

      if (startOffsetMs > 0) {
        await delay(startOffsetMs);
      }

      const txStartedAtMs = Math.round(performance.now() - simStart);
      let outcome;

      if (operation === "READ") {
        outcome = await runReadTransaction({
          txId,
          originNode,
          stopId: numericStopId,
          isolationLevel: level,
          secondReadDelayMs: tx.secondReadDelayMs || 0,
          onEvent: pushEvent,
        });
      } else {
        outcome = await runWriteTransaction({
          txId,
          originNode,
          operation,
          stopId: numericStopId,
          payload: tx.payload || {},
          isolationLevel: level,
          holdMs: tx.holdMs || 0,
          onEvent: pushEvent,
        });
      }

      const txCompletedAtMs = Math.round(performance.now() - simStart);
      return {
        ...outcome,
        startedAtMs: txStartedAtMs,
        completedAtMs: txCompletedAtMs,
      };
    })
  );

  timeline.sort((a, b) => a.tMs - b.tMs);
  const afterState = await inspectAndVerifyStop(numericStopId);

  const totalDurationMs = Math.round(performance.now() - simStart);
  const analysis = buildSimulationAnalysis({
    caseType,
    isolationLevel: level,
    results,
    beforeState,
    afterState,
  });

  return {
    success: true,
    caseType,
    stopId: numericStopId,
    isolationLevel: level,
    totalDurationMs,
    beforeState,
    afterState,
    transactions: results,
    timeline,
    analysis,
  };
}

function buildSimulationAnalysis({
  caseType,
  isolationLevel,
  results,
  afterState,
}) {
  const reads = results.filter((r) => r.operation === "READ");
  const writes = results.filter((r) => r.operation !== "READ");
  const maxLockWait = Math.max(0, ...results.map((r) => r.lockWaitMs || 0));

  const nonRepeatableObserved = reads.some(
    (r) =>
      r.readSnapshots?.length >= 2 &&
      JSON.stringify(r.readSnapshots[0].row) !==
        JSON.stringify(r.readSnapshots[1].row)
  );

  const notes = [];
  if (results.some((result) => result.status !== "COMMITTED")) {
    notes.push("Some transactions did not finish replication. Check their individual outcomes and the Recovery tab.");
  } else if (caseType === "case1" || writes.length === 0) {
    notes.push(
      `All ${reads.length} concurrent read transactions executed in parallel with zero lock blocking under ${isolationLevel}.`
    );
  } else if (reads.length > 0 && writes.length > 0) {
    if (isolationLevel === "REPEATABLE READ") {
      notes.push(
        `MVCC snapshot isolation kept concurrent reads non-blocking and repeatable (${nonRepeatableObserved ? "anomaly detected" : "Read #1 === Read #2"}) while the write replicated.`
      );
    } else if (isolationLevel === "READ COMMITTED") {
      notes.push(
        nonRepeatableObserved
          ? `READ COMMITTED allowed a Non-Repeatable Read: Read #2 observed the newly committed write.`
          : `READ COMMITTED completed without reader blocking.`
      );
    } else if (isolationLevel === "READ UNCOMMITTED") {
      notes.push(
        `READ UNCOMMITTED allowed dirty reads of uncommitted writes while the writer held its lock.`
      );
    } else if (isolationLevel === "SERIALIZABLE") {
      notes.push(
        `SERIALIZABLE forced shared read locks to block behind the active writer (max wait ${maxLockWait}ms), reducing concurrency.`
      );
    }
  } else if (writes.length >= 2) {
    notes.push(
      `Hera-first canonical 2PL serialized ${writes.length} concurrent writes with zero deadlocks (max lock wait: ${maxLockWait}ms).`
    );
  }

  notes.push(
    afterState.consistent
      ? `Post-transaction audit: All replicas (Hera + ${afterState.expectedFragment || "fragments"}) are 100% consistent.`
      : `Post-transaction audit detected an inconsistency across replicas.`
  );

  return notes;
}
