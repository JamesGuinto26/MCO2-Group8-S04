import express from "express";
import { nodePools } from "../db.js";
import { withRecoveryReadState } from "../lib/recovery.js";
import {
  DEFAULT_ISOLATION_LEVEL,
  normalizeIsolationLevel,
  normalizeNode,
  validateServiceDate,
} from "../lib/routing.js";
import {
  inspectAndVerifyStop,
  runReadTransaction,
  runWriteTransaction,
} from "../lib/transactionManager.js";

const router = express.Router();

function writeStatus(outcome, committedStatus) {
  if (outcome.status === "COMMITTED") return committedStatus;
  if (outcome.status === "REPLICATION_PENDING") return 202;
  if (outcome.status === "COMMIT_UNKNOWN") return 503;
  return 409;
}

function writeMessage(outcome, committedMessage) {
  if (outcome.status === "COMMITTED") return committedMessage;
  if (outcome.status === "REPLICATION_PENDING") return "The write committed locally. Replication is pending.";
  if (outcome.status === "COMMIT_UNKNOWN") return "The commit could not be confirmed. Inspect recovery status before retrying.";
  return outcome.error;
}

// GET /api/services — Sharded date-range query (Part 1)
router.get("/", async (req, res) => {
  try {
    const { startDate, endDate } = req.query;

    if (!startDate || !endDate) {
      return res.status(400).json({
        success: false,
        message: "Please provide startDate and endDate.",
      });
    }

    if (!validateServiceDate(startDate) || !validateServiceDate(endDate) || startDate > endDate) {
      return res.status(400).json({
        success: false,
        message:
          "Dates must be valid dates within 2023, with startDate before or equal to endDate.",
      });
    }

    const page = Math.max(1, parseInt(req.query.page, 10) || 1);
    const limit = Math.min(1000, Math.max(1, parseInt(req.query.limit, 10) || 100));
    const offset = (page - 1) * limit;

    const fetchFromShard = async (db, start, end) => {
      const [rows] = await db.execute(
        `SELECT
          stop_id,
          service_id,
          service_date,
          service_type,
          TRIM(TRAILING '\r' FROM station_code) AS station_code
        FROM railway_services
        WHERE service_date BETWEEN ? AND ?
        ORDER BY service_date, stop_id
        LIMIT ?`,
        [start, end, offset + limit]
      );
      return rows;
    };

    const countFromShard = async (db, start, end) => {
      const [[result]] = await db.execute(
        `SELECT COUNT(*) AS total
         FROM railway_services
         WHERE service_date BETWEEN ? AND ?`,
        [start, end]
      );
      return Number(result.total);
    };

    const { results, totalCount, shardsUsed } = await withRecoveryReadState(async ({ offlineNode, preferHera }) => {
      const ranges = [];
      const fullYear = startDate === "2023-01-01" && endDate === "2023-12-31";
      if (offlineNode !== "Hera" && (fullYear || preferHera)) {
        ranges.push(["Hera", startDate, endDate]);
      } else {
        const firstHalfStart = startDate;
        const firstHalfEnd = endDate < "2023-06-30" ? endDate : "2023-06-30";
        const secondHalfStart = startDate > "2023-07-01" ? startDate : "2023-07-01";
        const secondHalfEnd = endDate;

        if (firstHalfStart <= firstHalfEnd) {
          ranges.push([offlineNode === "Artemis" ? "Hera" : "Artemis", firstHalfStart, firstHalfEnd]);
        }
        if (secondHalfStart <= secondHalfEnd) {
          ranges.push([offlineNode === "Athena" ? "Hera" : "Athena", secondHalfStart, secondHalfEnd]);
        }
      }

      const responses = await Promise.all(ranges.map(([node, start, end]) => Promise.all([
        fetchFromShard(nodePools[node], start, end), countFromShard(nodePools[node], start, end),
      ])));
      return {
        results: responses.flatMap(([rows]) => rows),
        totalCount: responses.reduce((sum, [, count]) => sum + count, 0),
        shardsUsed: ranges.map(([node]) => node),
      };
    });

    results.sort((a, b) => {
      const dateComparison = a.service_date.localeCompare(b.service_date);
      return dateComparison || Number(a.stop_id) - Number(b.stop_id);
    });

    const paginatedResults = results.slice(offset, offset + limit);

    res.json({
      success: true,
      sharding: {
        shardsUsed,
        startDate,
        endDate,
      },
      pagination: {
        page,
        limit,
        totalRecords: totalCount,
        totalPages: Math.ceil(totalCount / limit),
      },
      data: paginatedResults,
    });
  } catch (error) {
    console.error("Distributed query error:", error);
    res.status(error.statusCode || 500).json({
      success: false,
      message: "Failed to retrieve railway services.",
      error: error.message,
    });
  }
});

// GET /api/services/:stopId — Transactional read with location transparency
router.get("/:stopId", async (req, res) => {
  try {
    const stopId = Number(req.params.stopId);
    if (!Number.isSafeInteger(stopId) || stopId <= 0) {
      return res.status(400).json({ success: false, message: "Invalid stop_id." });
    }

    const originNode = normalizeNode(req.query.originNode || "Hera");
    const isolationLevel = normalizeIsolationLevel(
      req.query.isolationLevel || DEFAULT_ISOLATION_LEVEL
    );
    if (!originNode || !isolationLevel) {
      return res.status(400).json({
        success: false,
        message: "Invalid originNode or isolationLevel.",
      });
    }

    const events = [];
    const outcome = await runReadTransaction({
      txId: "Manual-Read",
      originNode,
      stopId,
      isolationLevel,
      onEvent: (e) => events.push(e),
    });

    const verification = await inspectAndVerifyStop(stopId);

    res.status(outcome.status === "COMMITTED" ? 200 : 500).json({
      success: outcome.status === "COMMITTED",
      transaction: outcome,
      events,
      verification,
    });
  } catch (error) {
    res.status(error.statusCode || 500).json({
      success: false,
      message: "Transactional read failed.",
      error: error.message,
    });
  }
});

// POST /api/services — Transactional INSERT + bidirectional replication
router.post("/", async (req, res) => {
  try {
    const {
      stop_id,
      service_id,
      service_date,
      service_type,
      station_code,
      originNode = "Hera",
      isolationLevel = DEFAULT_ISOLATION_LEVEL,
      holdMs = 0,
    } = req.body;

    const events = [];
    const outcome = await runWriteTransaction({
      txId: "Manual-Insert",
      originNode,
      operation: "INSERT",
      stopId: stop_id,
      payload: { service_id, service_date, service_type, station_code },
      isolationLevel,
      holdMs,
      onEvent: (e) => events.push(e),
    });

    const verification = await inspectAndVerifyStop(stop_id);

    const httpStatus = writeStatus(outcome, 201);
    res.status(httpStatus).json({
      success: httpStatus < 300,
      message: writeMessage(outcome, `Inserted stop_id=${stop_id} via ${outcome.originNode} and replicated.`),
      transaction: outcome,
      events,
      verification,
    });
  } catch (error) {
    res.status(error.statusCode || 400).json({
      success: false,
      message: error.message,
    });
  }
});

// PUT /api/services/:stopId — Transactional UPDATE + bidirectional replication
router.put("/:stopId", async (req, res) => {
  try {
    const stopId = Number(req.params.stopId);
    const {
      service_id,
      service_date,
      service_type,
      station_code,
      originNode = "Hera",
      isolationLevel = DEFAULT_ISOLATION_LEVEL,
      holdMs = 0,
    } = req.body;

    const events = [];
    const outcome = await runWriteTransaction({
      txId: "Manual-Update",
      originNode,
      operation: "UPDATE",
      stopId,
      payload: { service_id, service_date, service_type, station_code },
      isolationLevel,
      holdMs,
      onEvent: (e) => events.push(e),
    });

    const verification = await inspectAndVerifyStop(stopId);

    const httpStatus = writeStatus(outcome, 200);
    res.status(httpStatus).json({
      success: httpStatus < 300,
      message: writeMessage(outcome, `Updated stop_id=${stopId} via ${outcome.originNode} and replicated.`),
      transaction: outcome,
      events,
      verification,
    });
  } catch (error) {
    res.status(error.statusCode || 400).json({
      success: false,
      message: error.message,
    });
  }
});

// DELETE /api/services/:stopId — Transactional DELETE + bidirectional replication
router.delete("/:stopId", async (req, res) => {
  try {
    const stopId = Number(req.params.stopId);
    const originNode = req.body?.originNode || req.query.originNode || "Hera";
    const isolationLevel =
      req.body?.isolationLevel || req.query.isolationLevel || DEFAULT_ISOLATION_LEVEL;
    const holdMs = req.body?.holdMs || req.query.holdMs || 0;

    const events = [];
    const outcome = await runWriteTransaction({
      txId: "Manual-Delete",
      originNode,
      operation: "DELETE",
      stopId,
      isolationLevel,
      holdMs,
      onEvent: (e) => events.push(e),
    });

    const verification = await inspectAndVerifyStop(stopId);

    const httpStatus = writeStatus(outcome, 200);
    res.status(httpStatus).json({
      success: httpStatus < 300,
      message: writeMessage(outcome, `Deleted stop_id=${stopId} via ${outcome.originNode} and replicated.`),
      transaction: outcome,
      events,
      verification,
    });
  } catch (error) {
    res.status(error.statusCode || 400).json({
      success: false,
      message: error.message,
    });
  }
});

export default router;
