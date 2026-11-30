import express from "express";
import { nodePools } from "../db.js";
import { withRecoveryReadState } from "../lib/recovery.js";
import { cleanServiceRow } from "../lib/routing.js";
import { runConcurrencySimulation } from "../lib/simulator.js";
import {
  inspectAndVerifyStop,
  restoreStopSnapshot,
} from "../lib/transactionManager.js";

const router = express.Router();

// GET /api/concurrency/samples — Fetch sample H1 and H2 records for testing
router.get("/samples", async (req, res) => {
  try {
    const [[h1Rows], [h2Rows]] = await withRecoveryReadState(({ offlineNode, preferHera }) => {
      const fragments = [["Artemis", "2023-01-01", "2023-06-30"], ["Athena", "2023-07-01", "2023-12-31"]];
      return Promise.all(fragments.map(([fragment, start, end]) => {
        const node = preferHera || fragment === offlineNode ? "Hera" : fragment;
        return nodePools[node].execute(
          `SELECT stop_id, service_id, service_date, service_type, station_code
           FROM railway_services WHERE service_date BETWEEN ? AND ? ORDER BY service_date, stop_id LIMIT 3`,
          [start, end]
        );
      }));
    });

    res.json({
      success: true,
      samples: {
        h1: h1Rows.map(cleanServiceRow),
        h2: h2Rows.map(cleanServiceRow),
      },
    });
  } catch (error) {
    res.status(500).json({
      success: false,
      message: "Failed to fetch sample records.",
      error: error.message,
    });
  }
});

// GET /api/concurrency/inspect/:stopId — Live 3-node replica inspection
router.get("/inspect/:stopId", async (req, res) => {
  try {
    const stopId = Number(req.params.stopId);
    if (!Number.isSafeInteger(stopId) || stopId <= 0) {
      return res.status(400).json({
        success: false,
        message: "A valid positive integer stopId is required.",
      });
    }

    const inspection = await inspectAndVerifyStop(stopId);
    res.json({
      success: true,
      ...inspection,
    });
  } catch (error) {
    res.status(500).json({
      success: false,
      message: "Failed to inspect replicas.",
      error: error.message,
    });
  }
});

// POST /api/concurrency/simulate — Execute multi-node concurrency simulation
router.post("/simulate", async (req, res) => {
  try {
    const result = await runConcurrencySimulation(req.body);
    res.json(result);
  } catch (error) {
    res.status(error.statusCode || 400).json({
      success: false,
      message: error.message,
    });
  }
});

// POST /api/concurrency/restore — Restore a stop_id back to its pre-test snapshot
router.post("/restore", async (req, res) => {
  try {
    const { stopId, snapshot } = req.body;
    const numericStopId = Number(stopId);
    if (!Number.isSafeInteger(numericStopId) || numericStopId <= 0) {
      return res.status(400).json({
        success: false,
        message: "A valid positive integer stopId is required.",
      });
    }

    const verification = await restoreStopSnapshot(numericStopId, snapshot || null);
    res.json({
      success: true,
      message: `Restored stop_id=${numericStopId} across all nodes.`,
      verification,
    });
  } catch (error) {
    res.status(error.statusCode || 500).json({
      success: false,
      message: "Failed to restore record.",
      error: error.message,
    });
  }
});

export default router;
