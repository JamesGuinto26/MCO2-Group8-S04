import express from "express";
import {
  RECOVERY_ENABLED,
  RecoveryError,
  canOperateRecovery,
  getRecoveryStatus,
  replayRecoveryWrites,
  switchToSurvivingNodes,
} from "../lib/recovery.js";

const router = express.Router();

function requireOperator(req, res, next) {
  if (!RECOVERY_ENABLED) {
    return res.status(503).json({ success: false, message: "Recovery is disabled on this deployment." });
  }
  const authorization = req.get("Authorization") ?? "";
  const token = authorization.startsWith("Bearer ") ? authorization.slice(7) : null;
  if (!canOperateRecovery(token)) {
    return res.status(401).json({ success: false, message: "A valid recovery operator token is required." });
  }
  next();
}

function sendRecoveryResult(run) {
  return async (req, res) => {
    try {
      res.json({ success: true, ...await run(req.body) });
    } catch (error) {
      const status = error.statusCode || 503;
      if (!error.statusCode) console.error("Recovery error:", error.message);
      res.status(status).json({
        success: false,
        message: error.statusCode ? error.message : "Recovery is unavailable. Check the recovery tables and database connections.",
      });
    }
  };
}

router.get("/status", sendRecoveryResult(getRecoveryStatus));

router.post("/switchover", requireOperator, sendRecoveryResult((body) => {
  return switchToSurvivingNodes(body?.offlineNode);
}));

router.post("/replay", requireOperator, sendRecoveryResult((body) => {
  const limit = body?.limit === undefined ? 100 : Number(body.limit);
  if (!Number.isInteger(limit) || limit < 1 || limit > 100) {
    throw new RecoveryError(400, "Replay limit must be an integer from 1 to 100.");
  }
  return replayRecoveryWrites(limit);
}));

export default router;
