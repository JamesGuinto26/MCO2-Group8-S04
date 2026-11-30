import express from "express";
import cors from "cors";
import dotenv from "dotenv";

import { checkAllNodesHealth, CURRENT_NODE } from "./db.js";
import { DEFAULT_ISOLATION_LEVEL } from "./lib/routing.js";
import servicesRouter from "./routes/services.js";
import concurrencyRouter from "./routes/concurrency.js";

dotenv.config();

const app = express();
const PORT = process.env.PORT || 5000;

app.use(cors());
app.use(express.json());

app.get("/api/health", async (req, res) => {
  try {
    const nodes = await checkAllNodesHealth();
    const allOnline = Object.values(nodes).every((n) => n.online);
    res.json({
      success: allOnline,
      message: allOnline
        ? "Distributed DBMS API is running!"
        : "Backend online, but one or more MySQL nodes are unreachable.",
      server: `${CURRENT_NODE} Backend`,
      currentNode: CURRENT_NODE,
      defaultIsolationLevel: DEFAULT_ISOLATION_LEVEL,
      nodes,
      timestamp: new Date().toISOString(),
    });
  } catch (error) {
    res.status(500).json({
      success: false,
      message: "Health check failed.",
      server: `${CURRENT_NODE} Backend`,
      error: error.message,
      timestamp: new Date().toISOString(),
    });
  }
});

app.use("/api/services", servicesRouter);
app.use("/api/concurrency", concurrencyRouter);

app.listen(PORT, () => {
  console.log(`Server (${CURRENT_NODE}) running on http://localhost:${PORT}`);
});
