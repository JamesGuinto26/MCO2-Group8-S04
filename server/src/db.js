import mysql from "mysql2/promise";
import dotenv from "dotenv";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { DB_PROBE_TIMEOUT_MS, manageDatabasePool, retryTransientRead } from "./lib/databasePool.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
dotenv.config({ path: path.resolve(__dirname, "../.env") });

const createDBPool = (prefix, connectionLimit = 25) => {
  return manageDatabasePool(mysql.createPool({
    host: process.env[`${prefix}_DB_HOST`],
    port: Number(process.env[`${prefix}_DB_PORT`]),
    user: process.env[`${prefix}_DB_USER`],
    password: process.env[`${prefix}_DB_PASSWORD`],
    database: "railway_db",
    dateStrings: true,
    waitForConnections: true,
    connectionLimit,
    // mysql2 only sweeps idle sockets when maxIdle is below connectionLimit.
    maxIdle: Math.floor(connectionLimit / 2),
    idleTimeout: 60000,
    queueLimit: connectionLimit,
    connectTimeout: 5000,
  }));
};

export const heraDB = createDBPool("HERA");
export const artemisDB = createDBPool("ARTEMIS");
export const athenaDB = createDBPool("ATHENA");
export const recoveryControlDB = createDBPool("HERA", 12);

export const NODE_NAMES = ["Hera", "Artemis", "Athena"];

export const nodePools = {
  Hera: heraDB,
  Artemis: artemisDB,
  Athena: athenaDB,
};

export const CURRENT_NODE = process.env.NODE_NAME || "Hera";

export async function checkAllNodesHealth(offlineNode) {
  const entries = await Promise.all(
    NODE_NAMES.map(async (name) => {
      if (name === offlineNode) {
        return [name, { online: false, latencyMs: null, isolationLevel: null, error: "Simulated outage or catch-up in progress." }];
      }
      const pool = nodePools[name];
      const started = performance.now();
      try {
        const [rows] = await retryTransientRead(() => pool.query(
          "SELECT @@transaction_isolation AS isolation", [], DB_PROBE_TIMEOUT_MS
        ));
        return [name, {
          online: true,
          latencyMs: Math.round(performance.now() - started),
          isolationLevel: rows[0]?.isolation || "UNKNOWN",
          error: null,
        }];
      } catch (error) {
        return [name, {
          online: false,
          latencyMs: Math.round(performance.now() - started),
          isolationLevel: null,
          error: error.message,
        }];
      }
    })
  );

  return Object.fromEntries(entries);
}
