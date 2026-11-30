import { nodePools } from "../db.js";

export const VALID_NODES = ["Hera", "Artemis", "Athena"];

export const VALID_ISOLATION_LEVELS = [
  "READ UNCOMMITTED",
  "READ COMMITTED",
  "REPEATABLE READ",
  "SERIALIZABLE",
];

export const DEFAULT_ISOLATION_LEVEL = "REPEATABLE READ";

export function normalizeNode(node) {
  if (typeof node !== "string") return null;
  const match = VALID_NODES.find(
    (n) => n.toLowerCase() === node.trim().toLowerCase()
  );
  return match || null;
}

export function normalizeIsolationLevel(level) {
  if (!level) return DEFAULT_ISOLATION_LEVEL;
  if (typeof level !== "string") return null;
  const upper = level.trim().toUpperCase().replace(/_/g, " ");
  return VALID_ISOLATION_LEVELS.includes(upper) ? upper : null;
}

export function validateServiceDate(dateStr) {
  if (typeof dateStr !== "string") return false;
  const datePattern = /^\d{4}-\d{2}-\d{2}$/;
  if (!datePattern.test(dateStr)) return false;
  const parsed = Date.parse(dateStr);
  if (!Number.isFinite(parsed)) return false;
  if (new Date(dateStr).toISOString().slice(0, 10) !== dateStr) return false;
  return dateStr >= "2023-01-01" && dateStr <= "2023-12-31";
}

export function getFragmentForDate(serviceDate) {
  return serviceDate <= "2023-06-30" ? "Artemis" : "Athena";
}

export function getReplicaNodesForDate(serviceDate) {
  return ["Hera", getFragmentForDate(serviceDate)];
}

export function cleanServiceRow(row) {
  if (!row) return null;
  return {
    stop_id: Number(row.stop_id),
    service_id: Number(row.service_id),
    service_date: String(row.service_date),
    service_type: row.service_type ?? null,
    station_code:
      row.station_code !== null && row.station_code !== undefined
        ? String(row.station_code).replace(/\r+$/, "")
        : null,
  };
}

export function rowsEqual(a, b) {
  if (!a && !b) return true;
  if (!a || !b) return false;
  return (
    Number(a.stop_id) === Number(b.stop_id) &&
    Number(a.service_id) === Number(b.service_id) &&
    String(a.service_date) === String(b.service_date) &&
    (a.service_type ?? null) === (b.service_type ?? null) &&
    (a.station_code ?? null) === (b.station_code ?? null)
  );
}

/**
 * Queries Hera (and falls back to fragments if needed) to locate the owning
 * fragment for a stop_id without requiring the caller to know physical placement.
 */
export async function locateStopAcrossNodes(stopId) {
  const [heraRows] = await nodePools.Hera.execute(
    `SELECT stop_id, service_id, service_date, service_type,
            TRIM(TRAILING '\r' FROM station_code) AS station_code
     FROM railway_services
     WHERE stop_id = ?`,
    [stopId]
  );

  if (heraRows.length > 0) {
    const row = cleanServiceRow(heraRows[0]);
    const fragment = getFragmentForDate(row.service_date);
    return {
      exists: true,
      row,
      fragment,
      replicas: ["Hera", fragment],
    };
  }

  const [[artRows], [athRows]] = await Promise.all([
    nodePools.Artemis.execute(
      `SELECT stop_id, service_id, service_date, service_type,
              TRIM(TRAILING '\r' FROM station_code) AS station_code
       FROM railway_services
       WHERE stop_id = ?`,
      [stopId]
    ),
    nodePools.Athena.execute(
      `SELECT stop_id, service_id, service_date, service_type,
              TRIM(TRAILING '\r' FROM station_code) AS station_code
       FROM railway_services
       WHERE stop_id = ?`,
      [stopId]
    ),
  ]);

  if (artRows.length > 0) {
    return {
      exists: true,
      row: cleanServiceRow(artRows[0]),
      fragment: "Artemis",
      replicas: ["Artemis"],
    };
  }

  if (athRows.length > 0) {
    return {
      exists: true,
      row: cleanServiceRow(athRows[0]),
      fragment: "Athena",
      replicas: ["Athena"],
    };
  }

  return {
    exists: false,
    row: null,
    fragment: null,
    replicas: [],
  };
}
