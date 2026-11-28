import express from "express";
import cors from "cors";
import dotenv from "dotenv";

import { heraDB, artemisDB, athenaDB } from "./db.js";

dotenv.config();

const app = express();
const PORT = process.env.PORT || 5000;

app.use(cors());
app.use(express.json());

app.get("/api/health", (req, res) => {
  res.json({
    success: true,
    message: "Distributed DBMS API is running!",
    server: "Central Backend",
    timestamp: new Date().toISOString()
  });
});

app.get("/api/services", async (req, res) => {
  try {
    const { startDate, endDate } = req.query;

    if (!startDate || !endDate) {
      return res.status(400).json({
        success: false,
        message: "Please provide startDate and endDate."
      });
    }

    const datePattern = /^\d{4}-\d{2}-\d{2}$/;

    if (
      !datePattern.test(startDate) ||
      !datePattern.test(endDate) ||
      !Number.isFinite(Date.parse(startDate)) ||
      !Number.isFinite(Date.parse(endDate)) ||
      new Date(startDate).toISOString().slice(0, 10) !== startDate ||
      new Date(endDate).toISOString().slice(0, 10) !== endDate ||
      startDate > endDate ||
      startDate < "2023-01-01" ||
      endDate > "2023-12-31"
    ) {
      return res.status(400).json({
        success: false,
        message: "Dates must be valid dates within 2023, with startDate before or equal to endDate."
      });
    }

    const page = Math.max(1, parseInt(req.query.page) || 1);
    const limit = Math.min(1000, Math.max(1, parseInt(req.query.limit) || 100));
    const offset = (page - 1) * limit;

    // Retrieve records from a selected shard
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

    // Count all matching records in a selected shard
    const countFromShard = async (db, start, end) => {
      const [[result]] = await db.execute(
        `SELECT COUNT(*) AS total
         FROM railway_services
         WHERE service_date BETWEEN ? AND ?`,
        [start, end]
      );

      return Number(result.total);
    };

    let results = [];
    let shardsUsed = [];
    let totalCount = 0;

    // Full-year requests use Hera
    if (
      startDate === "2023-01-01" &&
      endDate === "2023-12-31"
    ) {
      const [heraResults, heraCount] = await Promise.all([
        fetchFromShard(heraDB, startDate, endDate),
        countFromShard(heraDB, startDate, endDate)
      ]);

      results = heraResults;
      totalCount = heraCount;
      shardsUsed = ["Hera"];

    } else {
      // Determine the date range for each fragment
      const firstHalfStart = startDate;
      const firstHalfEnd =
        endDate < "2023-06-30" ? endDate : "2023-06-30";

      const secondHalfStart =
        startDate > "2023-07-01" ? startDate : "2023-07-01";

      const secondHalfEnd = endDate;

      const queries = [];
      const countQueries = [];

      // January to June: Artemis
      if (firstHalfStart <= firstHalfEnd) {
        queries.push(
          fetchFromShard(artemisDB, firstHalfStart, firstHalfEnd)
        );

        countQueries.push(
          countFromShard(artemisDB, firstHalfStart, firstHalfEnd)
        );

        shardsUsed.push("Artemis");
      }

      // July to December: Athena
      if (secondHalfStart <= secondHalfEnd) {
        queries.push(
          fetchFromShard(athenaDB, secondHalfStart, secondHalfEnd)
        );

        countQueries.push(
          countFromShard(athenaDB, secondHalfStart, secondHalfEnd)
        );

        shardsUsed.push("Athena");
      }

      // Execute shard queries and count queries
      const [shardResults, shardCounts] = await Promise.all([
        Promise.all(queries),
        Promise.all(countQueries)
      ]);

      results = shardResults.flat();

      totalCount = shardCounts.reduce(
        (sum, count) => sum + count,
        0
      );
    }

    // Sort combined results
    results.sort((a, b) => {
      const dateComparison =
        a.service_date.localeCompare(b.service_date);

      return dateComparison || Number(a.stop_id) - Number(b.stop_id);
    });

    // Apply global pagination after merging shard results
    const paginatedResults = results.slice(offset, offset + limit);

    res.json({
      success: true,
      sharding: {
        shardsUsed,
        startDate,
        endDate
      },
      pagination: {
        page,
        limit,
        totalRecords: totalCount,
        totalPages: Math.ceil(totalCount / limit)
      },
      data: paginatedResults
    });

  } catch (error) {
    console.error("Distributed query error:", error);

    res.status(500).json({
      success: false,
      message: "Failed to retrieve railway services.",
      error: error.message
    });
  }
});

app.listen(PORT, () => {
  console.log(`Server running on http://localhost:${PORT}`);
});
