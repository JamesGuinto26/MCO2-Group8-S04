import mysql from "mysql2/promise";
import dotenv from "dotenv";

dotenv.config();

const createDBPool = (prefix) => {
  return mysql.createPool({
    host: process.env[`${prefix}_DB_HOST`],
    port: Number(process.env[`${prefix}_DB_PORT`]),
    user: process.env[`${prefix}_DB_USER`],
    password: process.env[`${prefix}_DB_PASSWORD`],
    database: "railway_db",
    dateStrings: true,
    waitForConnections: true,
    connectionLimit: 10,
    queueLimit: 0,
  });
};

export const heraDB = createDBPool("HERA");
export const artemisDB = createDBPool("ARTEMIS");
export const athenaDB = createDBPool("ATHENA");
