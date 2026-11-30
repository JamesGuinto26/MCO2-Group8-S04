export const DB_PROBE_TIMEOUT_MS = 3000;

const ACQUIRE_TIMEOUT_MS = 4000;
const COMMAND_TIMEOUT_MS = 15000;
const connectionErrors = new Set([
  "ECONNRESET", "ECONNREFUSED", "EPIPE", "ETIMEDOUT",
  "PROTOCOL_CONNECTION_LOST", "PROTOCOL_ENQUEUE_AFTER_FATAL_ERROR",
  "PROTOCOL_SEQUENCE_TIMEOUT", "DB_COMMAND_TIMEOUT", "DB_ACQUIRE_TIMEOUT",
]);

function deadlineError(code, message) {
  return Object.assign(new Error(message), { code, statusCode: 503 });
}

async function beforeDeadline(pending, timeoutMs, error) {
  let timer;
  try {
    return await Promise.race([pending, new Promise((_, reject) => {
      timer = setTimeout(() => reject(error), timeoutMs);
    })]);
  } finally {
    clearTimeout(timer);
  }
}

export async function retryTransientRead(read) {
  try {
    return await read();
  } catch (error) {
    if (!connectionErrors.has(error.code)) throw error;
    return read();
  }
}

function leaseConnection(connection, commandTimeoutMs) {
  let closed = false;

  function finish(method) {
    if (closed) return;
    closed = true;
    connection[method]();
  }

  async function command(method, args, timeoutMs = commandTimeoutMs) {
    if (closed) throw deadlineError("DB_CONNECTION_CLOSED", "The database connection has already been released.");
    try {
      return await beforeDeadline(
        connection[method](...args), timeoutMs,
        deadlineError("DB_COMMAND_TIMEOUT", "A database command exceeded its deadline.")
      );
    } catch (error) {
      if (error.fatal || connectionErrors.has(error.code)) finish("destroy");
      throw error;
    }
  }

  return {
    query: (sql, params, timeoutMs) => command("query", [sql, params], timeoutMs),
    execute: (sql, params, timeoutMs) => command("execute", [sql, params], timeoutMs),
    beginTransaction: (timeoutMs) => command("beginTransaction", [], timeoutMs),
    commit: () => command("commit", []),
    rollback: (timeoutMs) => command("rollback", [], timeoutMs),
    release: () => finish("release"),
    destroy: () => finish("destroy"),
  };
}

export function manageDatabasePool(pool, {
  acquireTimeoutMs = ACQUIRE_TIMEOUT_MS,
  commandTimeoutMs = COMMAND_TIMEOUT_MS,
} = {}) {
  async function getConnection(timeoutMs = acquireTimeoutMs) {
    const pending = pool.getConnection();
    const error = deadlineError("DB_ACQUIRE_TIMEOUT", "Timed out waiting for a database connection.");
    try {
      const connection = await beforeDeadline(pending, timeoutMs, error);
      return leaseConnection(connection, commandTimeoutMs);
    } catch (failure) {
      // mysql2 can still hand out a connection after our caller leaves the queue.
      if (failure === error) void pending.then((connection) => connection.release(), () => {});
      throw failure;
    }
  }

  async function executeOnLease(method, sql, params, timeoutMs) {
    const connection = await getConnection(timeoutMs);
    try {
      return await connection[method](sql, params, timeoutMs);
    } finally {
      connection.release();
    }
  }

  return {
    getConnection,
    query: (sql, params, timeoutMs) => executeOnLease("query", sql, params, timeoutMs),
    execute: (sql, params, timeoutMs) => executeOnLease("execute", sql, params, timeoutMs),
    end: () => pool.end(),
  };
}
