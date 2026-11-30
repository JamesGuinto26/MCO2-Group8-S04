const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { execFileSync } = require('node:child_process');
const { parseArgs } = require('node:util');
const mysql = require('mysql2/promise');
const dotenv = require('dotenv');
const { values } = parseArgs({ options: {
  'artemis-stop-id': { type: 'string' },
  'athena-stop-id': { type: 'string' },
  port: { type: 'string' },
  output: { type: 'string' },
  'confirm-fixtures': { type: 'boolean' },
  help: { type: 'boolean' }
} });
if (values.help) {
  console.log('Usage: node server/test/cloudIntegration.cjs --artemis-stop-id <id> --athena-stop-id <id> --confirm-fixtures [--port <port>] [--output <directory>]');
  process.exit(0);
}
assert(values['confirm-fixtures'], 'Confirm the dedicated test fixtures with --confirm-fixtures.');
const artemisId = Number(values['artemis-stop-id']);
const athenaId = Number(values['athena-stop-id']);
for (const id of [artemisId, athenaId]) assert(Number.isSafeInteger(id) && id > 0, 'Use positive safe integer stop IDs.');
assert.notEqual(artemisId, athenaId, 'The fixture IDs must differ.');
const port = Number(values.port ?? 5000);
assert(Number.isInteger(port) && port >= 1 && port <= 65535, 'Use a valid local port.');
const envFile = path.resolve('server/.env');
const config = { ...(fs.existsSync(envFile) ? dotenv.parse(fs.readFileSync(envFile)) : {}), ...process.env };
const nodes = ['Hera', 'Artemis', 'Athena'];
const fixtures = {
  Artemis: { stop_id: artemisId, service_id: artemisId, service_date: '2023-02-01', service_type: 'CCS QA disposable', station_code: 'QA_BASE_A' },
  Athena: { stop_id: athenaId, service_id: athenaId, service_date: '2023-08-01', service_type: 'CCS QA disposable', station_code: 'QA_BASE_B' }
};
const ids = Object.values(fixtures).map(row => row.stop_id);
const token = process.env.RECOVERY_DEMO_TOKEN || config.RECOVERY_DEMO_TOKEN;
assert(token, 'The recovery operator token is not configured.');
const privateValues = [token, ...nodes.map(node => config[node.toUpperCase() + '_DB_PASSWORD'])]
  .filter(Boolean).filter((value, index, values) => values.indexOf(value) === index);
const safe = value => JSON.stringify(value, (_, field) => typeof field === 'string'
  ? privateValues.reduce((str, term) => str.replaceAll(term, '[REDACTED]'), field) : field);
const base = 'http://127.0.0.1:' + port;
const runDir = path.resolve(values.output || path.join('test-results', 'ccs-recovery-' + new Date().toISOString().replace(/[:.]/g, '-')));
fs.mkdirSync(runDir, { recursive: true });
const pools = Object.fromEntries(nodes.map(node => {
  const prefix = node.toUpperCase() + '_DB_';
  return [node, mysql.createPool({
    host: config[prefix + 'HOST'], port: Number(config[prefix + 'PORT']),
    user: config[prefix + 'USER'], password: config[prefix + 'PASSWORD'],
    database: 'railway_db', dateStrings: true, connectTimeout: 7000, connectionLimit: 3
  })];
}));
const began = performance.now();
const startedAt = new Date().toISOString();
const report = { commit: execFileSync('git', ['rev-parse', 'HEAD'], { encoding: 'utf8' }).trim(), startedAt, fixtures, results: [], limitations: [
  'Outages are simulated by the application. The CCS Cloud MySQL servers remain running.',
  'The API ran locally against the three CCS Cloud MySQL instances.',
  'Applied journal history is retained for audit.'
] };
const created = new Set();
const maxSequences = {};
let context = { suite: 'preflight' };

function writeArtifact(file, data) {
  fs.writeFileSync(path.join(runDir, file), JSON.stringify(JSON.parse(safe(data)), null, 2) + '\n');
}
function append(file, data) {
  fs.appendFileSync(path.join(runDir, file), safe({ timestamp: new Date().toISOString(), ...context, ...data }) + '\n');
}
const ms = start => Math.round((performance.now() - start) * 100) / 100;
const other = fragment => fragment === 'Artemis' ? 'Athena' : 'Artemis';
const demandFixture = id => assert(ids.includes(Number(id)), 'Attempt to use a stop outside the disposable fixtures.');

async function api(route, { method = 'GET', payload, expected = 200 } = {}) {
  if (method !== 'GET' && route.startsWith('/api/services/')) {
    demandFixture(route.split('/').at(-1));
  }
  if (method === 'POST' && (route === '/api/services' || route === '/api/concurrency/simulate')) {
    demandFixture(payload.stop_id ?? payload.stopId);
  }
  const start = performance.now();
  const response = await fetch(base + route, {
    method, redirect: 'error', signal: AbortSignal.timeout(30000),
    headers: {
      ...(payload && { 'Content-Type': 'application/json' }),
      ...(method === 'POST' && route.startsWith('/api/recovery/') && { Authorization: 'Bearer ' + token })
    },
    body: payload && JSON.stringify(payload)
  });
  const raw = await response.text();
  let body;
  try { body = JSON.parse(raw); } catch { body = { nonJsonResponse: raw.slice(0, 300) }; }
  append('api-requests.jsonl', { route, method, payload, elapsedMs: ms(start), status: response.status, body });
  assert.equal(response.status, expected, route + ' returned HTTP ' + response.status + ' (expected ' + expected + '): ' + (body.message || ''));
  assert.equal(body.success, expected >= 200 && expected < 300, route + ' returned an unexpected success flag: ' + (body.message || ''));
  return body;
}

async function sql(node, text, params = []) {
  const [rows] = await pools[node].execute({ sql: text, timeout: 10000 }, params);
  return rows;
}

async function pending(scope) {
  const all = await Promise.all(nodes.map(async node => {
    const [[count], entries] = await Promise.all([
      sql(node, 'SELECT COUNT(*) AS unrelated FROM recovery_journal WHERE applied_at IS NULL AND stop_id NOT IN (?, ?)', ids),
      sql(node, 'SELECT sequence_id, operation_id, stop_id, target_node, row_data, applied_at FROM recovery_journal WHERE applied_at IS NULL AND stop_id IN (?, ?) ORDER BY sequence_id', ids)
    ]);
    return { node, unrelated: Number(count.unrelated), entries: entries.map(entry => ({ ...entry, source: node })) };
  }));
  append('database-evidence.jsonl', { event: 'pending-queue', scope, nodes: all });
  assert(all.every(group => !group.unrelated), 'A non-fixture operation is pending. Replay is unsafe.');
  return all.flatMap(group => group.entries);
}

async function snapshot(event) {
  const start = performance.now();
  const replicas = await Promise.all(nodes.map(async node => {
    const [rows, journal, control, outside] = await Promise.all([
      sql(node, 'SELECT stop_id, service_id, service_date, service_type, station_code FROM railway_services WHERE stop_id IN (?, ?) ORDER BY stop_id', ids),
      sql(node, 'SELECT sequence_id, operation_id, stop_id, target_node, row_data, applied_at FROM recovery_journal WHERE stop_id IN (?, ?) ORDER BY sequence_id', ids),
      sql(node, 'SELECT id, phase, offline_node FROM recovery_control WHERE id = 1'),
      sql(node, 'SELECT COUNT(*) AS unrelatedSinceStart FROM recovery_journal WHERE sequence_id > ? AND stop_id NOT IN (?, ?)', [maxSequences[node] ?? 0, ...ids])
    ]);
    return { node, rows, journal, control: control[0], unrelatedSinceStart: Number(outside[0].unrelatedSinceStart) };
  }));
  const operations = [...new Set(replicas.flatMap(replica => replica.journal.map(entry => entry.operation_id)))];
  const marks = operations.length ? await Promise.all(nodes.map(async node => ({
    node,
    operationIds: (await sql(node, 'SELECT operation_id FROM recovery_applied WHERE operation_id IN (' + operations.map(() => '?').join(', ') + ') ORDER BY operation_id', operations))
      .map(row => row.operation_id)
  }))) : [];
  append('database-evidence.jsonl', { event, elapsedMs: ms(start), replicas, marks });
  return { replicas, marks };
}

function assertReplicaRow(evidence, fragment, expected) {
  const id = Number(expected.stop_id);
  for (const node of nodes) {
    const row = evidence.replicas.find(replica => replica.node === node).rows.find(item => Number(item.stop_id) === id);
    if (node === other(fragment)) assert.equal(row, undefined, node + ' contains a non-owned fixture.');
    else assert.deepEqual(row, expected, node + ' fixture row differs.');
  }
}

function record(outcome, start, evidence = {}) {
  const result = { ...context, outcome, elapsedMs: ms(start), ...evidence };
  report.results.push(result);
  append('case-results.jsonl', result);
  console.log(safe({ ...context, outcome, elapsedMs: result.elapsedMs }));
}

async function checkApiResidency(fragment, row) {
  demandFixture(row.stop_id);
  const state = await api('/api/concurrency/inspect/' + row.stop_id);
  assert.equal(state.consistent, true);
  assert.equal(state.expectedFragment, fragment);
  assert.deepEqual(state.replicas.Hera.row, row);
  assert.deepEqual(state.replicas[fragment].row, row);
  assert.equal(state.replicas[other(fragment)].exists, false);
  return state;
}

async function ensureHealthy() {
  const [state, health] = await Promise.all([api('/api/recovery/status'), api('/api/health')]);
  assert.equal(state.enabled, true, 'Recovery is disabled.');
  assert.equal(state.phase, 'HEALTHY', 'A recovery run is already active.');
  assert.equal(state.offlineNode, null);
  assert.equal(state.pendingCount, 0, 'Recovery is not idle.');
  assert(nodes.every(node => health.nodes[node]?.online && health.nodes[node].isolationLevel === 'REPEATABLE-READ'),
    'The three nodes must be healthy at REPEATABLE READ.');
  return { state, health };
}

async function readFrom(target, source, id, stationCode) {
  demandFixture(id);
  const body = await api('/api/services/' + id + '?originNode=' + target);
  const tx = body.transaction;
  assert.equal(tx.status, 'COMMITTED');
  assert.equal(tx.targetNode, source, 'Expected successful routing through ' + source + '.');
  assert.equal(tx.readSnapshots[0]?.row?.station_code, stationCode, 'The surviving writer returned a stale or missing row.');
  return tx;
}

async function put(id, node, stationCode, expected, extra = {}) {
  return api('/api/services/' + id, { method: 'PUT', expected, payload: { originNode: node, station_code: stationCode, ...extra } });
}

async function replayOne(operation) {
  const all = await pending('before-replay');
  assert(all.length > 0 && all.every(entry => ids.includes(Number(entry.stop_id))), 'Replay is scoped to the run fixtures.');
  assert.equal(all[0].operation_id, operation.operationId, 'The next pending operation is not the intended fixture write.');
  const result = await api('/api/recovery/replay', { method: 'POST', payload: { limit: 1 } });
  assert.equal(result.verifiedWrites, 1);
  return result;
}

async function recoverPair(attempt, fragment, target, failureCase, recoveryCase) {
  const fixture = fixtures[fragment];
  const id = fixture.stop_id;
  const source = target === 'Hera' ? fragment : 'Hera';
  const baseline = { ...fixture };
  context = { suite: 'recovery', case: failureCase, attempt, fragment, source, target, stopId: id };
  let start = performance.now();
  await ensureHealthy();
  assert.equal((await pending('before-switchover')).length, 0);
  await checkApiResidency(fragment, baseline);
  const switched = await api('/api/recovery/switchover', { method: 'POST', payload: { offlineNode: target } });
  assert.equal(switched.phase, 'DEGRADED');
  assert.equal(switched.nodes[target], 'UNAVAILABLE');
  const writes = [];
  for (const stage of [1, 2]) {
    const value = 'QA_R' + failureCase + '_' + attempt + '_' + stage + '_' + fragment[1];
    const body = await put(id, source, value, 202);
    assert.equal(body.transaction.status, 'REPLICATION_PENDING');
    assert.equal(body.transaction.targetNode, source);
    assert(body.transaction.operationId);
    const tx = await readFrom(target, source, id, value);
    writes.push({ operationId: body.transaction.operationId, stationCode: value, tx });
  }
  const entries = await pending('after-degraded-writes');
  assert.deepEqual(entries.map(entry => entry.operation_id), writes.map(write => write.operationId));
  assert(entries.every(entry => entry.source === source && entry.target_node === target && Number(entry.stop_id) === id));
  const faultState = await snapshot('while-target-unavailable');
  assert.equal(faultState.replicas.find(replica => replica.node === target).rows.find(row => row.stop_id === id)?.station_code, baseline.station_code);
  assert.equal(faultState.replicas.find(replica => replica.node === source).rows.find(row => row.stop_id === id)?.station_code, writes[1].stationCode);
  record('PASS', start, { operationIds: writes.map(write => write.operationId), pendingCount: entries.length });

  context = { suite: 'recovery', case: recoveryCase, attempt, fragment, source, target, stopId: id };
  start = performance.now();
  const [first, last] = writes;
  const paused = await replayOne(first);
  assert.equal(paused.phase, 'REPLAYING');
  assert.equal(paused.nodes[target], 'RECOVERING');
  assert.deepEqual(paused.pending.map(entry => entry.operationId), [last.operationId]);
  await readFrom(target, source, id, last.stationCode);
  const afterFirst = await snapshot('paused-after-first-replay');
  assert.equal(afterFirst.replicas.find(replica => replica.node === target).rows.find(row => row.stop_id === id)?.station_code, first.stationCode);
  assert(afterFirst.marks.find(replica => replica.node === target).operationIds.includes(first.operationId));
  assert(!afterFirst.marks.find(replica => replica.node === target).operationIds.includes(last.operationId));

  if (attempt === 1 && recoveryCase === 2) {
    // Recreate the missing acknowledgment for this synthetic write only.
    demandFixture(id);
    const updated = await sql(source,
      'UPDATE recovery_journal SET applied_at = NULL WHERE stop_id = ? AND operation_id = ? AND target_node = ? AND applied_at IS NOT NULL',
      [id, first.operationId, target]);
    assert.equal(updated.affectedRows, 1, 'Expected to requeue exactly the first acknowledged synthetic operation.');
    append('database-evidence.jsonl', { event: 'simulate-lost-acknowledgment', source, target, operationId: first.operationId, affectedRows: updated.affectedRows });
    const retried = await replayOne(first);
    assert.equal(retried.phase, 'REPLAYING');
    assert.deepEqual(retried.pending.map(entry => entry.operationId), [last.operationId]);
    const afterRetry = await snapshot('duplicate-operation-replay');
    assert.deepEqual(afterRetry.replicas.find(replica => replica.node === target).rows, afterFirst.replicas.find(replica => replica.node === target).rows);
    assert.deepEqual(afterRetry.marks, afterFirst.marks, 'Retry added or removed an applied marker.');
    report.idempotentAcknowledgmentRetry = { operationId: first.operationId, target, outcome: 'PASS', unchangedReplica: true, unchangedAppliedMarkers: true };
  }

  const completed = await replayOne(last);
  assert.equal(completed.phase, 'HEALTHY');
  assert.equal(completed.nodes[target], 'AVAILABLE');
  assert.equal(completed.pendingCount, 0);
  const expected = { ...baseline, station_code: last.stationCode };
  await checkApiResidency(fragment, expected);
  const after = await snapshot('catch-up-verified');
  assertReplicaRow(after, fragment, expected);
  assert(after.marks.find(replica => replica.node === target).operationIds.includes(last.operationId));
  const journal = after.replicas.find(replica => replica.node === source).journal;
  assert(writes.every(write => journal.some(entry => entry.operation_id === write.operationId && entry.applied_at)));
  await put(id, 'Hera', baseline.station_code, 200);
  await checkApiResidency(fragment, baseline);
  record('PASS', start, { operationIds: writes.map(write => write.operationId), verifiedWrites: writes.length, finalPhase: completed.phase });
}

function schedules(caseNumber, fragment, attempt) {
  const first = 'QA_C' + caseNumber + '_' + attempt + '_W1';
  const second = 'QA_C' + caseNumber + '_' + attempt + '_W2';
  if (caseNumber === 1) return [
    { txId: 'R1', originNode: 'Hera', operation: 'READ', startOffsetMs: 0, secondReadDelayMs: 500 },
    { txId: 'R2', originNode: fragment, operation: 'READ', startOffsetMs: 0, secondReadDelayMs: 500 }
  ];
  if (caseNumber === 2) return [
    { txId: 'W1', originNode: fragment, operation: 'UPDATE', startOffsetMs: 0, holdMs: 750, payload: { station_code: first } },
    { txId: 'R1', originNode: 'Hera', operation: 'READ', startOffsetMs: 170, secondReadDelayMs: 1300 }
  ];
  return [
    { txId: 'W1', originNode: 'Hera', operation: 'UPDATE', startOffsetMs: 0, holdMs: 650, payload: { station_code: first } },
    { txId: 'W2', originNode: fragment, operation: 'UPDATE', startOffsetMs: 120, holdMs: 100, payload: { station_code: second } }
  ];
}

async function concurrencyCase(attempt, fragment, caseNumber) {
  const row = fixtures[fragment];
  const id = row.stop_id;
  context = { suite: 'concurrency', case: caseNumber, attempt, fragment, stopId: id };
  const start = performance.now();
  await checkApiResidency(fragment, row);
  const transactions = schedules(caseNumber, fragment, attempt);
  const result = await api('/api/concurrency/simulate', {
    method: 'POST', payload: { caseType: 'case' + caseNumber, stopId: id, isolationLevel: 'REPEATABLE READ', transactions }
  });
  const [first, second] = result.transactions;
  assert.equal(result.transactions.length, 2);
  assert(result.transactions.every(tx => tx.status === 'COMMITTED'), 'A concurrency transaction did not commit.');
  assert(Math.max(first.startedAtMs, second.startedAtMs) < Math.min(first.completedAtMs, second.completedAtMs), 'No overlapping transaction intervals were recorded.');
  assert.equal(result.beforeState.consistent, true);
  assert.equal(result.afterState.consistent, true);
  const expected = { ...row };
  if (caseNumber === 1) {
    assert.deepEqual(new Set(result.transactions.map(tx => tx.targetNode)), new Set(['Hera', fragment]));
    for (const tx of result.transactions) assert.deepEqual(tx.readSnapshots.map(read => read.row), [row, row]);
  } else if (caseNumber === 2) {
    const read = result.transactions.find(tx => tx.operation === 'READ');
    assert.deepEqual(read.readSnapshots.map(entry => entry.row), [row, row], 'REPEATABLE READ did not preserve the baseline snapshot.');
    const firstRead = result.timeline.find(event => event.phase === 'READ_1');
    const secondRead = result.timeline.find(event => event.phase === 'READ_2');
    const writeCommit = result.timeline.find(event => event.phase === 'COMMIT' && event.txId === 'W1');
    assert(firstRead && secondRead && writeCommit && firstRead.tMs < writeCommit.tMs && writeCommit.tMs < secondRead.tMs,
      'The reader must span the writer commit to prove snapshot repeatability.');
    expected.station_code = transactions[0].payload.station_code;
  } else {
    const commits = result.timeline.filter(event => event.phase === 'COMMIT');
    assert.equal(commits.length, 2);
    const secondLock = result.timeline.find(event => event.phase === 'LOCK_ACQUIRED' && event.txId === commits[1].txId);
    assert(secondLock && secondLock.tMs >= commits[0].tMs, 'Two writes acquired the canonical lock without serializing.');
    expected.station_code = commits[1].rowSnapshot.station_code;
  }
  const final = await snapshot('concurrency-verified');
  assertReplicaRow(final, fragment, expected);
  const idsBeforeReset = final.replicas.flatMap(replica => replica.journal).filter(entry =>
    transactions.some(tx => tx.payload?.station_code && tx.payload.station_code === entry.row_data?.station_code)
  ).map(entry => entry.operation_id);
  assert.equal(idsBeforeReset.length, caseNumber - 1);
  if (caseNumber !== 1) await put(id, 'Hera', row.station_code, 200);
  await checkApiResidency(fragment, row);
  record('PASS', start, { totalTransactionMs: result.totalDurationMs, operationIds: idsBeforeReset, lockWaitMs: result.transactions.map(tx => tx.lockWaitMs) });
}

async function isolationRegressions() {
  const fragment = 'Artemis';
  const baseline = fixtures[fragment];
  const id = baseline.stop_id;
  for (const level of ['READ COMMITTED', 'READ UNCOMMITTED', 'SERIALIZABLE']) {
    context = { suite: 'isolation', level, stopId: id };
    const started = performance.now();
    const transactions = schedules(2, fragment, 9);
    const updated = 'QA_ISO_' + level.split(' ').at(-1).slice(0, 8);
    transactions[0].payload.station_code = updated;
    const data = await api('/api/concurrency/simulate', {
      method: 'POST', payload: { caseType: 'case2', stopId: id, isolationLevel: level, transactions }
    });
    assert(data.transactions.every(tx => tx.status === 'COMMITTED'));
    const read = data.transactions.find(tx => tx.operation === 'READ');
    const reads = read.readSnapshots.map(item => item.row.station_code);
    const writeCommit = data.timeline.find(event => event.phase === 'COMMIT' && event.txId === 'W1');
    const firstRead = data.timeline.find(event => event.phase === 'READ_1');
    const secondRead = data.timeline.find(event => event.phase === 'READ_2');
    assert(writeCommit && firstRead && secondRead);
    if (level === 'READ COMMITTED') {
      assert.deepEqual(reads, [baseline.station_code, updated]);
      assert(firstRead.tMs < writeCommit.tMs && writeCommit.tMs < secondRead.tMs);
    } else if (level === 'READ UNCOMMITTED') {
      assert.deepEqual(reads, [updated, updated]);
      assert(firstRead.tMs < writeCommit.tMs);
    } else {
      assert.deepEqual(reads, [updated, updated]);
      const hold = data.timeline.find(event => event.phase === 'HOLD' && event.txId === 'W1');
      assert(hold && firstRead.tMs >= hold.tMs + transactions[0].holdMs - 5);
      assert(read.lockWaitMs > 0, 'The serializable read did not wait for the writer.');
    }
    await checkApiResidency(fragment, { ...baseline, station_code: updated });
    await put(id, 'Hera', baseline.station_code, 200);
    await checkApiResidency(fragment, baseline);
    await ensureHealthy();
    record('PASS', started, { reads, isolationLevel: level, lockWaitMs: read.lockWaitMs });
  }
}

async function validateInputs() {
  context = { suite: 'input-validation' };
  const start = performance.now();
  const row = fixtures.Artemis;
  const id = row.stop_id;
  await api('/api/services/9007199254740992', { expected: 400 });
  await api('/api/concurrency/inspect/9007199254740992', { expected: 400 });
  await api('/api/services?startDate=2023-02-30&endDate=2023-03-01', { expected: 400 });
  const duplicate = await api('/api/services', { method: 'POST', expected: 409, payload: { ...row, originNode: 'Hera' } });
  assert.equal(duplicate.transaction.status, 'ROLLED_BACK');
  const unsafeService = await put(id, 'Hera', row.station_code, 409, { service_id: Number.MAX_SAFE_INTEGER + 1 });
  assert.equal(unsafeService.transaction.status, 'ROLLED_BACK');
  await checkApiResidency('Artemis', row);
  assert.equal((await pending('after-rejected-fixture-writes')).length, 0);
  record('PASS', start, { rejectedUnsafeStopIds: 2, rejectedInvalidDates: 1, rolledBackFixtureWrites: 2 });
}

async function cleanup() {
  context = { suite: 'cleanup' };
  await ensureHealthy();
  assert.equal((await pending('before-cleanup')).length, 0);
  for (const item of created) {
    const fixture = Object.values(fixtures).find(row => row.stop_id === item);
    const evidence = await snapshot('before-fixture-delete');
    const rows = evidence.replicas.flatMap(replica => replica.rows).filter(row => row.stop_id === item);
    assert(rows.every(row => row.service_id === fixture.service_id && row.service_date === fixture.service_date && row.service_type === fixture.service_type),
      'Fixture ownership cannot be established; do not delete the stop.');
    if (rows.length) {
      const removed = await api('/api/services/' + item, { method: 'DELETE', payload: { originNode: 'Hera' } });
      assert.equal(removed.transaction.status, 'COMMITTED');
    }
  }
  const final = await snapshot('final-cleanup-verification');
  const { state, health } = await ensureHealthy();
  assert.equal((await pending('final-queue')).length, 0);
  assert(final.replicas.every(replica => replica.rows.length === 0 && replica.control?.phase === 'HEALTHY' && !replica.control.offline_node));
  assert(final.replicas.every(replica => replica.unrelatedSinceStart === 0), 'The audit observed unrelated writes during the run.');
  report.cleanup = {
    verified: true, phase: state.phase, pending: 0, fixtureRows: 0,
    onlineNodes: Object.fromEntries(nodes.map(node => [node, health.nodes[node].online])),
    unrelatedJournalWrites: 0,
    completedTestJournalEntries: Object.fromEntries(final.replicas.map(replica => [replica.node, replica.journal.length]))
  };
}

async function main() {
  writeArtifact('run.json', report);
  console.log('Results directory: ' + runDir);
  try {
    const ready = await ensureHealthy();
    for (const node of nodes) {
      const prior = await sql(node, 'SELECT COALESCE(MAX(sequence_id), 0) AS lastSequence FROM recovery_journal');
      maxSequences[node] = prior[0].lastSequence;
    }
    const before = await snapshot('unused-identifiers');
    assert(before.replicas.every(replica => !replica.rows.length && !replica.journal.length));
    assert.equal((await pending('preflight')).length, 0);
    report.preflight = { unusedFixtureIds: ids, phase: ready.state.phase, pending: ready.state.pendingCount, initialized: true };
    for (const [fragment, row] of Object.entries(fixtures)) {
      const result = await api('/api/services', { method: 'POST', expected: 201, payload: { ...row, originNode: 'Hera' } });
      created.add(row.stop_id);
      assert.equal(result.transaction.status, 'COMMITTED', 'Fixture creation did not commit.');
      await checkApiResidency(fragment, row);
    }
    await snapshot('fixtures-seeded');

    for (const [index, shard] of ['Artemis', 'Athena', 'Artemis'].entries()) {
      await recoverPair(index + 1, shard, 'Hera', 1, 2);
      await recoverPair(index + 1, shard, shard, 3, 4);
    }
    context = { suite: 'idempotency', case: 'empty-replay' };
    const start = performance.now();
    const beforeRepeat = await snapshot('before-empty-replays');
    for (let attempt = 1; attempt <= 2; attempt++) {
      assert.equal((await pending('before-empty-replay-' + attempt)).length, 0);
      const result = await api('/api/recovery/replay', { method: 'POST', payload: { limit: 1 } });
      assert.equal(result.phase, 'HEALTHY');
      assert.equal(result.pendingCount, 0);
      assert.equal(result.verifiedWrites, 0);
    }
    const afterRepeat = await snapshot('after-empty-replays');
    assert.deepEqual(afterRepeat, beforeRepeat, 'Empty replay changed data, journal rows, markers, or control state.');
    record('PASS', start, { repeatedCalls: 2, appliedWrites: 0 });

    for (const [index, shard] of ['Artemis', 'Athena', 'Artemis'].entries()) {
      for (const scenario of [1, 2, 3]) await concurrencyCase(index + 1, shard, scenario);
    }

    await isolationRegressions();
    await validateInputs();
    await cleanup();
    report.outcome = 'PASS';
  } catch (error) {
    const stoppedIn = { ...context };
    report.outcome = 'STOPPED';
    report.failure = { ...stoppedIn, errorCode: error.code ?? error.name, message: error.message };
    append('case-results.jsonl', { outcome: 'STOPPED', error: report.failure });
    console.error(safe(report.failure));
    try {
      if (stoppedIn.suite !== 'cleanup') {
        const current = await api('/api/recovery/status');
        report.stopState = { phase: current.phase, pendingCount: current.pendingCount, offlineNode: current.offlineNode };
        if (current.phase === 'HEALTHY' && current.pendingCount === 0 && created.size > 0) await cleanup();
      }
    } catch (cleanupError) {
      report.cleanup = { verified: false, message: cleanupError.message };
      append('case-results.jsonl', { outcome: 'CLEANUP_STOPPED', summary: report.cleanup });
    }
    process.exitCode = 1;
  } finally {
    report.finishedAt = new Date().toISOString();
    report.elapsedMs = ms(began);
    writeArtifact('run.json', report);
    await Promise.allSettled(nodes.map(node => pools[node].end()));
    console.log(safe({ outcome: report.outcome, resultCount: report.results.length, cleanup: report.cleanup, elapsedMs: report.elapsedMs, resultsDirectory: runDir }));
  }
}
main().catch(error => { console.error(safe({ message: error.message, errorCode: error.code ?? error.name })); process.exitCode = 1; });
