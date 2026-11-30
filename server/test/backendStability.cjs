const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { execFileSync } = require('node:child_process');
const { setTimeout: wait } = require('node:timers/promises');
const dotenv = require('dotenv');
const mysql = require('mysql2/promise');
const settings = dotenv.parse(fs.readFileSync('server/.env'));
const nodes = ['Hera', 'Artemis', 'Athena'];
const routes = ['/api/health','/api/recovery/status'];
const settingsByNode = Object.fromEntries(nodes.map(node => {
  const prefix = node.toUpperCase() + '_DB_';
  return [node, {
    host: settings[prefix + 'HOST'], port: Number(settings[prefix + 'PORT']),
    user: settings[prefix + 'USER'], password: settings[prefix + 'PASSWORD'],
    database: 'railway_db', connectTimeout: 6500
  }];
}));
const secretValues = [settings.RECOVERY_DEMO_TOKEN, ...Object.values(settingsByNode).flatMap(config => [config.host, config.user, config.password])]
  .filter(Boolean).filter((value,index,arr) => arr.indexOf(value) === index);
const redact = value => typeof value === 'string'
  ? secretValues.reduce((text,secret) => text.replaceAll(secret, '[REDACTED]'), value)
  : value;
const startIso = new Date().toISOString();
const folder = path.resolve(process.argv[2] || path.join('test-results', 'ccs-stability-' + startIso.replace(/[:.]/g, '-')));
const port = Number(process.argv[3] ?? 5000);
assert(Number.isInteger(port) && port >= 1 && port <= 65535, 'A valid local port is required.');
fs.mkdirSync(folder, { recursive: true });
const initialLines = execFileSync('netstat.exe', ['-ano','-p','tcp'], { encoding: 'utf8', windowsHide: true });
const bindings = initialLines.trim().split(/\r?\n/).map(line => line.trim().split(/\s+/))
  .filter(row => row[0] === 'TCP' && row[3] === 'LISTENING' && row[1].endsWith(':' + port))
  .map(row => ({ Binding: row[1], ProcessId: Number(row[4]) }));
const owners = [...new Set(bindings.map(entry => entry.ProcessId))];
assert.equal(owners.length, 1, 'Exactly one process must be listening on the application port.');
const listener = { Bindings: bindings, ListenerCount: owners.length, Processes: [{ Id: owners[0] }] };
const requiredPid = listener.Processes[0].Id;
const samples = [];
const dbSamples = [];
const socketSamples = [];
const phases = [];
const base = 'http://127.0.0.1:' + port;
const timeoutMs = 15000;
const started = performance.now();
let lastAppResponse = null;
let runningPhase = 'preflight';

function save(file, value) {
  fs.writeFileSync(path.join(folder,file), JSON.stringify(value, (_, field) => redact(field), 2) + '\n');
}
function append(file, value) {
  fs.appendFileSync(path.join(folder,file), JSON.stringify(value, (_, field) => redact(field)) + '\n');
}
function say(message) {
  console.log('[' + (new Date()).toISOString() + '] ' + message);
}
const duration = start => Math.round((performance.now() - start) * 100) / 100;
const pickHealth = body => Object.fromEntries(nodes.map(name => [name, {
  online: body.nodes?.[name]?.online,
  isolationLevel: body.nodes?.[name]?.isolationLevel,
  latencyMs: body.nodes?.[name]?.latencyMs,
  error: body.nodes?.[name]?.error
}]));

function phase(name) {
  runningPhase = name;
  phases.push({ name, elapsedMs: duration(started), timestamp: new Date().toISOString() });
  append('phases.jsonl', phases.at(-1));
}

function observeSockets(stage) {
  const text = execFileSync('netstat.exe',['-ano','-p','tcp'], { encoding:'utf8',windowsHide:true,timeout:8000 });
  const rows = text.split(/\r?\n/).map(line => line.trim().split(/\s+/)).filter(parts => parts[0] === 'TCP' && parts.length >= 5);
  const binding = rows.filter(parts => parts[3] === 'LISTENING' && parts[1].endsWith(':' + port));
  const ids = [...new Set(binding.map(parts => Number(parts[4])))];
  const owned = rows.filter(parts => Number(parts[4]) === requiredPid);
  const perNode = Object.fromEntries(nodes.map(name => {
    const { port, host } = settingsByNode[name];
    const sockets = owned.filter(parts => parts[2] === host + ':' + port || parts[2] === '[::ffff:' + host + ']:' + port);
    const states = sockets.reduce((out,parts) => ({ ...out,[parts[3]]: (out[parts[3]] ?? 0)+1 }),{});
    return [name,states];
  }));
  const point = {
    stage, timestamp: new Date().toISOString(), elapsedMs: duration(started), listenerPids: ids,
    bindings: binding.map(row => row[1]), backendCloudSockets: perNode
  };
  socketSamples.push(point);
  append('socket-samples.jsonl',point);
  assert.deepEqual(ids,[requiredPid], 'The listener count or backend process changed during the stability test.');
  return point;
}
const statsToCapture = [
  'Threads_connected','Threads_running','Max_used_connections','Connections','Aborted_clients','Aborted_connects',
  'Connection_errors_max_connections','Connection_errors_internal','Connection_errors_accept','Uptime'
];
async function fresh(node) {
  const mark = performance.now();
  let connection;
  try {
    connection = await mysql.createConnection(settingsByNode[node]);
    const connectMs = duration(mark);
    const [[basic]] = await connection.query({ sql:
      'SELECT CONNECTION_ID() AS observerId, @@session.wait_timeout AS sessionWaitTimeoutSeconds, @@global.wait_timeout AS globalWaitTimeoutSeconds, @@max_connections AS maxConnections, @@max_user_connections AS maxUserConnections, @@connect_timeout AS connectTimeoutSeconds, @@transaction_isolation AS isolationLevel',
      timeout: 6500 });
    const [[control]] = await connection.query({ sql: 'SELECT phase, offline_node AS offlineNode FROM recovery_control WHERE id = 1', timeout: 6500 });
    const [[pending]] = await connection.query({ sql: 'SELECT COUNT(*) AS pending FROM recovery_journal WHERE applied_at IS NULL', timeout: 6500 });
    const queryPlaceholders = statsToCapture.map(() => '?').join(', ');
    const [stats] = await connection.query({sql: 'SHOW GLOBAL STATUS WHERE Variable_name IN (' + queryPlaceholders + ')',timeout:6500},statsToCapture);
    let visibleConnections;
    try {
      const [poolRows] = await connection.query({sql:
        "SELECT COMMAND AS command, COUNT(*) AS count, MAX(TIME) AS maxSeconds FROM information_schema.PROCESSLIST WHERE DB = DATABASE() AND ID <> CONNECTION_ID() GROUP BY COMMAND",
        timeout:6500});
      visibleConnections = poolRows.map(row => ({...row,count:Number(row.count),maxSeconds:Number(row.maxSeconds)}));
    } catch (err) {
      visibleConnections = { errorCode: err.code || err.name };
    }
    const { observerId, ...server } = basic;
    const elapsedMs = duration(mark);
    return {
      node, success: true, connectMs, elapsedMs, ...server, ...control, pending: Number(pending.pending),
      globalStatus: Object.fromEntries(stats.map(row => [row.Variable_name, Number(row.Value)])),
      visibleConnections
    };
  } catch (err) {
    return { node, success: false, elapsedMs: duration(mark), errorCode:err.code || err.name, error:err.message };
  } finally {
    if (connection) await connection.end().catch(() => {});
  }
}
async function sampleDatabase(label, verify = true) {
  const result = { label, timestamp: new Date().toISOString(), elapsedMs: duration(started), nodes: await Promise.all(nodes.map(fresh)) };
  dbSamples.push(result);
  append('mysql-samples.jsonl',result);
  if (verify) assert(result.nodes.every(node => node.success && node.phase === 'HEALTHY' && node.offlineNode === null && node.pending === 0 && node.isolationLevel === 'REPEATABLE-READ'),
    'A fresh MySQL connection failed or a node was unhealthy, offline, or had pending recovery operations.');
  return result;
}

async function request(route, mode, group) {
  const now = new Date().toISOString();
  const mark = performance.now();
  const event = { route, mode, group, startedAt: now, elapsedFromStartMs: duration(started), status: null, ok: false };
  try {
    const response = await fetch(base + route, { method:'GET', redirect:'error', signal:AbortSignal.timeout(timeoutMs) });
    event.status = response.status;
    const body = await response.json();
    event.success = body.success;
    event.message = body.message;
    event.serverError = body.error;
    if (route === routes[0]) {
      event.nodes = pickHealth(body);
      event.recoveryPhase = body.recoveryPhase;
    } else {
      event.enabled = body.enabled;
      event.phase = body.phase;
      event.pendingCount = body.pendingCount;
      event.offlineNode = body.offlineNode;
    }
    event.ok = response.status === 200 && body.success === true && (
      route === routes[0] ? !body.recoveryPhase && nodes.every(node => body.nodes?.[node]?.online === true && body.nodes[node].isolationLevel === 'REPEATABLE-READ')
        : body.enabled === true && body.phase === 'HEALTHY' && body.offlineNode === null && body.pendingCount === 0
    );
  } catch (error) {
    event.errorCode = error.cause?.code || error.name || error.code;
    event.error = error.cause?.message || error.message;
    event.timedOut = error.name === 'TimeoutError' || /TIMEOUT|TIMEDOUT/.test(event.errorCode);
  }
  event.elapsedMs = duration(mark);
  lastAppResponse = performance.now();
  samples.push(event);
  append('http-requests.jsonl',event);
  if (!event.ok) {
    const info = event.status === null ? event.errorCode : 'HTTP ' + event.status + (event.serverError ? ' / ' + event.serverError : '');
    say('Failure on ' + route + ' during ' + group + ': ' + redact(info) + ' after ' + event.elapsedMs + ' ms.');
  }
  return event;
}
function requireSuccess(results) {
  const first = results.find(result => !result.ok);
  if (first) throw new Error(first.route + ' failed during ' + first.group + ' with ' +
    (first.status === null ? first.errorCode : 'HTTP ' + first.status + (first.serverError ? ' / ' + first.serverError : '')));
}
async function pair(mode, name) {
  for (const route of routes) requireSuccess([await request(route,mode,name)]);
}
async function burst(size,name,mode = 'concurrent') {
  const batch = Array.from({length:size},(_,i) => request(routes[i%routes.length],mode,name));
  requireSuccess(await Promise.all(batch));
}
async function idle(minimumMs, name) {
  const startedIdle = performance.now();
  const idleFrom = lastAppResponse;
  phase(name);
  say(name + ' started. No API requests for ' + Math.round(minimumMs/1000) + ' seconds.');
  await wait(minimumMs);
  const measured = duration(idleFrom);
  append('phases.jsonl',{ name:name + '-complete', plannedMs:minimumMs, actualWaitMs:duration(startedIdle), noApiRequestMs:measured, timestamp:new Date().toISOString() });
  return measured;
}
function aggregate(rows) {
  const latencies = rows.filter(row => row.ok).map(row => row.elapsedMs).sort((a,b) => a-b);
  const percentile = fraction => latencies.length ? latencies[Math.ceil(latencies.length * fraction) - 1] : null;
  const tally = rows.reduce((out,row) => {
    const key = row.status ?? row.errorCode;
    out[key] = (out[key] ?? 0) + 1;
    return out;
  }, {});
  return {
    requests: rows.length, passed: latencies.length, failed: rows.length-latencies.length,
    timeouts: rows.filter(row => row.timedOut).length,
    statusCodesAndErrors: tally, p50Ms:percentile(.5), p95Ms:percentile(.95), maxMs:percentile(1)
  };
}
const report = {
  startedAt:startIso, expectedListenerPid:requiredPid, requestTimeoutMs:timeoutMs,
  idlePeriods:[], phases, notes:[
    'Only GET requests reached the local backend. Direct database probes used read-only SQL.',
    'Socket counts are process-level samples. They distinguish cloud endpoints, not the two application pools that share Hera.',
    'MySQL global counters include other clients. The process list can be restricted to sessions visible to the authenticated account.'
  ]
};

async function run() {
  save('listener.json',listener);
  console.log('Results directory: ' + folder);
  try {
    observeSockets('start');
    await sampleDatabase('before-load');
    phase('sequential');
    for (let index=1;index<=6;index++) {
      await pair('sequential','start-' + index);
      if(index<6) await wait(2000);
    }
    say('Sequential baseline passed with 12 requests.');
    observeSockets('before-first-bursts');
    phase('concurrent');
    for (const size of [4,8,16]) {
      await burst(size,'early-' + size);
      await wait(1000);
    }
    observeSockets('after-first-bursts');
    await sampleDatabase('after-first-bursts');
    say('Concurrent bursts of 4, 8, and 16 passed.');
    report.idlePeriods.push({ name:'short-idle', noApiRequestMs:await idle(60000,'short-idle') });
    phase('after-short-idle');
    await pair('post-idle','wake-after-short-idle');
    await burst(4,'wake-short-burst','post-idle');
    observeSockets('after-short-idle');
    await sampleDatabase('after-short-idle');
    say('First requests after the short idle passed.');
    phase('paced-sequential');
    for (let index=1;index<=6;index++) {
      await pair('sequential','paced-' + index);
      if(index<6) await wait(5000);
    }
    observeSockets('before-long-idle');
    for (let cycle = 1; cycle <= 2; cycle++) {
      const idleName = 'extended-idle-' + cycle;
      report.idlePeriods.push({ name:idleName, noApiRequestMs:await idle(235000,idleName) });
      phase('after-' + idleName);
      await pair('post-idle','wake-' + cycle);
      await burst(8,'wake-burst-' + cycle,'post-idle');
      observeSockets('after-' + idleName);
      await sampleDatabase('after-' + idleName);
      say('Extended idle cycle ' + cycle + ' passed, including the concurrent wake-up burst.');
    }
    phase('final-concurrent');
    for (const size of [8,16]) {
      await burst(size,'late-' + size);
      await wait(1000);
    }
    observeSockets('after-final-bursts');
    phase('final-sequential');
    await wait(3000);
    await pair('sequential','final');
    observeSockets('finish');
    const finalNodes = await sampleDatabase('finish');
    report.finalNodes = finalNodes.nodes.map(({node,phase,offlineNode,pending,isolationLevel}) => ({node,phase,offlineNode,pending,isolationLevel}));
    const observationLength = samples.at(-1).elapsedFromStartMs + samples.at(-1).elapsedMs - samples[0].elapsedFromStartMs;
    assert(observationLength >= 300000,'The API observation window did not reach five minutes.');
    report.outcome = 'PASS';
  } catch (error) {
    report.outcome = 'STOPPED';
    report.failure = { phase:runningPhase, message: error.message, elapsedMs:duration(started) };
    say('Stopping the regular workload for manual review.');
    try { observeSockets('failure'); } catch (inspectionError) { report.listenerInspectionError = inspectionError.message; }
    try { report.failureFreshMySql = await sampleDatabase('immediately-after-failure',false); }
    catch (inspectionError) { report.directProbeError = inspectionError.message; }
    if (report.failureFreshMySql) {
      report.finalNodes = report.failureFreshMySql.nodes.map(({node,phase,offlineNode,pending,isolationLevel,errorCode}) => ({node,phase,offlineNode,pending,isolationLevel,errorCode}));
    }
    process.exitCode = 1;
  } finally {
    report.finishedAt = new Date().toISOString();
    report.totalElapsedMs = duration(started);
    report.observationWindowMs = samples.length ?
      Math.round(Math.max(...samples.map(row => row.elapsedFromStartMs + row.elapsedMs)) - samples[0].elapsedFromStartMs) : 0;
    report.http = aggregate(samples);
    report.byEndpoint = Object.fromEntries(routes.map(route => [route,aggregate(samples.filter(row => row.route === route))]));
    report.byMode = Object.fromEntries([...new Set(samples.map(row => row.mode))].map(mode => [mode,aggregate(samples.filter(row => row.mode === mode))]));
    report.socketSamples = socketSamples;
    report.mysqlSamplingLabels = dbSamples.map(sample => sample.label);
    save('summary.json', report);
    console.log(JSON.stringify({ outcome:report.outcome, failure:report.failure, observationWindowMs:report.observationWindowMs,
      http:report.http, finalNodes:report.finalNodes, resultsDirectory:folder },(_,field) => redact(field)));
  }
}
run().catch(error => { console.error(redact(error.message)); process.exitCode = 1; });
