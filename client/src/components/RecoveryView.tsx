import { useEffect, useState } from 'react';
import { changeRecoveryState, fetchRecoveryStatus, inspectStopRecord, updateServiceRecord } from '../api/railwayApi';
import type { RecoveryStatus, ReplicaVerification, ShardName } from '../types/railway';

const NODES: ShardName[] = ['Hera', 'Artemis', 'Athena'];
const SCENARIOS = [
  ['Shard → Hera fails', 'Make Hera unavailable, then update a record on its owning shard.'],
  ['Hera recovers', 'Replay the queued writes from Artemis and Athena.'],
  ['Hera → shard fails', 'Make the owning shard unavailable, then update the record on Hera.'],
  ['Shard recovers', 'Replay the queued writes to the returning shard.'],
];

interface RecoveryViewProps {
  onBackToTimetable: () => void;
  onStateChange: () => void;
}

export function RecoveryView({ onBackToTimetable, onStateChange }: RecoveryViewProps) {
  const [status, setStatus] = useState<RecoveryStatus | null>(null);
  const [node, setNode] = useState<ShardName>('Hera');
  const [token, setToken] = useState('');
  const [stop, setStop] = useState('');
  const [stationCode, setStationCode] = useState('');
  const [inspection, setInspection] = useState<ReplicaVerification | null>(null);
  const [error, setError] = useState('');
  const [message, setMessage] = useState('');
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    const controller = new AbortController();
    fetchRecoveryStatus(controller.signal).then(setStatus).catch((err: unknown) => {
      if (!controller.signal.aborted) setError(err instanceof Error ? err.message : 'Status is unavailable.');
    });
    return () => controller.abort();
  }, []);

  async function run(action: () => Promise<void>) {
    setBusy(true);
    setError('');
    setMessage('');
    try {
      await action();
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Recovery action failed.');
    } finally {
      setBusy(false);
    }
  }

  function getStopId() {
    const id = Number(stop);
    if (!Number.isSafeInteger(id) || id <= 0) throw new Error('Enter a valid test stop ID.');
    return id;
  }

  async function operate(action: 'switchover' | 'replay', limit = 100) {
    const result = await changeRecoveryState(token, action, action === 'switchover' ? { offlineNode: node } : { limit });
    setStatus(result);
    const verified = result.verifiedWrites ?? 0;
    setMessage(action === 'switchover'
      ? `Simulated outage started for ${node}.`
      : `${verified} ${verified === 1 ? 'write' : 'writes'} verified. ${result.pendingCount} pending.`);
    onStateChange();
    if (inspection) setInspection(await inspectStopRecord(inspection.stopId));
  }

  async function writeTestRecord() {
    const id = getStopId();
    const before = await inspectStopRecord(id);
    const fragment = before.replicas.Artemis.row ? 'Artemis' : before.replicas.Athena.row ? 'Athena' : null;
    if (status?.offlineNode === 'Hera' && !fragment) throw new Error('The selected test record was not found on either shard.');
    if (status?.offlineNode !== 'Hera' && before.expectedFragment !== status?.offlineNode) {
      throw new Error('Select a test record owned by the unavailable shard.');
    }
    const result = await updateServiceRecord(id, {
      station_code: stationCode.trim(),
      originNode: status?.offlineNode === 'Hera' ? fragment ?? 'Hera' : 'Hera',
      isolationLevel: 'REPEATABLE READ',
    });
    if (!result.success) throw new Error(result.message || 'The test write failed.');
    setInspection(result.verification);
    setStatus(await fetchRecoveryStatus());
    setMessage(result.message || 'Test write completed.');
  }

  const controlsEnabled = Boolean(status?.enabled && token.trim() && !busy);
  const canReplay = status?.phase !== 'HEALTHY' || Boolean(status?.pendingCount);
  const phaseLabel = status?.phase === 'HEALTHY' && status.pendingCount > 0 ? 'Replication pending' : status?.phase;

  return (
    <>
      <div className="page-header">
        <div>
          <h1 className="page-title">Global Failure &amp; Recovery</h1>
          <p className="page-subtitle">Simulate a node outage, write through the surviving replica, and verify catch-up.</p>
        </div>
        <button type="button" className="btn-secondary" onClick={onBackToTimetable}>Return to Service Timetable</button>
      </div>

      <section className="module-panel" aria-label="Recovery controls">
        <div className="module-status-row" role="status">
          <span>{status ? status.enabled ? phaseLabel : 'Recovery controls are disabled' : 'Loading recovery status'}</span>
          <span>{status ? `${status.pendingCount} pending ${status.pendingCount === 1 ? 'write' : 'writes'}` : ''}</span>
        </div>
        {error && <div className="status-banner" role="alert">{error}</div>}
        {message && <p className="cc-isolation-note" role="status">{message}</p>}
        <div className="cc-controls-row">
          {NODES.map((name) => (
            <span key={name} className={`shard-badge ${name.toLowerCase()}`}>{name} · {status?.enabled ? status.nodes[name] : 'Unknown'}</span>
          ))}
          <button type="button" className="btn-secondary" disabled={busy} onClick={() => void run(async () => setStatus(await fetchRecoveryStatus()))}>Refresh</button>
        </div>
        {status?.enabled && (
          <div className="cc-controls-row">
            <label className="cc-inline-input">
              Operator token
              <input className="input-control" type="password" autoComplete="off" value={token} onChange={(event) => setToken(event.target.value)} />
            </label>
            <label className="cc-inline-input">
              Node to simulate
              <select className="input-control" value={node} onChange={(event) => setNode(event.target.value as ShardName)}>
                {NODES.map((name) => <option key={name}>{name}</option>)}
              </select>
            </label>
            <button type="button" className="btn-primary" disabled={!controlsEnabled || status.phase !== 'HEALTHY' || status.pendingCount > 0} onClick={() => void run(() => operate('switchover'))}>
              Simulate outage
            </button>
            <button type="button" className="btn-secondary" disabled={!controlsEnabled || !canReplay} onClick={() => void run(() => operate('replay', 1))}>
              Replay one write
            </button>
            <button type="button" className="btn-secondary" disabled={!controlsEnabled || !canReplay} onClick={() => void run(() => operate('replay'))}>
              Replay batch
            </button>
          </div>
        )}
      </section>

      <section className="module-panel" aria-label="Verify a test record">
        <h2 className="cc-section-title">Test record</h2>
        <div className="cc-controls-row">
          <label className="cc-inline-input">Stop ID<input className="input-control" inputMode="numeric" value={stop} onChange={(event) => setStop(event.target.value)} /></label>
          <label className="cc-inline-input">Station code<input className="input-control" maxLength={20} value={stationCode} onChange={(event) => setStationCode(event.target.value)} /></label>
          <button type="button" className="btn-secondary" disabled={busy || !stop} onClick={() => void run(async () => setInspection(await inspectStopRecord(getStopId())))}>Inspect replicas</button>
          <button type="button" className="btn-primary" disabled={!controlsEnabled || status?.phase !== 'DEGRADED' || !stop || !stationCode.trim()} onClick={() => void run(writeTestRecord)}>Update test record</button>
        </div>
        {inspection && (
          <table className="case-table">
            <caption>Stop {inspection.stopId} · {inspection.consistent ? 'Replicas consistent' : 'Replica agreement not verified'}</caption>
            <thead><tr><th scope="col">Node</th><th scope="col">Station code</th></tr></thead>
            <tbody>
              {NODES.map((name) => {
                const replica = inspection.replicas[name];
                return <tr key={name}><th scope="row">{name}</th><td>{replica.reachable ? replica.row?.station_code ?? '—' : 'Unavailable'}</td></tr>;
              })}
            </tbody>
          </table>
        )}
      </section>

      {!!status?.pending.length && (
        <section className="module-panel" aria-label="Pending writes">
          <h2 className="cc-section-title">Pending writes</h2>
          <table className="case-table">
            <thead><tr><th scope="col">Operation ID</th><th scope="col">Stop ID</th><th scope="col">Source</th><th scope="col">Target</th></tr></thead>
            <tbody>{status.pending.map((entry) => (
              <tr key={`${entry.operationId}-${entry.targetNode}`}><td className="mono-cell">{entry.operationId}</td><td>{entry.stopId}</td><td>{entry.sourceNode}</td><td>{entry.targetNode}</td></tr>
            ))}</tbody>
          </table>
        </section>
      )}

      <section className="module-panel" aria-label="Recovery scenarios">
        <h2 className="cc-section-title">Recovery scenarios</h2>
        <ol>{SCENARIOS.map(([title, detail]) => <li key={title}><strong>{title}</strong> · {detail}</li>)}</ol>
      </section>
    </>
  );
}
