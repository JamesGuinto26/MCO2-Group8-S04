import { useCallback, useEffect, useState } from 'react';
import {
  ApiError,
  createServiceRecord,
  deleteServiceRecord,
  fetchSampleRecords,
  inspectStopRecord,
  readServiceRecord,
  restoreStopRecord,
  runConcurrencySimulation,
  updateServiceRecord,
} from '../api/railwayApi';
import type {
  CrudTransactionResponse,
  IsolationLevel,
  RailwayService,
  ReplicaVerification,
  ShardName,
  SimulationCaseId,
  SimulationResponse,
  SimulationTxConfig,
  TxOperation,
} from '../types/railway';

interface ConcurrencyControlViewProps {
  initialStopId?: number | null;
  onShardsActive: (shards: ShardName[]) => void;
}

const ISOLATION_NOTES: Record<IsolationLevel, string> = {
  'REPEATABLE READ':
    'Recommended (MySQL InnoDB default): MVCC snapshot prevents dirty & non-repeatable reads without blocking concurrent readers.',
  'READ COMMITTED':
    'Prevents dirty reads and disables gap locks for higher write throughput, but concurrent reads can see newly committed values (non-repeatable read).',
  'READ UNCOMMITTED':
    'Highest concurrency, lowest safety: concurrent readers can observe uncommitted dirty writes in flight.',
  SERIALIZABLE:
    'Strictest lock-based isolation: every SELECT acquires a shared lock, forcing readers and writers to block each other.',
};

function getOwningFragment(serviceDate?: string): 'Artemis' | 'Athena' {
  if (serviceDate && serviceDate >= '2023-07-01') return 'Athena';
  return 'Artemis';
}

function buildCasePreset(
  caseId: Exclude<SimulationCaseId, 'custom'>,
  fragment: 'Artemis' | 'Athena',
  baseRow?: RailwayService | null
): SimulationTxConfig[] {
  const baseStation = baseRow?.station_code || 'RTD';
  const baseType = baseRow?.service_type || 'Intercity';

  if (caseId === 'case1') {
    return [
      { txId: 'Tx1', originNode: 'Hera', operation: 'READ', startOffsetMs: 0 },
      { txId: 'Tx2', originNode: fragment, operation: 'READ', startOffsetMs: 0 },
      {
        txId: 'Tx3',
        originNode: fragment === 'Artemis' ? 'Athena' : 'Artemis',
        operation: 'READ',
        startOffsetMs: 0,
      },
    ];
  }

  if (caseId === 'case2') {
    return [
      {
        txId: 'Tx1',
        originNode: fragment,
        operation: 'UPDATE',
        startOffsetMs: 0,
        holdMs: 900,
        payload: {
          station_code: baseStation === 'C2_M' ? 'C2_N' : 'C2_M',
          service_type: baseType,
        },
      },
      {
        txId: 'Tx2',
        originNode: 'Hera',
        operation: 'READ',
        startOffsetMs: 200,
        secondReadDelayMs: 1100,
      },
      {
        txId: 'Tx3',
        originNode: fragment === 'Artemis' ? 'Athena' : 'Artemis',
        operation: 'READ',
        startOffsetMs: 250,
        secondReadDelayMs: 1100,
      },
    ];
  }

  return [
    {
      txId: 'Tx1',
      originNode: 'Hera',
      operation: 'UPDATE',
      startOffsetMs: 0,
      holdMs: 700,
      payload: { station_code: 'WR_H', service_type: baseType },
    },
    {
      txId: 'Tx2',
      originNode: fragment,
      operation: 'UPDATE',
      startOffsetMs: 0,
      holdMs: 250,
      payload: { station_code: 'WR_F', service_type: baseType },
    },
  ];
}

export function ConcurrencyControlView({
  initialStopId,
  onShardsActive,
}: ConcurrencyControlViewProps) {
  const [subMode, setSubMode] = useState<'simulator' | 'manual'>('simulator');
  const [isolationLevel, setIsolationLevel] = useState<IsolationLevel>('REPEATABLE READ');
  const [caseType, setCaseType] = useState<SimulationCaseId>('case1');

  const [samples, setSamples] = useState<{ h1: RailwayService[]; h2: RailwayService[] }>({
    h1: [],
    h2: [],
  });
  const [stopIdInput, setStopIdInput] = useState<string>(
    initialStopId ? String(initialStopId) : ''
  );
  const [inspection, setInspection] = useState<ReplicaVerification | null>(null);
  const [transactions, setTransactions] = useState<SimulationTxConfig[]>(() =>
    buildCasePreset('case1', 'Artemis')
  );

  const [simResult, setSimResult] = useState<SimulationResponse | null>(null);
  const [savedRestoreTarget, setSavedRestoreTarget] = useState<{
    stopId: number;
    snapshot: RailwayService | null;
  } | null>(null);

  const [loading, setLoading] = useState(false);
  const [restoring, setRestoring] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [copiedReport, setCopiedReport] = useState(false);

  // Manual CRUD state
  const [manualOrigin, setManualOrigin] = useState<ShardName>('Artemis');
  const [manualOp, setManualOp] = useState<TxOperation>('UPDATE');
  const [manualStopId, setManualStopId] = useState<string>('999999001');
  const [manualServiceId, setManualServiceId] = useState<string>('777001');
  const [manualDate, setManualDate] = useState<string>('2023-03-15');
  const [manualType, setManualType] = useState<string>('Intercity');
  const [manualStation, setManualStation] = useState<string>('MAN1');
  const [manualHoldMs, setManualHoldMs] = useState<number>(0);
  const [manualResult, setManualResult] = useState<CrudTransactionResponse | null>(null);

  const handleInspect = useCallback(
    async (targetId: number, applyCase?: SimulationCaseId) => {
      setError(null);
      try {
        const res = await inspectStopRecord(targetId);
        setInspection(res);
        const heraRow = res.replicas.Hera.row;
        const activeFrag = getOwningFragment(heraRow?.service_date);
        onShardsActive(['Hera', activeFrag]);
        if (applyCase && applyCase !== 'custom') {
          setTransactions(buildCasePreset(applyCase, activeFrag, heraRow));
        }
      } catch (err) {
        setError(err instanceof ApiError ? err.message : 'Failed to inspect stop_id replicas.');
      }
    },
    [onShardsActive]
  );

  useEffect(() => {
    const controller = new AbortController();
    fetchSampleRecords(controller.signal)
      .then((res) => {
        setSamples(res.samples);
        const defaultId = initialStopId || res.samples.h1[0]?.stop_id;
        if (defaultId) {
          setStopIdInput(String(defaultId));
          void handleInspect(defaultId, 'case1');
        }
      })
      .catch((err: unknown) => {
        if ((err as Error).name === 'AbortError') return;
        setError(err instanceof Error ? err.message : 'Failed to load sample records.');
      });
    return () => controller.abort();
  }, [initialStopId, handleInspect]);

  const handleSelectCase = (nextCase: Exclude<SimulationCaseId, 'custom'>) => {
    setCaseType(nextCase);
    const heraRow = inspection?.replicas.Hera.row;
    const frag = getOwningFragment(heraRow?.service_date);
    setTransactions(buildCasePreset(nextCase, frag, heraRow));
  };

  const handlePickSample = (row: RailwayService) => {
    setStopIdInput(String(row.stop_id));
    setSimResult(null);
    const targetCase = caseType === 'custom' ? 'case1' : caseType;
    void handleInspect(row.stop_id, targetCase);
  };

  const updateTx = (idx: number, patch: Partial<SimulationTxConfig>) => {
    setCaseType('custom');
    setTransactions((prev) =>
      prev.map((tx, i) => (i === idx ? { ...tx, ...patch } : tx))
    );
  };

  const updateTxPayload = (
    idx: number,
    patch: Partial<NonNullable<SimulationTxConfig['payload']>>
  ) => {
    setCaseType('custom');
    setTransactions((prev) =>
      prev.map((tx, i) =>
        i === idx ? { ...tx, payload: { ...(tx.payload || {}), ...patch } } : tx
      )
    );
  };

  const handleRunSimulation = async () => {
    const numericId = Number(stopIdInput);
    if (!Number.isInteger(numericId) || numericId <= 0) {
      setError('Enter a valid positive integer stop_id.');
      return;
    }

    setLoading(true);
    setError(null);
    setCopiedReport(false);

    try {
      const res = await runConcurrencySimulation({
        caseType,
        stopId: numericId,
        isolationLevel,
        transactions,
      });
      setSimResult(res);
      setInspection(res.afterState);
      setSavedRestoreTarget({
        stopId: res.stopId,
        snapshot: res.beforeState.replicas.Hera.row,
      });
      const frag = res.afterState.expectedFragment;
      onShardsActive(frag ? ['Hera', frag] : ['Hera', 'Artemis', 'Athena']);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Simulation execution failed.');
    } finally {
      setLoading(false);
    }
  };

  const handleRestore = async () => {
    if (!savedRestoreTarget) return;
    setRestoring(true);
    setError(null);
    try {
      const res = await restoreStopRecord(savedRestoreTarget);
      setInspection(res.verification);
      setSavedRestoreTarget(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to restore record.');
    } finally {
      setRestoring(false);
    }
  };

  const handleCopyReport = async () => {
    if (!simResult) return;
    const lines = [
      `### Simulation Report (${simResult.caseType.toUpperCase()} · ${simResult.isolationLevel})`,
      `- **stop_id:** \`${simResult.stopId}\``,
      `- **Total Duration:** ${simResult.totalDurationMs} ms`,
      `- **Consistency Verdict:** ${simResult.afterState.consistent ? 'CONSISTENT' : 'INCONSISTENT'}`,
      '',
      '| Tx | Origin | Target | Operation | Status | Lock Wait | Duration | Replicated To |',
      '|---|---|---|---|---|---|---|---|',
      ...simResult.transactions.map(
        (t) =>
          `| ${t.txId} | ${t.originNode} | ${t.targetNode} | ${t.operation} | ${t.status} | ${t.lockWaitMs}ms | ${t.durationMs}ms | ${t.replicatedTo.join(', ') || '—'} |`
      ),
      '',
      '**Findings:**',
      ...simResult.analysis.map((a) => `- ${a}`),
    ];
    await navigator.clipboard.writeText(lines.join('\n'));
    setCopiedReport(true);
    setTimeout(() => setCopiedReport(false), 2000);
  };

  const handleRunManualCrud = async (e: React.FormEvent) => {
    e.preventDefault();
    const numericId = Number(manualStopId);
    if (!Number.isInteger(numericId) || numericId <= 0) {
      setError('Enter a valid positive integer stop_id.');
      return;
    }

    setLoading(true);
    setError(null);
    try {
      let res: CrudTransactionResponse;
      if (manualOp === 'READ') {
        res = await readServiceRecord(numericId, manualOrigin, isolationLevel);
      } else if (manualOp === 'INSERT') {
        res = await createServiceRecord({
          stop_id: numericId,
          service_id: Number(manualServiceId),
          service_date: manualDate,
          service_type: manualType,
          station_code: manualStation,
          originNode: manualOrigin,
          isolationLevel,
          holdMs: manualHoldMs,
        });
      } else if (manualOp === 'UPDATE') {
        res = await updateServiceRecord(numericId, {
          service_id: manualServiceId ? Number(manualServiceId) : undefined,
          service_date: manualDate || undefined,
          service_type: manualType || undefined,
          station_code: manualStation || undefined,
          originNode: manualOrigin,
          isolationLevel,
          holdMs: manualHoldMs,
        });
      } else {
        res = await deleteServiceRecord(numericId, {
          originNode: manualOrigin,
          isolationLevel,
          holdMs: manualHoldMs,
        });
      }

      setManualResult(res);
      setInspection(res.verification);
      if (!res.success && res.message) {
        setError(res.message);
      }
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Transaction failed.');
    } finally {
      setLoading(false);
    }
  };

  const activeVerification = inspection || simResult?.afterState || null;
  const maxTimelineMs = Math.max(100, simResult?.totalDurationMs || 100);

  return (
    <>
      <div className="page-header">
        <div>
          <h1 className="page-title">Concurrency Control &amp; Consistency</h1>
          <p className="page-subtitle">
            Eager Update-Anywhere with Hera-first canonical 2PL and bidirectional replication across Hera, Artemis, and Athena.
          </p>
        </div>

        <div className="preset-group" role="tablist" aria-label="Concurrency tool mode">
          <button
            type="button"
            role="tab"
            aria-selected={subMode === 'simulator'}
            className={`preset-btn${subMode === 'simulator' ? ' is-active' : ''}`}
            onClick={() => setSubMode('simulator')}
          >
            Simulation Lab (Cases #1–#3)
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={subMode === 'manual'}
            className={`preset-btn${subMode === 'manual' ? ' is-active' : ''}`}
            onClick={() => setSubMode('manual')}
          >
            Live Manual CRUD
          </button>
        </div>
      </div>

      {/* Shared Isolation Level & Target Stop Controls */}
      <section className="cc-controls-card">
        <div className="cc-controls-row">
          <div className="field">
            <label htmlFor="cc-isolation">Isolation Level</label>
            <select
              id="cc-isolation"
              className="input-control"
              value={isolationLevel}
              onChange={(e) => setIsolationLevel(e.target.value as IsolationLevel)}
            >
              <option value="REPEATABLE READ">REPEATABLE READ (Recommended)</option>
              <option value="READ COMMITTED">READ COMMITTED</option>
              <option value="READ UNCOMMITTED">READ UNCOMMITTED</option>
              <option value="SERIALIZABLE">SERIALIZABLE</option>
            </select>
          </div>

          {subMode === 'simulator' && (
            <>
              <div className="field">
                <label htmlFor="cc-stop-id">Target stop_id</label>
                <div className="cc-inline-input">
                  <input
                    id="cc-stop-id"
                    type="number"
                    className="input-control"
                    value={stopIdInput}
                    onChange={(e) => setStopIdInput(e.target.value)}
                    placeholder="e.g. 93067918"
                  />
                  <button
                    type="button"
                    className="btn-secondary"
                    style={{ height: '36px' }}
                    onClick={() => {
                      const id = Number(stopIdInput);
                      if (Number.isInteger(id) && id > 0) void handleInspect(id);
                    }}
                  >
                    Inspect
                  </button>
                </div>
              </div>

              <div className="field">
                <label>Sample Records</label>
                <div className="preset-group">
                  {samples.h1[0] && (
                    <button
                      type="button"
                      className="preset-btn"
                      onClick={() => handlePickSample(samples.h1[0])}
                    >
                      H1 Sample · Artemis ({samples.h1[0].stop_id})
                    </button>
                  )}
                  {samples.h2[0] && (
                    <button
                      type="button"
                      className="preset-btn"
                      onClick={() => handlePickSample(samples.h2[0])}
                    >
                      H2 Sample · Athena ({samples.h2[0].stop_id})
                    </button>
                  )}
                </div>
              </div>
            </>
          )}
        </div>
        <p className="cc-isolation-note">{ISOLATION_NOTES[isolationLevel]}</p>
      </section>

      {error && (
        <div className="status-banner" role="alert">
          <div className="status-banner-text">
            <strong>Operation Error</strong>
            <span className="status-banner-detail">{error}</span>
          </div>
        </div>
      )}

      {subMode === 'simulator' ? (
        <>
          {/* Case Preset & Roster */}
          <section className="module-panel">
            <div className="cc-panel-header">
              <div className="preset-group" role="group" aria-label="Concurrency test cases">
                <button
                  type="button"
                  className={`preset-btn${caseType === 'case1' ? ' is-active' : ''}`}
                  onClick={() => handleSelectCase('case1')}
                >
                  Case #1: Concurrent Reads
                </button>
                <button
                  type="button"
                  className={`preset-btn${caseType === 'case2' ? ' is-active' : ''}`}
                  onClick={() => handleSelectCase('case2')}
                >
                  Case #2: Mixed Read / Write
                </button>
                <button
                  type="button"
                  className={`preset-btn${caseType === 'case3' ? ' is-active' : ''}`}
                  onClick={() => handleSelectCase('case3')}
                >
                  Case #3: Concurrent Writes
                </button>
              </div>

              <div className="preset-group">
                {savedRestoreTarget && (
                  <button
                    type="button"
                    className="btn-secondary"
                    disabled={restoring || loading}
                    onClick={() => void handleRestore()}
                  >
                    {restoring ? 'Restoring...' : 'Restore Original Record'}
                  </button>
                )}
                <button
                  type="button"
                  className="btn-primary"
                  disabled={loading}
                  onClick={() => void handleRunSimulation()}
                >
                  {loading ? 'Executing Concurrent Txs...' : 'Run Simulation'}
                </button>
              </div>
            </div>

            <div className="table-scroll">
              <table className="case-table">
                <thead>
                  <tr>
                    <th>Tx ID</th>
                    <th>Origin Node</th>
                    <th>Operation</th>
                    <th>Start Offset (ms)</th>
                    <th>Hold / Re-Read (ms)</th>
                    <th>Write Payload (station_code / service_type)</th>
                  </tr>
                </thead>
                <tbody>
                  {transactions.map((tx, idx) => (
                    <tr key={tx.txId}>
                      <td className="mono-cell">
                        <strong>{tx.txId}</strong>
                      </td>
                      <td>
                        <select
                          className="input-control cc-compact-input"
                          value={tx.originNode}
                          onChange={(e) =>
                            updateTx(idx, { originNode: e.target.value as ShardName })
                          }
                        >
                          <option value="Hera">Hera (Central)</option>
                          <option value="Artemis">Artemis (H1)</option>
                          <option value="Athena">Athena (H2)</option>
                        </select>
                      </td>
                      <td>
                        <select
                          className="input-control cc-compact-input"
                          value={tx.operation}
                          onChange={(e) =>
                            updateTx(idx, { operation: e.target.value as TxOperation })
                          }
                        >
                          <option value="READ">READ</option>
                          <option value="UPDATE">UPDATE</option>
                          <option value="DELETE">DELETE</option>
                        </select>
                      </td>
                      <td>
                        <input
                          type="number"
                          min={0}
                          max={3000}
                          step={50}
                          className="input-control cc-compact-input"
                          style={{ width: '96px' }}
                          value={tx.startOffsetMs}
                          onChange={(e) =>
                            updateTx(idx, { startOffsetMs: Number(e.target.value) })
                          }
                        />
                      </td>
                      <td>
                        {tx.operation === 'READ' ? (
                          <input
                            type="number"
                            min={0}
                            max={5000}
                            step={100}
                            title="Delay before 2nd READ inside the same transaction"
                            className="input-control cc-compact-input"
                            style={{ width: '108px' }}
                            value={tx.secondReadDelayMs ?? 0}
                            onChange={(e) =>
                              updateTx(idx, { secondReadDelayMs: Number(e.target.value) })
                            }
                          />
                        ) : (
                          <input
                            type="number"
                            min={0}
                            max={5000}
                            step={100}
                            title="Hold uncommitted lock before COMMIT"
                            className="input-control cc-compact-input"
                            style={{ width: '108px' }}
                            value={tx.holdMs ?? 0}
                            onChange={(e) =>
                              updateTx(idx, { holdMs: Number(e.target.value) })
                            }
                          />
                        )}
                      </td>
                      <td>
                        {tx.operation === 'UPDATE' ? (
                          <div className="cc-inline-input">
                            <input
                              type="text"
                              className="input-control cc-compact-input"
                              style={{ width: '92px' }}
                              placeholder="station"
                              value={tx.payload?.station_code ?? ''}
                              onChange={(e) =>
                                updateTxPayload(idx, { station_code: e.target.value })
                              }
                            />
                            <input
                              type="text"
                              className="input-control cc-compact-input"
                              style={{ width: '116px' }}
                              placeholder="service_type"
                              value={tx.payload?.service_type ?? ''}
                              onChange={(e) =>
                                updateTxPayload(idx, { service_type: e.target.value })
                              }
                            />
                          </div>
                        ) : (
                          <span className="shard-meta">—</span>
                        )}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </section>

          {/* Simulation Results: Timeline & Outcomes */}
          {simResult && (
            <section className="module-panel">
              <div className="cc-panel-header">
                <div>
                  <h2 className="cc-section-title">
                    Execution Timeline &amp; Transaction Outcomes ({simResult.totalDurationMs} ms)
                  </h2>
                  <p className="page-subtitle">
                    {simResult.analysis.join(' ')}
                  </p>
                </div>
                <button type="button" className="btn-secondary" onClick={() => void handleCopyReport()}>
                  {copiedReport ? 'Copied Markdown!' : 'Copy Markdown Report'}
                </button>
              </div>

              {/* Gantt Swimlanes */}
              <div className="tl-container">
                {simResult.transactions.map((tx) => {
                  const startPct = ((tx.startedAtMs || 0) / maxTimelineMs) * 100;
                  const waitPct = Math.min(
                    100 - startPct,
                    ((tx.lockWaitMs || 0) / maxTimelineMs) * 100
                  );
                  const totalPct = Math.max(
                    3,
                    Math.min(100 - startPct, (tx.durationMs / maxTimelineMs) * 100)
                  );
                  const activePct = Math.max(2, totalPct - waitPct);

                  return (
                    <div key={tx.txId} className="tl-row">
                      <div className="tl-label">
                        <strong>{tx.txId}</strong>
                        <span>
                          {tx.originNode} · {tx.operation}
                        </span>
                      </div>
                      <div className="tl-track">
                        <div
                          className="tl-spacer"
                          style={{ width: `${startPct}%` }}
                        />
                        {waitPct > 0 && (
                          <div
                            className="tl-bar tl-bar-wait"
                            style={{ width: `${waitPct}%` }}
                            title={`Blocked waiting for lock: ${tx.lockWaitMs}ms`}
                          />
                        )}
                        <div
                          className={`tl-bar ${
                            tx.status === 'COMMITTED' ? 'tl-bar-commit' : 'tl-bar-err'
                          }`}
                          style={{ width: `${activePct}%` }}
                          title={`Active execution: ${tx.durationMs}ms (${tx.status})`}
                        />
                      </div>
                      <div className="tl-meta mono-cell">
                        {tx.status === 'COMMITTED' ? 'COMMIT' : 'ROLLBACK'} · {tx.durationMs}ms
                        {tx.lockWaitMs > 0 ? ` (wait ${tx.lockWaitMs}ms)` : ''}
                      </div>
                    </div>
                  );
                })}
              </div>

              {/* Chronological Event Log */}
              <div className="table-scroll">
                <table className="case-table">
                  <thead>
                    <tr>
                      <th>t + ms</th>
                      <th>Tx</th>
                      <th>Route</th>
                      <th>Phase</th>
                      <th>Details</th>
                    </tr>
                  </thead>
                  <tbody>
                    {simResult.timeline.map((ev, idx) => (
                      <tr key={`${ev.txId}-${ev.phase}-${idx}`}>
                        <td className="mono-cell">{ev.tMs}ms</td>
                        <td className="mono-cell">
                          <strong>{ev.txId}</strong>
                        </td>
                        <td className="mono-cell">
                          {ev.originNode === ev.targetNode
                            ? ev.originNode
                            : `${ev.originNode} → ${ev.targetNode}`}
                        </td>
                        <td>
                          <span className="type-pill">{ev.phase}</span>
                        </td>
                        <td>{ev.detail}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </section>
          )}
        </>
      ) : (
        /* Live Manual CRUD Mode */
        <section className="module-panel">
          <form className="cc-manual-form" onSubmit={(e) => void handleRunManualCrud(e)}>
            <div className="query-fields">
              <div className="field">
                <label htmlFor="m-origin">Origin Node</label>
                <select
                  id="m-origin"
                  className="input-control"
                  value={manualOrigin}
                  onChange={(e) => setManualOrigin(e.target.value as ShardName)}
                >
                  <option value="Hera">Hera (Central)</option>
                  <option value="Artemis">Artemis (H1)</option>
                  <option value="Athena">Athena (H2)</option>
                </select>
              </div>
              <div className="field">
                <label htmlFor="m-op">Operation</label>
                <select
                  id="m-op"
                  className="input-control"
                  value={manualOp}
                  onChange={(e) => setManualOp(e.target.value as TxOperation)}
                >
                  <option value="READ">READ</option>
                  <option value="INSERT">INSERT</option>
                  <option value="UPDATE">UPDATE</option>
                  <option value="DELETE">DELETE</option>
                </select>
              </div>
              <div className="field">
                <label htmlFor="m-stop">stop_id</label>
                <input
                  id="m-stop"
                  type="number"
                  className="input-control"
                  value={manualStopId}
                  onChange={(e) => setManualStopId(e.target.value)}
                />
              </div>
              {(manualOp === 'INSERT' || manualOp === 'UPDATE') && (
                <>
                  <div className="field">
                    <label htmlFor="m-sid">service_id</label>
                    <input
                      id="m-sid"
                      type="number"
                      className="input-control"
                      value={manualServiceId}
                      onChange={(e) => setManualServiceId(e.target.value)}
                    />
                  </div>
                  <div className="field">
                    <label htmlFor="m-date">service_date</label>
                    <input
                      id="m-date"
                      type="date"
                      min="2023-01-01"
                      max="2023-12-31"
                      className="input-control"
                      value={manualDate}
                      onChange={(e) => setManualDate(e.target.value)}
                    />
                  </div>
                  <div className="field">
                    <label htmlFor="m-type">service_type</label>
                    <input
                      id="m-type"
                      type="text"
                      className="input-control"
                      value={manualType}
                      onChange={(e) => setManualType(e.target.value)}
                    />
                  </div>
                  <div className="field">
                    <label htmlFor="m-station">station_code</label>
                    <input
                      id="m-station"
                      type="text"
                      className="input-control"
                      value={manualStation}
                      onChange={(e) => setManualStation(e.target.value)}
                    />
                  </div>
                </>
              )}
              {manualOp !== 'READ' && (
                <div className="field">
                  <label htmlFor="m-hold">Hold Lock (ms)</label>
                  <input
                    id="m-hold"
                    type="number"
                    min={0}
                    max={5000}
                    step={250}
                    className="input-control"
                    value={manualHoldMs}
                    onChange={(e) => setManualHoldMs(Number(e.target.value))}
                  />
                </div>
              )}
            </div>

            <button type="submit" className="btn-primary" disabled={loading}>
              {loading ? 'Executing...' : `Execute ${manualOp} via ${manualOrigin}`}
            </button>
          </form>

          {manualResult && (
            <div className="cc-manual-trace">
              <div className="shard-meta">
                Status: <strong>{manualResult.transaction.status}</strong> · Duration:{' '}
                {manualResult.transaction.durationMs}ms · Lock Wait:{' '}
                {manualResult.transaction.lockWaitMs}ms · Replicated To:{' '}
                {manualResult.transaction.replicatedTo.join(', ') || 'None'}
              </div>
            </div>
          )}
        </section>
      )}

      {/* 3-Node Replica Verification Grid */}
      {activeVerification && (
        <section className="module-panel">
          <div
            className={`cc-verdict-banner ${
              activeVerification.consistent ? 'is-ok' : 'is-err'
            }`}
            role="status"
          >
            <div>
              <strong>
                {activeVerification.consistent
                  ? 'CONSISTENT STATE VERIFIED'
                  : 'INCONSISTENCY DETECTED'}
              </strong>
              <span>
                {' '}
                — stop_id {activeVerification.stopId} across Hera, Artemis, and Athena
              </span>
            </div>
            <span className="mono-cell">
              {activeVerification.checks.filter((c) => c.passed).length}/
              {activeVerification.checks.length} checks passed
            </span>
          </div>

          <div className="replica-grid">
            {(['Hera', 'Artemis', 'Athena'] as ShardName[]).map((node) => {
              const rep = activeVerification.replicas[node];
              const isExpectedOwner =
                node === 'Hera' || node === activeVerification.expectedFragment;
              return (
                <div key={node} className="replica-card">
                  <div className="replica-card-head">
                    <span className={`shard-badge ${node.toLowerCase()}`}>{node}</span>
                    <span className="shard-meta">
                      {node === 'Hera'
                        ? 'Central (All)'
                        : node === 'Artemis'
                          ? 'H1 (Jan–Jun)'
                          : 'H2 (Jul–Dec)'}
                    </span>
                  </div>
                  {rep.row ? (
                    <dl className="replica-dl">
                      <div>
                        <dt>stop_id</dt>
                        <dd className="mono-cell">{rep.row.stop_id}</dd>
                      </div>
                      <div>
                        <dt>service_id</dt>
                        <dd className="mono-cell">{rep.row.service_id}</dd>
                      </div>
                      <div>
                        <dt>service_date</dt>
                        <dd className="mono-cell">{rep.row.service_date}</dd>
                      </div>
                      <div>
                        <dt>service_type</dt>
                        <dd>{rep.row.service_type || '—'}</dd>
                      </div>
                      <div>
                        <dt>station_code</dt>
                        <dd className="mono-cell">
                          <strong>{rep.row.station_code || '—'}</strong>
                        </dd>
                      </div>
                    </dl>
                  ) : (
                    <div className="replica-empty">
                      {rep.reachable
                        ? isExpectedOwner
                          ? 'Record absent (deleted or not yet inserted).'
                          : 'Not stored on this fragment (Expected).'
                        : `Unreachable: ${rep.error}`}
                    </div>
                  )}
                </div>
              );
            })}
          </div>
        </section>
      )}
    </>
  );
}
