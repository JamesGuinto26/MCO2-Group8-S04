import { useCallback, useEffect, useRef, useState } from 'react';
import { ApiError, fetchServices, predictShards } from '../api/railwayApi';
import type { RailwayService, ShardName } from '../types/railway';
import { ShardRoutingBar } from './ShardRoutingBar';

interface ServiceTimetableViewProps {
  onShardsActive: (shards: ShardName[]) => void;
  onInspectStop?: (stopId: number) => void;
}

interface Preset {
  id: string;
  label: string;
  startDate: string;
  endDate: string;
}

const PRESETS: Preset[] = [
  { id: 'full', label: 'Full Year · Hera', startDate: '2023-01-01', endDate: '2023-12-31' },
  { id: 'h1', label: 'H1 Jan–Jun · Artemis', startDate: '2023-01-01', endDate: '2023-06-30' },
  { id: 'h2', label: 'H2 Jul–Dec · Athena', startDate: '2023-07-01', endDate: '2023-12-31' },
  { id: 'cross', label: 'Cross-Shard Jun–Jul', startDate: '2023-06-15', endDate: '2023-07-15' },
];

function validateDateRange(start: string, end: string): string | null {
  if (!start || !end) return 'Select both a start date and an end date.';
  if (start < '2023-01-01' || end > '2023-12-31') {
    return 'Dates must stay within 2023-01-01 and 2023-12-31.';
  }
  if (start > end) return 'Start date must be on or before end date.';
  return null;
}

export function ServiceTimetableView({ onShardsActive, onInspectStop }: ServiceTimetableViewProps) {
  const [startDate, setStartDate] = useState('2023-01-01');
  const [endDate, setEndDate] = useState('2023-06-30');
  const [limit, setLimit] = useState(50);
  const [page, setPage] = useState(1);

  const [appliedQuery, setAppliedQuery] = useState({
    startDate: '2023-01-01',
    endDate: '2023-06-30',
    limit: 50,
    page: 1,
  });

  const [rows, setRows] = useState<RailwayService[]>([]);
  const [shardsUsed, setShardsUsed] = useState<ShardName[]>(['Artemis']);
  const [totalRecords, setTotalRecords] = useState<number | null>(null);
  const [totalPages, setTotalPages] = useState(1);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<{ message: string; details?: string } | null>(null);

  const abortRef = useRef<AbortController | null>(null);

  const handleFetchSuccess = useCallback(
    (res: Awaited<ReturnType<typeof fetchServices>>) => {
      setRows(res.data);
      setShardsUsed(res.sharding.shardsUsed);
      setTotalRecords(res.pagination.totalRecords);
      setTotalPages(Math.max(1, res.pagination.totalPages));
      setError(null);
      onShardsActive(res.sharding.shardsUsed);
      setLoading(false);
    },
    [onShardsActive]
  );

  const handleFetchError = useCallback(
    (err: unknown, params: { startDate: string; endDate: string }) => {
      if ((err as Error).name === 'AbortError') return;
      const apiErr = err instanceof ApiError ? err : null;
      const message =
        apiErr?.message ||
        'Could not reach the backend API. Confirm the Express server and MySQL nodes are running.';
      const rawDetails = apiErr?.details || (err instanceof Error ? err.message : undefined);
      setError({
        message,
        details: rawDetails && rawDetails !== message ? rawDetails : undefined,
      });
      setRows([]);
      setTotalRecords(null);
      onShardsActive(predictShards(params.startDate, params.endDate));
      setLoading(false);
    },
    [onShardsActive]
  );

  useEffect(() => {
    abortRef.current?.abort();
    const controller = new AbortController();
    abortRef.current = controller;

    fetchServices({ ...appliedQuery, signal: controller.signal })
      .then(handleFetchSuccess)
      .catch((err: unknown) => handleFetchError(err, appliedQuery));

    return () => controller.abort();
  }, [appliedQuery, handleFetchSuccess, handleFetchError]);

  const triggerQuery = (next: { startDate: string; endDate: string; page: number; limit: number }) => {
    setLoading(true);
    setError(null);
    setAppliedQuery(next);
  };

  const validationError = validateDateRange(startDate, endDate);

  const handleSubmit = (e: React.FormEvent) => {
    e.preventDefault();
    if (validationError) return;
    setPage(1);
    triggerQuery({ startDate, endDate, limit, page: 1 });
  };

  const handlePreset = (preset: Preset) => {
    setStartDate(preset.startDate);
    setEndDate(preset.endDate);
    setPage(1);
    triggerQuery({ startDate: preset.startDate, endDate: preset.endDate, limit, page: 1 });
  };

  const handlePageChange = (nextPage: number) => {
    setPage(nextPage);
    triggerQuery({ ...appliedQuery, page: nextPage });
  };

  const handleLimitChange = (nextLimit: number) => {
    setLimit(nextLimit);
    setPage(1);
    triggerQuery({ ...appliedQuery, limit: nextLimit, page: 1 });
  };

  const startRow = totalRecords ? (appliedQuery.page - 1) * appliedQuery.limit + 1 : 0;
  const endRow = totalRecords ? Math.min(appliedQuery.page * appliedQuery.limit, totalRecords) : 0;

  return (
    <>
      <div className="page-header">
        <div>
          <h1 className="page-title">2023 Railway Services</h1>
          <p className="page-subtitle">
            Query horizontally fragmented records across Hera (Central), Artemis (H1), and Athena (H2).
          </p>
        </div>

        <div className="preset-group" role="group" aria-label="Quick shard presets">
          {PRESETS.map((p) => {
            const active = startDate === p.startDate && endDate === p.endDate;
            return (
              <button
                key={p.id}
                type="button"
                className={`preset-btn${active ? ' is-active' : ''}`}
                onClick={() => handlePreset(p)}
              >
                {p.label}
              </button>
            );
          })}
        </div>
      </div>

      <form className="query-bar" onSubmit={handleSubmit}>
        <div className="query-fields">
          <div className="field">
            <label htmlFor="start-date">Start Date</label>
            <input
              id="start-date"
              type="date"
              className="input-control"
              min="2023-01-01"
              max="2023-12-31"
              value={startDate}
              onChange={(e) => setStartDate(e.target.value)}
            />
          </div>

          <div className="field">
            <label htmlFor="end-date">End Date</label>
            <input
              id="end-date"
              type="date"
              className="input-control"
              min="2023-01-01"
              max="2023-12-31"
              value={endDate}
              onChange={(e) => setEndDate(e.target.value)}
            />
          </div>

          <div className="field">
            <label htmlFor="page-limit">Rows / Page</label>
            <select
              id="page-limit"
              className="input-control"
              value={limit}
              onChange={(e) => handleLimitChange(Number(e.target.value))}
            >
              <option value={25}>25 rows</option>
              <option value={50}>50 rows</option>
              <option value={100}>100 rows</option>
              <option value={250}>250 rows</option>
            </select>
          </div>
        </div>

        <button type="submit" className="btn-primary" disabled={Boolean(validationError) || loading}>
          <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.2" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
            <polygon points="5 3 19 12 5 21 5 3" />
          </svg>
          {loading ? 'Querying...' : 'Execute Query'}
        </button>
      </form>

      {validationError && (
        <div className="status-banner is-warn" role="alert">
          <div className="status-banner-text">
            <strong>Invalid query window</strong>
            <span>{validationError}</span>
          </div>
        </div>
      )}

      <ShardRoutingBar
        startDate={startDate}
        endDate={endDate}
        shardsUsed={shardsUsed}
        totalRecords={totalRecords}
        limit={appliedQuery.limit}
        loading={loading}
      />

      {error && (
        <div className="status-banner" role="alert">
          <div className="status-banner-text">
            <strong>{error.message}</strong>
            {error.details && <span className="status-banner-detail">{error.details}</span>}
          </div>
          <button type="button" className="btn-secondary" onClick={() => triggerQuery({ ...appliedQuery })}>
            Retry Query
          </button>
        </div>
      )}

      <div className="table-card">
        {loading || rows.length > 0 ? (
          <div className="table-scroll">
            <table className="data-table">
              <thead>
                <tr>
                  <th>stop_id</th>
                  <th>service_id</th>
                  <th>service_date</th>
                  <th>service_type</th>
                  <th>station_code</th>
                  {onInspectStop && <th>Actions</th>}
                </tr>
              </thead>
              <tbody>
                {loading
                  ? Array.from({ length: 8 }).map((_, idx) => (
                      <tr key={`skel-${idx}`}>
                        <td><div className="skeleton-bar" style={{ width: '84px' }} /></td>
                        <td><div className="skeleton-bar" style={{ width: '68px' }} /></td>
                        <td><div className="skeleton-bar" style={{ width: '96px' }} /></td>
                        <td><div className="skeleton-bar" style={{ width: '90px' }} /></td>
                        <td><div className="skeleton-bar" style={{ width: '52px' }} /></td>
                        {onInspectStop && <td><div className="skeleton-bar" style={{ width: '64px' }} /></td>}
                      </tr>
                    ))
                  : rows.map((row) => (
                      <tr key={row.stop_id}>
                        <td className="mono-cell">{row.stop_id}</td>
                        <td className="mono-cell">{row.service_id}</td>
                        <td className="mono-cell">{row.service_date}</td>
                        <td>
                          <span className="type-pill">{row.service_type || 'Unknown'}</span>
                        </td>
                        <td>
                          <span className="station-code">{row.station_code || '—'}</span>
                        </td>
                        {onInspectStop && (
                          <td>
                            <button
                              type="button"
                              className="btn-secondary"
                              style={{ height: '26px', padding: '0 8px', fontSize: '11px' }}
                              onClick={() => onInspectStop(row.stop_id)}
                            >
                              Simulate
                            </button>
                          </td>
                        )}
                      </tr>
                    ))}
              </tbody>
            </table>
          </div>
        ) : (
          <div className="empty-state">
            <h3>{error ? 'Unable to load railway records' : 'No services found in this window'}</h3>
            <p>
              {error
                ? 'Verify that the backend server is listening on port 5000 and the target MySQL nodes are reachable.'
                : 'Try widening the date range or selecting one of the shard presets above.'}
            </p>
            {!error && (
              <button
                type="button"
                className="btn-secondary"
                onClick={() => handlePreset(PRESETS[0])}
              >
                Reset to Full Year (Hera)
              </button>
            )}
          </div>
        )}

        <div className="table-footer">
          <span>
            {totalRecords !== null
              ? `Showing ${startRow.toLocaleString()}–${endRow.toLocaleString()} of ${totalRecords.toLocaleString()} records`
              : 'No record count available'}
          </span>

          <div className="pagination-controls">
            <button
              type="button"
              className="btn-secondary"
              disabled={loading || page <= 1}
              onClick={() => handlePageChange(page - 1)}
            >
              Previous
            </button>
            <span>
              Page {page} of {totalPages.toLocaleString()}
            </span>
            <button
              type="button"
              className="btn-secondary"
              disabled={loading || page >= totalPages}
              onClick={() => handlePageChange(page + 1)}
            >
              Next
            </button>
          </div>
        </div>
      </div>
    </>
  );
}
