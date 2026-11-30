interface UpcomingModuleViewProps {
  mode: 'concurrency' | 'recovery';
  onBackToTimetable: () => void;
}

const CONCURRENCY_CASES = [
  {
    id: 'Case #1',
    title: 'Concurrent Reads',
    description: 'Two or more nodes read the same railway_services stop_id concurrently.',
  },
  {
    id: 'Case #2',
    title: 'Mixed Read / Write',
    description: 'At least one node updates or deletes a record while concurrent nodes read the same item.',
  },
  {
    id: 'Case #3',
    title: 'Concurrent Writes',
    description: 'Two or more nodes update or delete the same stop_id concurrently and replicate across Hera, Artemis, and Athena.',
  },
];

const RECOVERY_CASES = [
  {
    id: 'Case #1',
    title: 'Fragment → Central Write Failure',
    description: 'Replication from Artemis or Athena to Hera fails during insert/update.',
  },
  {
    id: 'Case #2',
    title: 'Central Node Recovery',
    description: 'Hera comes back online and reconciles missed write transactions from fragments.',
  },
  {
    id: 'Case #3',
    title: 'Central → Fragment Write Failure',
    description: 'Replication from Hera to Artemis or Athena fails during insert/update.',
  },
  {
    id: 'Case #4',
    title: 'Fragment Node Recovery',
    description: 'Artemis or Athena comes back online and catches up on missed central writes.',
  },
];

export function UpcomingModuleView({ mode, onBackToTimetable }: UpcomingModuleViewProps) {
  const isConcurrency = mode === 'concurrency';
  const cases = isConcurrency ? CONCURRENCY_CASES : RECOVERY_CASES;

  return (
    <>
      <div className="page-header">
        <div>
          <h1 className="page-title">
            {isConcurrency ? 'Concurrency Control & Consistency' : 'Global Failure & Recovery'}
          </h1>
          <p className="page-subtitle">
            {isConcurrency
              ? 'Multi-node transaction simulation, isolation levels, and bidirectional replication.'
              : 'Crash simulation, failed replication logging, and catch-up replay across Hera, Artemis, and Athena.'}
          </p>
        </div>

        <button type="button" className="btn-secondary" onClick={onBackToTimetable}>
          Return to Service Timetable
        </button>
      </div>

      <div className="module-panel">
        <div className="module-status-row" role="status">
          <span>
            Backend transaction and recovery endpoints are not yet implemented in <code>server/src/server.js</code>.
          </span>
          <span>Awaiting Part {isConcurrency ? '2' : '3'} API</span>
        </div>

        <table className="case-table">
          <thead>
            <tr>
              <th>Scenario</th>
              <th>Operation</th>
              <th>Expected Behavior</th>
              <th>Status</th>
            </tr>
          </thead>
          <tbody>
            {cases.map((c) => (
              <tr key={c.id}>
                <td className="mono-cell"><strong>{c.id}</strong></td>
                <td><strong>{c.title}</strong></td>
                <td>{c.description}</td>
                <td><span className="type-pill">Pending Backend</span></td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </>
  );
}
