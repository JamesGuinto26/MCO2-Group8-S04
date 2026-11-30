import type { HealthResponse, ShardName } from '../types/railway';

interface TopBarProps {
  health: HealthResponse | null;
  healthStatus: 'checking' | 'online' | 'offline';
  activeShards: ShardName[];
  onRefreshHealth: () => void;
}

const CLUSTER_NODES: { name: ShardName; role: string }[] = [
  { name: 'Hera', role: 'Central · All' },
  { name: 'Artemis', role: 'Jan–Jun' },
  { name: 'Athena', role: 'Jul–Dec' },
];

export function TopBar({ health, healthStatus, activeShards, onRefreshHealth }: TopBarProps) {
  const hostLabel =
    healthStatus === 'online'
      ? health?.server || 'Central Backend'
      : healthStatus === 'checking'
        ? 'Connecting...'
        : health?.recoveryPhase
          ? 'API · Recovery mode'
          : 'API Offline';

  return (
    <header className="topbar">
      <div className="topbar-brand">
        <span className="brand-mark" aria-hidden="true">
          <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
            <path d="M4 7h16" />
            <path d="M4 17h7l5-10h4" />
            <circle cx="6" cy="7" r="2" />
            <circle cx="18" cy="17" r="2" />
          </svg>
        </span>
        <span className="brand-title">KURSBUCH DDB</span>
        <span className="host-badge" title="Active backend host reported by /api/health">
          {hostLabel}
        </span>
      </div>

      <div className="cluster-pills" role="status" aria-label="Distributed database node status">
        {CLUSTER_NODES.map((node) => {
          const isActive = activeShards.includes(node.name);
          const nodeInfo = health?.nodes?.[node.name];
          const nodeStatus =
            healthStatus === 'checking'
              ? 'checking'
              : nodeInfo
                ? nodeInfo.online
                  ? 'online'
                  : 'offline'
                : healthStatus;
          const latencySuffix = nodeInfo?.online ? ` · ${nodeInfo.latencyMs}ms` : '';
          return (
            <div
              key={node.name}
              className={`node-pill${isActive ? ' is-active' : ''}`}
              title={`${node.name} (${node.role}) — ${nodeStatus}${latencySuffix}`}
            >
              <span className={`node-pill-dot ${nodeStatus}`} aria-hidden="true" />
              <strong>{node.name}</strong>
              <span className="node-pill-role">{node.role}</span>
            </div>
          );
        })}
        <button
          type="button"
          className="btn-secondary"
          onClick={onRefreshHealth}
          style={{
            background: 'rgba(255,255,255,0.08)',
            borderColor: 'rgba(255,255,255,0.18)',
            color: '#f8fafc',
            height: '28px',
          }}
          title="Re-check backend API health"
        >
          <svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
            <path d="M21 12a9 9 0 1 1-2.64-6.36" />
            <polyline points="21 3 21 9 15 9" />
          </svg>
          Ping
        </button>
      </div>
    </header>
  );
}
