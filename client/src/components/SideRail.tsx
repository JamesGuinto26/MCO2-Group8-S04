import type { WorkspaceTab } from '../types/railway';

interface SideRailProps {
  activeTab: WorkspaceTab;
  onSelectTab: (tab: WorkspaceTab) => void;
}

const NAV_ITEMS: { id: WorkspaceTab; label: string; tag: string }[] = [
  { id: 'timetable', label: 'Service Timetable', tag: 'Live' },
  { id: 'concurrency', label: 'Concurrency Control', tag: 'Part 2' },
  { id: 'recovery', label: 'Failure & Recovery', tag: 'Part 3' },
];

export function SideRail({ activeTab, onSelectTab }: SideRailProps) {
  return (
    <aside className="side-rail" aria-label="Workspace navigation">
      <nav className="rail-nav">
        {NAV_ITEMS.map((item) => {
          const active = activeTab === item.id;
          return (
            <button
              key={item.id}
              type="button"
              className={`rail-btn${active ? ' is-active' : ''}`}
              onClick={() => onSelectTab(item.id)}
              aria-current={active ? 'page' : undefined}
            >
              <span className="rail-btn-label">{item.label}</span>
              <span className="rail-tag">{item.tag}</span>
            </button>
          );
        })}
      </nav>

      <div className="rail-topology">
        <div className="rail-topology-title">Fragmentation Map</div>
        <ul className="topology-list">
          <li>
            <strong>Hera</strong>
            <span>All 2023</span>
          </li>
          <li>
            <strong>Artemis</strong>
            <span>01-01..06-30</span>
          </li>
          <li>
            <strong>Athena</strong>
            <span>07-01..12-31</span>
          </li>
        </ul>
      </div>
    </aside>
  );
}
