import { useCallback, useEffect, useState } from 'react';
import { fetchHealth } from './api/railwayApi';
import { ConcurrencyControlView } from './components/ConcurrencyControlView';
import { RecoveryView } from './components/RecoveryView';
import { ServiceTimetableView } from './components/ServiceTimetableView';
import { SideRail } from './components/SideRail';
import { TopBar } from './components/TopBar';
import type { HealthResponse, ShardName, WorkspaceTab } from './types/railway';

export function App() {
  const [activeTab, setActiveTab] = useState<WorkspaceTab>('timetable');
  const [selectedStopId, setSelectedStopId] = useState<number | null>(null);
  const [health, setHealth] = useState<HealthResponse | null>(null);
  const [healthStatus, setHealthStatus] = useState<'checking' | 'online' | 'offline'>('checking');
  const [activeShards, setActiveShards] = useState<ShardName[]>(['Artemis']);

  const refreshHealth = useCallback(async () => {
    setHealthStatus('checking');
    try {
      const data = await fetchHealth();
      setHealth(data);
      setHealthStatus(data.success ? 'online' : 'offline');
    } catch {
      setHealth(null);
      setHealthStatus('offline');
    }
  }, []);

  useEffect(() => {
    const controller = new AbortController();
    fetchHealth(controller.signal)
      .then((data) => {
        setHealth(data);
        setHealthStatus(data.success ? 'online' : 'offline');
      })
      .catch((err: unknown) => {
        if ((err as Error).name === 'AbortError') return;
        setHealth(null);
        setHealthStatus('offline');
      });
    return () => controller.abort();
  }, []);

  return (
    <>
      <TopBar
        health={health}
        healthStatus={healthStatus}
        activeShards={activeShards}
        onRefreshHealth={() => void refreshHealth()}
      />
      <div className="app-shell">
        <SideRail activeTab={activeTab} onSelectTab={setActiveTab} />
        <main className="main-content">
          {activeTab === 'timetable' ? (
            <ServiceTimetableView
              onShardsActive={setActiveShards}
              onInspectStop={(stopId) => {
                setSelectedStopId(stopId);
                setActiveTab('concurrency');
              }}
            />
          ) : activeTab === 'concurrency' ? (
            <ConcurrencyControlView
              initialStopId={selectedStopId}
              onShardsActive={setActiveShards}
            />
          ) : (
            <RecoveryView
              onBackToTimetable={() => setActiveTab('timetable')}
              onStateChange={() => void refreshHealth()}
            />
          )}
        </main>
      </div>
    </>
  );
}

export default App;
