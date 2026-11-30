export type ShardName = 'Hera' | 'Artemis' | 'Athena';

export type WorkspaceTab = 'timetable' | 'concurrency' | 'recovery';

export type IsolationLevel =
  | 'READ UNCOMMITTED'
  | 'READ COMMITTED'
  | 'REPEATABLE READ'
  | 'SERIALIZABLE';

export type TxOperation = 'READ' | 'INSERT' | 'UPDATE' | 'DELETE';

export type SimulationCaseId = 'case1' | 'case2' | 'case3' | 'custom';

export interface RailwayService {
  stop_id: number;
  service_id: number;
  service_date: string;
  service_type: string | null;
  station_code: string | null;
}

export interface ServicesResponse {
  success: boolean;
  sharding: {
    shardsUsed: ShardName[];
    startDate: string;
    endDate: string;
  };
  pagination: {
    page: number;
    limit: number;
    totalRecords: number;
    totalPages: number;
  };
  data: RailwayService[];
  message?: string;
  error?: string;
}

export interface NodeHealthStatus {
  online: boolean;
  latencyMs: number | null;
  isolationLevel: string | null;
  error: string | null;
}

export interface HealthResponse {
  success: boolean;
  message: string;
  server: string;
  currentNode?: ShardName;
  defaultIsolationLevel?: IsolationLevel;
  nodes?: Record<ShardName, NodeHealthStatus>;
  recoveryPhase?: 'DEGRADED' | 'REPLAYING';
  timestamp: string;
}

export interface ReplicaNodeState {
  reachable: boolean;
  exists: boolean;
  row: RailwayService | null;
  error: string | null;
}

export interface ConsistencyCheck {
  name: string;
  passed: boolean;
  detail: string;
}

export interface ReplicaVerification {
  stopId: number;
  consistent: boolean;
  expectedFragment: 'Artemis' | 'Athena' | null;
  replicas: Record<ShardName, ReplicaNodeState>;
  checks: ConsistencyCheck[];
}

export interface SimulationTxConfig {
  txId: string;
  originNode: ShardName;
  operation: TxOperation;
  startOffsetMs: number;
  holdMs?: number;
  secondReadDelayMs?: number;
  payload?: Partial<Omit<RailwayService, 'stop_id'>>;
}

export interface TimelineEvent {
  tMs: number;
  txId: string;
  originNode: ShardName;
  targetNode: ShardName;
  phase: string;
  detail: string;
  rowSnapshot?: RailwayService | null;
}

export interface ReadSnapshot {
  readIndex: number;
  waitMs: number;
  row: RailwayService | null;
}

export interface TransactionOutcome {
  txId: string;
  operation: TxOperation;
  originNode: ShardName;
  targetNode: ShardName;
  routedVia: string | null;
  isolationLevel: IsolationLevel;
  status: 'COMMITTED' | 'ROLLED_BACK' | 'REPLICATION_PENDING' | 'COMMIT_UNKNOWN';
  operationId?: string;
  lockWaitMs: number;
  durationMs: number;
  startedAtMs?: number;
  completedAtMs?: number;
  readSnapshots?: ReadSnapshot[];
  finalRow?: RailwayService | null;
  replicatedTo: ShardName[];
  alreadyDeleted?: boolean;
  error: string | null;
}

export interface SimulationResponse {
  success: boolean;
  caseType: SimulationCaseId;
  stopId: number;
  isolationLevel: IsolationLevel;
  totalDurationMs: number;
  beforeState: ReplicaVerification;
  afterState: ReplicaVerification;
  transactions: TransactionOutcome[];
  timeline: TimelineEvent[];
  analysis: string[];
  message?: string;
}

export interface SamplesResponse {
  success: boolean;
  samples: {
    h1: RailwayService[];
    h2: RailwayService[];
  };
}

export interface CrudTransactionResponse {
  success: boolean;
  message?: string;
  transaction: TransactionOutcome;
  events: Omit<TimelineEvent, 'tMs'>[];
  verification: ReplicaVerification;
}

export interface RecoveryStatus {
  success: boolean;
  enabled: boolean;
  phase: 'HEALTHY' | 'DEGRADED' | 'REPLAYING';
  offlineNode: ShardName | null;
  nodes: Record<ShardName, 'AVAILABLE' | 'UNAVAILABLE' | 'RECOVERING'>;
  pendingCount: number;
  pending: { operationId: string; stopId: number; sourceNode: ShardName; targetNode: ShardName }[];
  verifiedWrites?: number;
  message?: string;
}
