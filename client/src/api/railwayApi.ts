import type {
  CrudTransactionResponse,
  HealthResponse,
  IsolationLevel,
  RailwayService,
  RecoveryStatus,
  ReplicaVerification,
  SamplesResponse,
  ServicesResponse,
  ShardName,
  SimulationCaseId,
  SimulationResponse,
  SimulationTxConfig,
} from '../types/railway';

export function predictShards(startDate: string, endDate: string): ShardName[] {
  if (!startDate || !endDate || startDate > endDate) return [];
  if (startDate === '2023-01-01' && endDate === '2023-12-31') return ['Hera'];
  const shards: ShardName[] = [];
  if (startDate <= '2023-06-30') shards.push('Artemis');
  if (endDate >= '2023-07-01') shards.push('Athena');
  return shards;
}

const API_BASE = (import.meta.env.VITE_API_BASE_URL as string | undefined)?.replace(/\/$/, '') ?? '';

export class ApiError extends Error {
  status: number;
  details?: string;

  constructor(message: string, status = 0, details?: string) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.details = details;
  }
}

export async function fetchHealth(signal?: AbortSignal): Promise<HealthResponse> {
  const res = await fetch(`${API_BASE}/api/health`, { signal });
  if (!res.ok) {
    throw new ApiError(`Health check failed (${res.status})`, res.status);
  }
  return res.json() as Promise<HealthResponse>;
}

async function recoveryRequest(path: string, options?: RequestInit): Promise<RecoveryStatus> {
  const res = await fetch(`${API_BASE}/api/recovery/${path}`, options);
  const body = (await res.json().catch(() => null)) as RecoveryStatus | null;
  if (!res.ok || !body?.success) {
    throw new ApiError(body?.message || `Recovery request failed (${res.status})`, res.status);
  }
  return body;
}

export function fetchRecoveryStatus(signal?: AbortSignal) {
  return recoveryRequest('status', { signal });
}

export function changeRecoveryState(
  token: string,
  action: 'switchover' | 'replay',
  payload: { offlineNode: ShardName } | { limit: number },
) {
  return recoveryRequest(action, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${token}` },
    body: JSON.stringify(payload),
  });
}

export interface ServicesQueryParams {
  startDate: string;
  endDate: string;
  page: number;
  limit: number;
  signal?: AbortSignal;
}

export async function fetchServices({
  startDate,
  endDate,
  page,
  limit,
  signal,
}: ServicesQueryParams): Promise<ServicesResponse> {
  const params = new URLSearchParams({
    startDate,
    endDate,
    page: String(page),
    limit: String(limit),
  });

  const res = await fetch(`${API_BASE}/api/services?${params.toString()}`, { signal });
  const body = (await res.json().catch(() => null)) as ServicesResponse | null;

  if (!res.ok || !body?.success) {
    throw new ApiError(
      body?.message || `Failed to query railway services (${res.status})`,
      res.status,
      body?.error
    );
  }

  return body;
}

export async function fetchSampleRecords(signal?: AbortSignal): Promise<SamplesResponse> {
  const res = await fetch(`${API_BASE}/api/concurrency/samples`, { signal });
  const body = (await res.json().catch(() => null)) as SamplesResponse | null;
  if (!res.ok || !body?.success) {
    throw new ApiError('Failed to load sample records', res.status);
  }
  return body;
}

export async function inspectStopRecord(
  stopId: number,
  signal?: AbortSignal
): Promise<ReplicaVerification & { success: boolean }> {
  const res = await fetch(`${API_BASE}/api/concurrency/inspect/${stopId}`, { signal });
  const body = (await res.json().catch(() => null)) as
    | (ReplicaVerification & { success: boolean; message?: string })
    | null;
  if (!res.ok || !body?.success) {
    throw new ApiError(body?.message || `Failed to inspect stop_id=${stopId}`, res.status);
  }
  return body;
}

export async function runConcurrencySimulation(payload: {
  caseType: SimulationCaseId;
  stopId: number;
  isolationLevel: IsolationLevel;
  transactions: SimulationTxConfig[];
}): Promise<SimulationResponse> {
  const res = await fetch(`${API_BASE}/api/concurrency/simulate`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  });
  const body = (await res.json().catch(() => null)) as SimulationResponse | null;
  if (!res.ok || !body?.success) {
    throw new ApiError(body?.message || `Simulation failed (${res.status})`, res.status);
  }
  return body;
}

export async function restoreStopRecord(payload: {
  stopId: number;
  snapshot: RailwayService | null;
}): Promise<{ success: boolean; message: string; verification: ReplicaVerification }> {
  const res = await fetch(`${API_BASE}/api/concurrency/restore`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  });
  const body = await res.json().catch(() => null);
  if (!res.ok || !body?.success) {
    throw new ApiError(body?.message || `Restore failed (${res.status})`, res.status);
  }
  return body;
}

export async function readServiceRecord(
  stopId: number,
  originNode: ShardName,
  isolationLevel: IsolationLevel
): Promise<CrudTransactionResponse> {
  const params = new URLSearchParams({ originNode, isolationLevel });
  const res = await fetch(`${API_BASE}/api/services/${stopId}?${params.toString()}`);
  const body = (await res.json().catch(() => null)) as CrudTransactionResponse | null;
  if (!res.ok || !body) {
    throw new ApiError(body?.message || `Read failed (${res.status})`, res.status);
  }
  return body;
}

export async function createServiceRecord(payload: {
  stop_id: number;
  service_id: number;
  service_date: string;
  service_type: string;
  station_code: string;
  originNode: ShardName;
  isolationLevel: IsolationLevel;
  holdMs?: number;
}): Promise<CrudTransactionResponse> {
  const res = await fetch(`${API_BASE}/api/services`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  });
  const body = (await res.json().catch(() => null)) as CrudTransactionResponse | null;
  if (!body) throw new ApiError(`Insert failed (${res.status})`, res.status);
  return body;
}

export async function updateServiceRecord(
  stopId: number,
  payload: {
    service_id?: number;
    service_date?: string;
    service_type?: string;
    station_code?: string;
    originNode: ShardName;
    isolationLevel: IsolationLevel;
    holdMs?: number;
  }
): Promise<CrudTransactionResponse> {
  const res = await fetch(`${API_BASE}/api/services/${stopId}`, {
    method: 'PUT',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  });
  const body = (await res.json().catch(() => null)) as CrudTransactionResponse | null;
  if (!body) throw new ApiError(`Update failed (${res.status})`, res.status);
  return body;
}

export async function deleteServiceRecord(
  stopId: number,
  payload: {
    originNode: ShardName;
    isolationLevel: IsolationLevel;
    holdMs?: number;
  }
): Promise<CrudTransactionResponse> {
  const res = await fetch(`${API_BASE}/api/services/${stopId}`, {
    method: 'DELETE',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  });
  const body = (await res.json().catch(() => null)) as CrudTransactionResponse | null;
  if (!body) throw new ApiError(`Delete failed (${res.status})`, res.status);
  return body;
}
