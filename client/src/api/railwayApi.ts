import type { HealthResponse, ServicesResponse, ShardName } from '../types/railway';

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
