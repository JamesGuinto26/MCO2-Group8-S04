export type ShardName = 'Hera' | 'Artemis' | 'Athena';

export type WorkspaceTab = 'timetable' | 'concurrency' | 'recovery';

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

export interface HealthResponse {
  success: boolean;
  message: string;
  server: string;
  timestamp: string;
}
