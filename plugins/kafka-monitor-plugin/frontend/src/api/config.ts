/**
 * 采集配置接口封装：全局扫描、SFTP/本地目录、Lag 调度、插件 MySQL。
 * 密码字段后端统一返回 ******；提交 ****** 或空值时表示不修改已保存密码。
 */
import { Request } from '../sdk';

const BASE = '/api/jarboot/plugin-kafka';

export interface DatabaseConfig {
  host: string;
  port: number;
  name: string;
  username: string;
  password: string;
  status?: string;
  path?: string;
  version?: string;
  schemaVersion?: number;
  tableCount?: number;
  pool?: Record<string, unknown>;
}

export interface LagConfig {
  enabled: boolean;
  intervalSeconds: number;
  mode: 'PRIMARY_PER_TOPIC' | 'ALL_ACTIVE' | string;
  retentionDays: number;
  hourRetentionDays: number;
}

export interface GlobalConfig {
  seedMockOnEmpty: boolean;
  scanIntervalSec: number;
  database: DatabaseConfig;
  lag: LagConfig;
}

export interface LagCapacity {
  partitions?: number;
  intervalSeconds?: number;
  retentionDays?: number;
  lagRows?: number;
  lagHourRows?: number;
  rowsPerDay?: number;
  rowsInWindow?: number;
  level?: string;
  warnRows?: number;
  dangerRows?: number;
  allActiveConfirmRows?: number;
}

export interface LagStatus extends LagConfig {
  running?: boolean;
  lastCollectAt?: number;
  lastSuccessAt?: number;
  lastError?: string;
  lastResult?: Record<string, unknown>;
  options?: {
    intervals?: number[];
    modes?: string[];
    retentionDays?: number[];
    hourRetentionDays?: number[];
  };
  capacity?: LagCapacity;
}

export interface SourceConfig {
  id?: string;
  name: string;
  type: 'SFTP' | 'LOCAL' | 'MOUNT' | string;
  enabled: boolean;
  nodeId: string;
  host?: string;
  port?: number;
  username?: string;
  authType?: 'PASSWORD' | 'PRIVATE_KEY' | string;
  password?: string;
  privateKeyPath?: string;
  privateKeyPassphrase?: string;
  remoteDir: string;
  glob?: string;
  recursive?: boolean;
  format?: 'AUTO' | 'SNAPSHOT_JSON' | 'JSONL' | string;
  counterMode?: 'CUMULATIVE' | 'DELTA' | string;
  scanIntervalSec?: number;
  hostKeyCheck?: 'ACCEPT_NEW' | 'STRICT' | 'OFF' | string;
  knownHostsPath?: string;
  state?: string;
  lastScanAt?: number;
  lastSuccessAt?: number;
  files?: number;
  lastFile?: string;
  inserted?: number;
  failed?: number;
  skipped?: number;
  error?: string;
  durationMs?: number;
  effectiveInterval?: number;
  describe?: string;
}

export interface SourceList {
  items: SourceConfig[];
  scanIntervalSec?: number;
  totals?: { total: number; enabled: number; error: number };
}

export interface SourceTestResult {
  ok: boolean;
  message?: string;
  steps?: string[];
  files?: number;
  samplePath?: string;
  snapshots?: number;
  samples?: number;
  badLines?: number;
  droppedTopics?: string[];
}

export interface SourceSyncResult {
  state?: string;
  inserted?: number;
  updated?: number;
  skipped?: number;
  failed?: number;
  files?: number;
  error?: string;
  [key: string]: unknown;
}

export const configApi = {
  get(): Promise<GlobalConfig> {
    return Request.get(`${BASE}/config`, {});
  },
  update(body: Partial<Pick<GlobalConfig, 'scanIntervalSec' | 'seedMockOnEmpty'>>): Promise<GlobalConfig> {
    return Request.put(`${BASE}/config`, body);
  },

  directories(): Promise<SourceList> {
    return Request.get(`${BASE}/directories`, {});
  },
  createDirectory(body: SourceConfig): Promise<SourceConfig> {
    return Request.post(`${BASE}/directories`, body);
  },
  updateDirectory(id: string, body: Partial<SourceConfig>): Promise<SourceConfig> {
    return Request.put(`${BASE}/directories/${encodeURIComponent(id)}`, body);
  },
  deleteDirectory(id: string): Promise<void> {
    return Request.delete(`${BASE}/directories/${encodeURIComponent(id)}`, {});
  },
  enableDirectory(id: string, enabled: boolean): Promise<SourceConfig> {
    return Request.post(`${BASE}/directories/${encodeURIComponent(id)}/enable`, { enabled });
  },
  testDirectory(id: string): Promise<SourceTestResult> {
    return Request.post(`${BASE}/directories/${encodeURIComponent(id)}/test`, {});
  },
  syncDirectory(id: string): Promise<SourceSyncResult> {
    return Request.post(`${BASE}/directories/${encodeURIComponent(id)}/sync`, {});
  },
  sourceStats(): Promise<Record<string, unknown>> {
    return Request.get(`${BASE}/stats/sources`, {});
  },
  refreshSources(): Promise<{ items: SourceSyncResult[]; summary: Record<string, unknown> }> {
    return Request.post(`${BASE}/stats/refresh`, {});
  },

  lag(): Promise<LagStatus> {
    return Request.get(`${BASE}/config/lag`, {});
  },
  updateLag(body: Partial<LagConfig> & { confirm?: string }): Promise<LagStatus> {
    return Request.put(`${BASE}/config/lag`, body);
  },
  collectLag(): Promise<Record<string, unknown>> {
    return Request.post(`${BASE}/lag/collect`, {});
  },

  database(): Promise<DatabaseConfig> {
    return Request.get(`${BASE}/config/database`, {});
  },
  updateDatabase(body: Partial<DatabaseConfig>): Promise<DatabaseConfig> {
    return Request.put(`${BASE}/config/database`, body);
  },
  testDatabase(): Promise<{ connected: boolean; message: string }> {
    return Request.post(`${BASE}/config/database/test`, {});
  },
  rebuildDatabase(): Promise<DatabaseConfig & { seeded?: boolean }> {
    return Request.post(`${BASE}/config/database/rebuild`, {});
  },
};
