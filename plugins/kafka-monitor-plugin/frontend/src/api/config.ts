/**
 * 采集配置接口封装：全局扫描、SFTP/本地目录、Lag 调度、插件 MySQL。
 * 密码字段后端统一返回 ******；提交 ****** 或空值时表示不修改已保存密码。
 */
import { Request } from '../sdk';

const BASE = '/api/jarboot/plugin-kafka';

export interface DatabaseConfig {
  /** 主机地址。 */
  host: string;
  /** 端口。 */
  port: number;
  /** 名称。 */
  name: string;
  /** 用户名。 */
  username: string;
  /** 密码（提交掩码表示不修改）。 */
  password: string;
  /** 状态。 */
  status?: string;
  /** 是否连接成功。 */
  connected?: boolean;
  /** 是否需要初始化。 */
  needsSetup?: boolean;
  /** 最近错误。 */
  lastError?: string;
  /** 路径。 */
  path?: string;
  /** 版本号。 */
  version?: string;
  /** Schema 版本。 */
  schemaVersion?: number;
  /** 表数量。 */
  tableCount?: number;
  /** 连接池指标。 */
  pool?: Record<string, unknown>;
}

export interface DatabaseTestResult {
  /** 是否连接成功。 */
  connected: boolean;
  /** 数据库是否存在。 */
  databaseExists?: boolean;
  /** 版本号。 */
  version?: string;
  /** 提示信息。 */
  message: string;
}

export interface DatabaseInitializeResult extends DatabaseConfig {
  /** 是否创建数据库。 */
  databaseCreated?: boolean;
  /** 提示信息。 */
  message?: string;
}

export interface LagConfig {
  /** 是否启用。 */
  enabled: boolean;
  /** 间隔秒数。 */
  intervalSeconds: number;
  /** 采集模式。 */
  mode: 'PRIMARY_PER_TOPIC' | 'ALL_ACTIVE' | string;
  /** 明细保留天数。 */
  retentionDays: number;
  /** 小时数据保留天数。 */
  hourRetentionDays: number;
}

export interface GlobalConfig {
  /** 空库时是否写入演示数据。 */
  seedMockOnEmpty: boolean;
  /** 扫描间隔（秒）。 */
  scanIntervalSec: number;
  /** 数据库配置。 */
  database: DatabaseConfig;
  /** 消费延迟。 */
  lag: LagConfig;
}

export interface LagCapacity {
  /** 分区数。 */
  partitions?: number;
  /** 间隔秒数。 */
  intervalSeconds?: number;
  /** 明细保留天数。 */
  retentionDays?: number;
  /** Lag 明细行数。 */
  lagRows?: number;
  /** Lag 小时行数。 */
  lagHourRows?: number;
  /** 日均行数。 */
  rowsPerDay?: number;
  /** 窗口内行数。 */
  rowsInWindow?: number;
  /** 容量等级。 */
  level?: string;
  /** 告警阈值。 */
  warnRows?: number;
  /** 危险阈值。 */
  dangerRows?: number;
  /** 全活跃模式确认阈值。 */
  allActiveConfirmRows?: number;
}

export interface LagStatus extends LagConfig {
  /** 是否运行中。 */
  running?: boolean;
  /** 最近采集时间。 */
  lastCollectAt?: number;
  /** 最近成功时间。 */
  lastSuccessAt?: number;
  /** 最近错误。 */
  lastError?: string;
  /** 最近采集结果。 */
  lastResult?: Record<string, unknown>;
  options?: {
    /** 可选间隔。 */
    intervals?: number[];
    /** 可选模式。 */
    modes?: string[];
    /** 明细保留天数。 */
    retentionDays?: number[];
    /** 小时数据保留天数。 */
    hourRetentionDays?: number[];
  };
  /** 容量评估。 */
  capacity?: LagCapacity;
}

export interface SourceConfig {
  /** 唯一标识。 */
  id?: string;
  /** 名称。 */
  name: string;
  /** 类型。 */
  type: 'SFTP' | 'LOCAL' | 'MOUNT' | string;
  /** 是否启用。 */
  enabled: boolean;
  /** 采集节点标识。 */
  nodeId: string;
  /** 主机地址。 */
  host?: string;
  /** 端口。 */
  port?: number;
  /** 用户名。 */
  username?: string;
  /** 认证方式。 */
  authType?: 'PASSWORD' | 'PRIVATE_KEY' | string;
  /** 密码（提交掩码表示不修改）。 */
  password?: string;
  /** 私钥路径。 */
  privateKeyPath?: string;
  /** 私钥口令。 */
  privateKeyPassphrase?: string;
  /** 远端目录。 */
  remoteDir: string;
  /** 文件名匹配规则。 */
  glob?: string;
  /** 是否递归子目录。 */
  recursive?: boolean;
  /** 文件格式。 */
  format?: 'AUTO' | 'SNAPSHOT_JSON' | 'JSONL' | string;
  /** 计数器模式。 */
  counterMode?: 'CUMULATIVE' | 'DELTA' | string;
  /** 扫描间隔（秒）。 */
  scanIntervalSec?: number;
  /** 主机密钥校验策略。 */
  hostKeyCheck?: 'ACCEPT_NEW' | 'STRICT' | 'OFF' | string;
  /** known_hosts 路径。 */
  knownHostsPath?: string;
  /** 运行状态。 */
  state?: string;
  /** 最近扫描时间。 */
  lastScanAt?: number;
  /** 最近成功时间。 */
  lastSuccessAt?: number;
  /** 文件数。 */
  files?: number;
  /** 最近文件。 */
  lastFile?: string;
  /** 新增记录数。 */
  inserted?: number;
  /** 失败数。 */
  failed?: number;
  /** 跳过数。 */
  skipped?: number;
  /** 错误信息。 */
  error?: string;
  /** 耗时（毫秒）。 */
  durationMs?: number;
  /** 实际生效间隔（秒）。 */
  effectiveInterval?: number;
  /** 采集位置描述。 */
  describe?: string;
}

export interface SourceList {
  /** 列表数据。 */
  items: SourceConfig[];
  /** 扫描间隔（秒）。 */
  scanIntervalSec?: number;
  /** 计数汇总。 */
  totals?: { total: number; enabled: number; error: number };
}

export interface SourceTestResult {
  /** 是否成功。 */
  ok: boolean;
  /** 提示信息。 */
  message?: string;
  /** 执行步骤。 */
  steps?: string[];
  /** 文件数。 */
  files?: number;
  /** 抽样文件路径。 */
  samplePath?: string;
  /** 快照数。 */
  snapshots?: number;
  /** 样本数。 */
  samples?: number;
  /** 坏行数。 */
  badLines?: number;
  /** 丢弃 Topic 数。 */
  droppedTopics?: number;
}

export interface SourceSyncResult {
  /** 采集源 ID。 */
  sourceId?: string;
  /** 名称。 */
  name?: string;
  /** 运行状态。 */
  state?: string;
  /** 新增记录数。 */
  inserted?: number;
  /** 更新记录数。 */
  updated?: number;
  /** 跳过数。 */
  skipped?: number;
  /** 失败数。 */
  failed?: number;
  /** 文件数。 */
  files?: number;
  /** 错误信息。 */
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
  testDatabaseForm(body: Partial<DatabaseConfig>): Promise<DatabaseTestResult> {
    return Request.post(`${BASE}/config/database/test-form`, body);
  },
  initializeDatabase(
    body: Partial<DatabaseConfig> & { createDatabase?: boolean },
  ): Promise<DatabaseInitializeResult> {
    return Request.post(`${BASE}/config/database/initialize`, body);
  },
  rebuildDatabase(): Promise<DatabaseConfig & { seeded?: boolean }> {
    return Request.post(`${BASE}/config/database/rebuild`, {});
  },
};
