/**
 * Kafka Admin 接口封装：集群配置、实时快照、Topic、消费者组、消费延迟。
 * 后端对 LIVE 集群实时调用 Kafka AdminClient；DEMO 集群读取插件 MySQL 快照表。
 */
import { Request } from '../sdk';

const BASE = '/api/jarboot/plugin-kafka';

export interface PageResult<T> {
  /** 总记录数。 */
  total: number;
  /** 页码。 */
  page: number;
  /** 每页条数。 */
  pageSize: number;
  /** 列表数据。 */
  items: T[];
}

export interface ClusterSummary {
  /** key。 */
  key: string;
  /** 名称。 */
  name?: string;
  /** env。 */
  env?: string;
  /** 状态。 */
  status?: string;
  /** bootstrap。 */
  bootstrap?: string;
  /** 版本号。 */
  version?: string;
  /** 集群 ID。 */
  clusterId?: string;
  /** controller。 */
  controller?: number;
  /** source Type。 */
  sourceType?: string;
  /** live。 */
  live?: boolean;
  /** rf。 */
  rf?: number;
  /** topic Total。 */
  topicTotal?: number;
  /** partition Total。 */
  partitionTotal?: number;
  /** group Total。 */
  groupTotal?: number;
  /** urp。 */
  urp?: number;
  /** offline。 */
  offline?: number;
  /** disk。 */
  disk?: number;
  /** security。 */
  security?: string;
  /** updated At。 */
  updatedAt?: number;
  /** brokers。 */
  brokers?: BrokerInfo[];
}

export interface BrokerInfo {
  /** 唯一标识。 */
  id: number;
  /** 主机地址。 */
  host?: string;
  /** 端口。 */
  port?: number;
  /** rack。 */
  rack?: string;
  /** leaders。 */
  leaders?: number;
  /** replicas。 */
  replicas?: number;
}

export interface ClusterSnapshot {
  /** 集群 ID。 */
  clusterId: string;
  /** generated At。 */
  generatedAt: number;
  /** synced At。 */
  syncedAt?: number;
  /** stale。 */
  stale?: boolean;
  /** 错误信息。 */
  error?: string | null;
  /** live。 */
  live?: boolean;
  /** 状态。 */
  status?: string;
  cluster?: {
    /** kafka Cluster Id。 */
    kafkaClusterId?: string;
    /** controller Id。 */
    controllerId?: number;
    /** brokers。 */
    brokers?: BrokerInfo[];
    /** 版本号。 */
    version?: string;
    /** security。 */
    security?: string;
    /** bootstrap。 */
    bootstrap?: string;
  };
  counts?: {
    /** topics。 */
    topics?: number;
    /** 分区数。 */
    partitions?: number;
    /** replicas。 */
    replicas?: number;
    /** groups。 */
    groups?: number;
    /** under Replicated。 */
    underReplicated?: number;
    /** offline。 */
    offline?: number;
    /** default Replication Factor。 */
    defaultReplicationFactor?: number;
  };
}

export interface TopicRow {
  /** 名称。 */
  name: string;
  /** 分区数。 */
  partitions: number;
  /** rf。 */
  rf: number;
  /** retention。 */
  retention?: string;
  /** size。 */
  size?: string;
  /** policy。 */
  policy?: string;
  /** internal。 */
  internal?: boolean;
  /** 状态。 */
  status?: string;
  /** urp。 */
  urp?: number;
  /** offline。 */
  offline?: number;
  /** earliest Offset。 */
  earliestOffset?: number;
  /** latest Offset。 */
  latestOffset?: number;
  /** offset Error。 */
  offsetError?: boolean;
}

export interface PartitionDetail {
  /** 分区编号。 */
  partition: number;
  /** leader。 */
  leader: number;
  /** replicas。 */
  replicas: number[];
  /** isr。 */
  isr: number[];
  /** begin Offset。 */
  beginOffset?: number;
  /** end Offset。 */
  endOffset?: number;
}

export interface TopicDetail extends TopicRow {
  /** configs。 */
  configs?: Record<string, string>;
  /** partition Details。 */
  partitionDetails?: PartitionDetail[];
}

export interface GroupRow {
  /** 名称。 */
  name: string;
  /** 运行状态。 */
  state?: string;
  /** members。 */
  members?: number;
  /** topics。 */
  topics?: string;
  /** 消费延迟。 */
  lag?: number;
  /** coordinator。 */
  coordinator?: number;
}

export interface GroupLagRow {
  /** Topic 名称。 */
  topic: string;
  /** 分区编号。 */
  partition: number;
  /** 已提交位移。 */
  committed: number;
  /** 日志末端位移。 */
  logEnd: number;
  /** 日志位点差（log_end_offset - committed_offset）。 */
  logOffset: number;
}

export interface GroupMember {
  /** member Id。 */
  memberId: string;
  /** client Id。 */
  clientId?: string;
  /** 主机地址。 */
  host?: string;
  /** assignments。 */
  assignments?: { topic: string; partitions: number[] }[];
}

export interface GroupDetail {
  /** 名称。 */
  name: string;
  /** 运行状态。 */
  state?: string;
  /** coordinator。 */
  coordinator?: number;
  /** members。 */
  members?: GroupMember[];
  /** 订阅的 Topic。 */
  subscriptions?: string[];
  /** 分区位点差明细。 */
  lag?: GroupLagRow[];
  /** filtered Lag。 */
  filteredLag?: number;
}

export interface ConsumptionPartition {
  /** 分区编号。 */
  partition: number;
  /** current。 */
  current: number | null;
  /** 日志末端位移。 */
  logEnd: number;
  /** 日志位点差（log_end_offset - committed_offset）。 */
  logOffset: number;
  /** rate。 */
  rate?: number;
  /** 状态。 */
  status?: string;
  /** no Commit。 */
  noCommit?: boolean;
}

export interface ConsumptionPartitions {
  /** 集群 ID。 */
  clusterId: string;
  /** Topic 名称。 */
  topic: string;
  /** 消费者组。 */
  group: string;
  /** live。 */
  live?: boolean;
  /** 采集时间。 */
  collectTime?: number;
  /** empty。 */
  empty?: boolean;
  /** 分区数。 */
  partitions: ConsumptionPartition[];
  /** total Lag。 */
  totalLag?: number;
  /** max Lag。 */
  maxLag?: number;
  /** max Partition。 */
  maxPartition?: number;
}

export interface ConsumptionLatestRow extends ConsumptionPartition {
  /** Topic 名称。 */
  topic: string;
  /** 消费者组。 */
  group: string;
  /** 采集时间。 */
  collectTime?: number;
}

export interface ConsumptionLatest {
  /** 集群 ID。 */
  clusterId: string;
  /** Topic 名称。 */
  topic: string;
  /** 消费者组。 */
  group: string;
  /** empty。 */
  empty?: boolean;
  /** 列表数据。 */
  items: ConsumptionLatestRow[];
  /** total Lag。 */
  totalLag?: number;
  /** max Lag。 */
  maxLag?: number;
  /** max Topic。 */
  maxTopic?: string;
  /** max Group。 */
  maxGroup?: string;
  /** max Partition。 */
  maxPartition?: number;
  /** topic Count。 */
  topicCount?: number;
  /** group Count。 */
  groupCount?: number;
  /** 采集时间。 */
  collectTime?: number;
  /** latest Collect Time。 */
  latestCollectTime?: number;
  /** truncated。 */
  truncated?: boolean;
  /** topic Options。 */
  topicOptions?: string[];
  /** group Options。 */
  groupOptions?: string[];
  /** pairs。 */
  pairs?: { topic: string; group: string }[];
}

export interface LagTrendSeries {
  /** 分区编号。 */
  partition: number;
  /** 曲线数据点。 */
  points: { time: number; logOffset: number }[];
}

export interface LagTrend {
  /** 集群 ID。 */
  clusterId: string;
  /** Topic 名称。 */
  topic: string;
  /** 消费者组。 */
  group: string;
  /** live。 */
  live?: boolean;
  /** 开始时间。 */
  from: number;
  /** 结束时间。 */
  to: number;
  /** downsampled。 */
  downsampled?: boolean;
  /** empty。 */
  empty?: boolean;
  /** series。 */
  series: LagTrendSeries[];
}

export interface ClusterForm {
  /** key。 */
  key?: string;
  /** 名称。 */
  name?: string;
  /** env。 */
  env?: string;
  /** bootstrap。 */
  bootstrap?: string;
  /** security。 */
  security?: string;
  /** security Protocol。 */
  securityProtocol?: string;
  /** 用户名。 */
  username?: string;
  /** 密码（提交掩码表示不修改）。 */
  password?: string;
  /** truststore。 */
  truststore?: string;
  /** truststore Password。 */
  truststorePassword?: string;
  /** timeout Ms。 */
  timeoutMs?: number;
  /** rf。 */
  rf?: number;
}

function enc(value: string): string {
  return encodeURIComponent(value);
}

export const adminApi = {
  clusters(): Promise<ClusterSummary[]> {
    return Request.get(`${BASE}/admin/clusters`, {});
  },
  createCluster(body: ClusterForm): Promise<ClusterSummary> {
    return Request.post(`${BASE}/admin/clusters`, body);
  },
  updateCluster(key: string, body: ClusterForm): Promise<ClusterSummary> {
    return Request.put(`${BASE}/admin/clusters/${enc(key)}`, body);
  },
  deleteCluster(key: string): Promise<void> {
    return Request.delete(`${BASE}/admin/clusters/${enc(key)}`, {});
  },
  testCluster(body: ClusterForm): Promise<{ connected: boolean; message?: string; warning?: string; [k: string]: unknown }> {
    return Request.post(`${BASE}/admin/clusters/test`, body);
  },
  snapshot(key: string, refresh = false): Promise<ClusterSnapshot> {
    return Request.get(`${BASE}/admin/clusters/${enc(key)}/snapshot`, { refresh });
  },
  topics(
    key: string,
    /** query。 */
    query: { keyword?: string; onlyUnhealthy?: boolean; includeInternal?: boolean; page?: number; pageSize?: number },
  ): Promise<PageResult<TopicRow>> {
    return Request.get(`${BASE}/admin/clusters/${enc(key)}/topics`, {
      keyword: '',
      onlyUnhealthy: false,
      includeInternal: false,
      page: 1,
      pageSize: 50,
      ...query,
    });
  },
  topicDetail(key: string, topic: string): Promise<TopicDetail> {
    return Request.get(`${BASE}/admin/clusters/${enc(key)}/topics/${enc(topic)}`, {});
  },
  groups(
    key: string,
    /** query。 */
    query: { keyword?: string; state?: string; topic?: string; page?: number; pageSize?: number },
  ): Promise<PageResult<GroupRow>> {
    return Request.get(`${BASE}/admin/clusters/${enc(key)}/groups`, {
      keyword: '',
      state: '',
      topic: '',
      page: 1,
      pageSize: 50,
      ...query,
    });
  },
  groupDetail(key: string, group: string, topic = ''): Promise<GroupDetail> {
    return Request.get(`${BASE}/admin/clusters/${enc(key)}/groups/${enc(group)}`, { topic });
  },
  consumptionLatest(
    key: string,
    /** query。 */
    query: { topic?: string; group?: string; limit?: number },
  ): Promise<ConsumptionLatest> {
    return Request.get(`${BASE}/admin/clusters/${enc(key)}/consumption/latest`, {
      topic: '',
      group: '',
      limit: 2000,
      ...query,
    });
  },
  consumptionPartitions(key: string, topic: string, group = ''): Promise<ConsumptionPartitions> {
    return Request.get(`${BASE}/admin/clusters/${enc(key)}/consumption/${enc(topic)}/partitions`, { group });
  },
  trend(
    key: string,
    topic: string,
    /** query。 */
    query: { group?: string; from?: number; to?: number; partitions?: string; topN?: number; showAll?: boolean },
  ): Promise<LagTrend> {
    return Request.get(`${BASE}/admin/clusters/${enc(key)}/consumption/${enc(topic)}/trend`, {
      group: '',
      from: 0,
      to: 0,
      partitions: '',
      topN: 8,
      showAll: false,
      ...query,
    });
  },
};
