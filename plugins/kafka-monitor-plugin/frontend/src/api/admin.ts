/**
 * Kafka Admin 接口封装：集群配置、实时快照、Topic、消费者组、消费延迟。
 * 后端对 LIVE 集群实时调用 Kafka AdminClient；DEMO 集群读取插件 MySQL 快照表。
 */
import { Request } from '../sdk';

const BASE = '/api/jarboot/plugin-kafka';

export interface PageResult<T> {
  total: number;
  page: number;
  pageSize: number;
  items: T[];
}

export interface ClusterSummary {
  key: string;
  name?: string;
  env?: string;
  status?: string;
  bootstrap?: string;
  version?: string;
  clusterId?: string;
  controller?: number;
  sourceType?: string;
  live?: boolean;
  rf?: number;
  topicTotal?: number;
  partitionTotal?: number;
  groupTotal?: number;
  urp?: number;
  offline?: number;
  disk?: number;
  security?: string;
  updatedAt?: number;
  brokers?: BrokerInfo[];
}

export interface BrokerInfo {
  id: number;
  host?: string;
  port?: number;
  rack?: string;
  leaders?: number;
  replicas?: number;
}

export interface ClusterSnapshot {
  clusterId: string;
  generatedAt: number;
  syncedAt?: number;
  stale?: boolean;
  error?: string | null;
  live?: boolean;
  status?: string;
  cluster?: {
    kafkaClusterId?: string;
    controllerId?: number;
    brokers?: BrokerInfo[];
    version?: string;
    security?: string;
    bootstrap?: string;
  };
  counts?: {
    topics?: number;
    partitions?: number;
    replicas?: number;
    groups?: number;
    underReplicated?: number;
    offline?: number;
    defaultReplicationFactor?: number;
  };
}

export interface TopicRow {
  name: string;
  partitions: number;
  rf: number;
  retention?: string;
  size?: string;
  policy?: string;
  internal?: boolean;
  status?: string;
  urp?: number;
  offline?: number;
  earliestOffset?: number;
  latestOffset?: number;
  offsetError?: boolean;
}

export interface PartitionDetail {
  partition: number;
  leader: number;
  replicas: number[];
  isr: number[];
  beginOffset?: number;
  endOffset?: number;
}

export interface TopicDetail extends TopicRow {
  configs?: Record<string, string>;
  partitionDetails?: PartitionDetail[];
}

export interface GroupRow {
  name: string;
  state?: string;
  members?: number;
  topics?: string;
  lag?: number;
  coordinator?: number;
}

export interface GroupLagRow {
  topic: string;
  partition: number;
  committed: number;
  logEnd: number;
  lag: number;
}

export interface GroupMember {
  memberId: string;
  clientId?: string;
  host?: string;
  assignments?: { topic: string; partitions: number[] }[];
}

export interface GroupDetail {
  name: string;
  state?: string;
  coordinator?: number;
  members?: GroupMember[];
  subscriptions?: string[];
  lag?: GroupLagRow[];
  filteredLag?: number;
}

export interface ConsumptionPartition {
  partition: number;
  current: number | null;
  logEnd: number;
  lag: number;
  rate?: number;
  status?: string;
  noCommit?: boolean;
}

export interface ConsumptionPartitions {
  clusterId: string;
  topic: string;
  group: string;
  live?: boolean;
  collectTime?: number;
  empty?: boolean;
  partitions: ConsumptionPartition[];
  totalLag?: number;
  maxLag?: number;
  maxPartition?: number;
}

export interface ConsumptionLatestRow extends ConsumptionPartition {
  topic: string;
  group: string;
  collectTime?: number;
}

export interface ConsumptionLatest {
  clusterId: string;
  topic: string;
  group: string;
  empty?: boolean;
  items: ConsumptionLatestRow[];
  totalLag?: number;
  maxLag?: number;
  maxTopic?: string;
  maxGroup?: string;
  maxPartition?: number;
  topicCount?: number;
  groupCount?: number;
  collectTime?: number;
  latestCollectTime?: number;
  truncated?: boolean;
  topicOptions?: string[];
  groupOptions?: string[];
  pairs?: { topic: string; group: string }[];
}

export interface LagTrendSeries {
  partition: number;
  points: { time: number; lag: number }[];
}

export interface LagTrend {
  clusterId: string;
  topic: string;
  group: string;
  live?: boolean;
  from: number;
  to: number;
  downsampled?: boolean;
  empty?: boolean;
  series: LagTrendSeries[];
}

export interface ClusterForm {
  key?: string;
  name?: string;
  env?: string;
  bootstrap?: string;
  security?: string;
  securityProtocol?: string;
  username?: string;
  password?: string;
  truststore?: string;
  truststorePassword?: string;
  timeoutMs?: number;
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
