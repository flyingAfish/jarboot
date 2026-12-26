/**
 * kafka-monitor-plugin 后端接口封装。
 * 统一前缀 /api/jarboot/plugin-kafka，所有方法返回已解包的 data（见宿主 Request 拦截器）。
 *
 * 第一阶段只包含「概览 / Topic 详情」用到的查询接口；
 * Admin 集群、采集目录、Lag、MySQL 配置等在第二阶段按视图补充。
 */
import { Request } from '../sdk';

const BASE = '/api/jarboot/plugin-kafka';

/** 时间范围/节点查询参数；from=to=0 时后端以最新入库分钟为锚点回退 1 小时 */
export interface MonitorRangeQuery {
  from?: number;
  to?: number;
  node?: string;
}

/** 分钟级曲线点（/stats/overview、/stats/topics/{topic}） */
export interface MinutePoint {
  time: number;
  produced: number;
  consumed: number;
  failed: number;
  intervalSec: number;
  produceRate: number;
  consumeRate: number;
  /** 仅单 Topic 接口返回：当日 00:00 起累计生产 */
  producedTotal?: number;
  /** 仅单 Topic 接口返回：当日 00:00 起累计消费 */
  consumedTotal?: number;
}

export interface OverviewTopicRow {
  topic: string;
  produced: number;
  consumed: number;
  failed: number;
  produceRate: number;
  consumeRate: number;
}

export interface OverviewKpis {
  produced: number;
  consumed: number;
  failed: number;
  produceRateAvg: number;
  consumeRateAvg: number;
  produceRateNow: number;
  consumeRateNow: number;
  topicCount: number;
  lastIngestAt: number;
  prevProduced: number;
  prevConsumed: number;
  prevFailed: number;
  prevHasData: boolean;
}

export interface OverviewData {
  from: number;
  to: number;
  node: string;
  windowSeconds: number;
  kpis: OverviewKpis;
  series: MinutePoint[];
  topics: OverviewTopicRow[];
}

export interface TopicNodeShare {
  produced: number;
  consumed: number;
}

export interface TopicDetailData {
  topic: string;
  from: number;
  to: number;
  node: string;
  kpis: OverviewKpis;
  series: MinutePoint[];
  /** key 为 node_id */
  nodes: Record<string, TopicNodeShare>;
}

export interface MinuteRow {
  stat_minute: number;
  node_id: string;
  produced: number;
  consumed: number;
  failed: number;
  interval_sec: number;
}

export interface MinutePage {
  total: number;
  page: number;
  pageSize: number;
  items: MinuteRow[];
}

export interface NodeMeta {
  label?: string;
  long?: string;
  host?: string;
  produce?: number;
}

export interface BootstrapData {
  source?: string;
  seedDate?: string;
  dayEnd?: number;
  /** key 为 node_id */
  nodes?: Record<string, NodeMeta>;
  [key: string]: unknown;
}

export const monitorApi = {
  /** 首屏引导：节点字典、种子信息等（依赖插件 MySQL，失败时页面降级为仅“全部节点”） */
  bootstrap(): Promise<BootstrapData> {
    return Request.get(`${BASE}/bootstrap`, {});
  },

  overview(query: MonitorRangeQuery): Promise<OverviewData> {
    return Request.get(`${BASE}/stats/overview`, { node: 'all', ...query });
  },

  topic(topic: string, query: MonitorRangeQuery): Promise<TopicDetailData> {
    return Request.get(`${BASE}/stats/topics/${encodeURIComponent(topic)}`, {
      node: 'all',
      ...query,
    });
  },

  minutes(topic: string, query: MonitorRangeQuery & { page: number; pageSize: number }): Promise<MinutePage> {
    return Request.get(`${BASE}/stats/topics/${encodeURIComponent(topic)}/minutes`, {
      node: 'all',
      page: 1,
      pageSize: 50,
      ...query,
    });
  },
};
