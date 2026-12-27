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
  /** 开始时间。 */
  from?: number;
  /** 结束时间。 */
  to?: number;
  /** node。 */
  node?: string;
}

/** 分钟级曲线点（/stats/overview、/stats/topics/{topic}） */
export interface MinutePoint {
  /** time。 */
  time: number;
  /** produced。 */
  produced: number;
  /** consumed。 */
  consumed: number;
  /** 失败数。 */
  failed: number;
  /** interval Sec。 */
  intervalSec: number;
  /** produce Rate。 */
  produceRate: number;
  /** consume Rate。 */
  consumeRate: number;
  /** 仅单 Topic 接口返回：当日 00:00 起累计生产 */
  producedTotal?: number;
  /** 仅单 Topic 接口返回：当日 00:00 起累计消费 */
  consumedTotal?: number;
}

export interface OverviewTopicRow {
  /** Topic 名称。 */
  topic: string;
  /** produced。 */
  produced: number;
  /** consumed。 */
  consumed: number;
  /** 失败数。 */
  failed: number;
  /** produce Rate。 */
  produceRate: number;
  /** consume Rate。 */
  consumeRate: number;
}

export interface OverviewKpis {
  /** produced。 */
  produced: number;
  /** consumed。 */
  consumed: number;
  /** 失败数。 */
  failed: number;
  /** produce Rate Avg。 */
  produceRateAvg: number;
  /** consume Rate Avg。 */
  consumeRateAvg: number;
  /** produce Rate Now。 */
  produceRateNow: number;
  /** consume Rate Now。 */
  consumeRateNow: number;
  /** topic Count。 */
  topicCount: number;
  /** last Ingest At。 */
  lastIngestAt: number;
  /** prev Produced。 */
  prevProduced: number;
  /** prev Consumed。 */
  prevConsumed: number;
  /** prev Failed。 */
  prevFailed: number;
  /** prev Has Data。 */
  prevHasData: boolean;
}

export interface OverviewData {
  /** 开始时间。 */
  from: number;
  /** 结束时间。 */
  to: number;
  /** node。 */
  node: string;
  /** window Seconds。 */
  windowSeconds: number;
  /** kpis。 */
  kpis: OverviewKpis;
  /** series。 */
  series: MinutePoint[];
  /** topics。 */
  topics: OverviewTopicRow[];
}

export interface TopicNodeShare {
  /** produced。 */
  produced: number;
  /** consumed。 */
  consumed: number;
}

export interface TopicDetailData {
  /** Topic 名称。 */
  topic: string;
  /** 开始时间。 */
  from: number;
  /** 结束时间。 */
  to: number;
  /** node。 */
  node: string;
  /** kpis。 */
  kpis: OverviewKpis;
  /** series。 */
  series: MinutePoint[];
  /** key 为 node_id */
  nodes: Record<string, TopicNodeShare>;
}

export interface MinuteRow {
  /** stat_minute。 */
  stat_minute: number;
  /** node_id。 */
  node_id: string;
  /** produced。 */
  produced: number;
  /** consumed。 */
  consumed: number;
  /** 失败数。 */
  failed: number;
  /** interval_sec。 */
  interval_sec: number;
}

export interface MinutePage {
  /** 总记录数。 */
  total: number;
  /** 页码。 */
  page: number;
  /** 每页条数。 */
  pageSize: number;
  /** 列表数据。 */
  items: MinuteRow[];
}

export interface NodeMeta {
  /** label。 */
  label?: string;
  /** long。 */
  long?: string;
  /** 主机地址。 */
  host?: string;
  /** produce。 */
  produce?: number;
}

export interface BootstrapData {
  /** source。 */
  source?: string;
  /** seed Date。 */
  seedDate?: string;
  /** day End。 */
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
