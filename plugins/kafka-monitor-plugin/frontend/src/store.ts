/**
 * 概览 / Topic 详情共享的查询状态与节点字典。
 *
 * 用模块级 reactive 而不是 pinia：插件与宿主共享 Vue，但不共享 pinia 实例约定，
 * 监控页状态仅本插件使用，单例 store 足够；keep-alive 缓存期间查询条件自然保留。
 */
import { reactive } from 'vue';
import { monitorApi, type NodeMeta } from './api/monitor';

export type RangeKey = 'hour' | 'six' | 'today';

export const RANGE_OPTIONS: { value: RangeKey; label: string }[] = [
  { value: 'hour', label: '近 1 小时' },
  { value: 'six', label: '近 6 小时' },
  { value: 'today', label: '今日' },
];

interface MonitorUiState {
  /** 时间范围。 */
  range: RangeKey;
  /** node。 */
  node: string;
  /** 后端返回的窗口右端（最新数据分钟 +1），作为 6 小时/今日 的计算锚点；0 表示交给后端默认 */
  anchorTo: number;
  /** nodes。 */
  nodes: Record<string, NodeMeta>;
  /** bootstrap Loaded。 */
  bootstrapLoaded: boolean;
  /** bootstrap Error。 */
  bootstrapError: string;
}

export const monitorUi = reactive<MonitorUiState>({
  range: 'hour',
  node: 'all',
  anchorTo: 0,
  nodes: {},
  bootstrapLoaded: false,
  bootstrapError: '',
});

/** 记录后端实际窗口，作为后续时间范围的锚点（跟随真实入库时间，而非本机当前时间） */
export function setAnchor(to: number): void {
  if (typeof to === 'number' && to > 0) {
    monitorUi.anchorTo = to;
  }
}

/**
 * 按当前范围计算 from/to。
 * anchorTo=0（首屏或数据库无数据）时返回 0/0，由后端按最新数据回退 1 小时。
 * “今日”按锚点所在自然日 00:00 起算。
 */
export function currentRange(): { from: number; to: number } {
  const to = monitorUi.anchorTo;
  if (!to) {
    return { from: 0, to: 0 };
  }
  if (monitorUi.range === 'hour') {
    return { from: to - 3600_000, to };
  }
  if (monitorUi.range === 'six') {
    return { from: to - 6 * 3600_000, to };
  }
  const dayStart = new Date(to);
  dayStart.setHours(0, 0, 0, 0);
  return { from: dayStart.getTime(), to };
}

/** 加载节点字典；失败不阻断监控查询（节点下拉退化为“全部节点”） */
export async function loadNodes(force = false): Promise<void> {
  if (monitorUi.bootstrapLoaded && !force) {
    return;
  }
  try {
    const data = await monitorApi.bootstrap();
    monitorUi.nodes = data?.nodes || {};
    monitorUi.bootstrapError = '';
  } catch (e: any) {
    monitorUi.bootstrapError = e?.msg || e?.message || '节点字典加载失败';
    monitorUi.nodes = {};
  } finally {
    monitorUi.bootstrapLoaded = true;
  }
}

/** 节点显示名：优先短标签，其次 long/host/nodeId */
export function nodeLabel(nodeId: string): string {
  if (!nodeId || nodeId === 'all') {
    return '全部节点';
  }
  const meta = monitorUi.nodes[nodeId];
  return meta?.label || meta?.long || meta?.host || nodeId;
}

/** 节点下拉选项；采集目录绑定具体节点时传 includeAll=false，避免出现虚拟汇总节点。 */
export function nodeOptions(includeAll = true): { value: string; label: string }[] {
  const options = includeAll ? [{ value: 'all', label: '全部节点' }] : [];
  Object.entries(monitorUi.nodes).forEach(([id, meta]) => {
    if (id === 'all') {
      return;
    }
    options.push({ value: id, label: meta.label || meta.long || meta.host || id });
  });
  return options;
}
