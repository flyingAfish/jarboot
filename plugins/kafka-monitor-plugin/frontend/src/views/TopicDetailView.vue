<!--
  Topic 消费详情：分区位点、消费 Lag 与趋势分析。
-->
<template>
  <div class="km-view">
    <div class="km-crumb">
      <el-button link type="primary" size="small" @click="emit('back')">概览</el-button>
      <span class="km-sep">/</span>
      <b>{{ topic }}</b>
    </div>

    <div class="km-head">
      <div>
        <div class="km-title-row">
          <h2>{{ topic }}</h2>
          <el-tag size="small" :type="(kpis?.failed || 0) > 0 ? 'danger' : 'success'" effect="plain">
            {{ (kpis?.failed || 0) > 0 ? '存在失败' : '消费正常' }}
          </el-tag>
        </div>
        <p>单 Topic 视角 · 时间范围与节点过滤和概览共用；累计列按后端自然日 00:00 口径计算</p>
      </div>
      <el-button size="small" @click="emit('back')">返回概览</el-button>
    </div>

    <RangeToolbar
      v-model:range="monitorUi.range"
      v-model:node="monitorUi.node"
      :loading="loading"
      :countdown="countdown"
      :hint="windowHint"
      @refresh="loadAll"
    />

    <el-result
      v-if="errorMsg"
      icon="warning"
      title="Topic 数据不可用"
      :sub-title="errorMsg"
      class="km-error"
    >
      <template #extra>
        <el-button size="small" @click="emit('back')">返回概览</el-button>
        <el-button type="primary" size="small" @click="loadAll">重试</el-button>
      </template>
    </el-result>

    <template v-else>
      <div v-if="nodeShares.length" class="km-node-bar card-like">
        <span class="km-node-title">节点生产分布</span>
        <div class="km-node-track">
          <div
            v-for="n in nodeShares"
            :key="n.node"
            class="km-node-seg"
            :style="{ width: n.percent + '%', background: n.color }"
            :title="`${n.label} ${n.percent}%`"
          />
        </div>
        <div class="km-node-legend">
          <span v-for="n in nodeShares" :key="n.node">
            <i :style="{ background: n.color }" />{{ n.label }} {{ n.percent }}%
          </span>
        </div>
      </div>

      <KpiCards :kpis="kpis" topic-mode />

      <el-card shadow="never" class="km-card">
        <template #header>
          <div class="km-card-head">
            <div>
              <h3>Topic 速率曲线</h3>
              <p>每分钟一个采样点 · 速率 = 该分钟增量 ÷ 采集间隔秒数</p>
            </div>
            <div class="km-head-right">
              <div class="km-chart-stats">
                <div><span>当前</span><b>{{ chartStats.current }}</b><i>条/s</i></div>
                <div><span>均值</span><b>{{ chartStats.mean }}</b><i>条/s</i></div>
                <div><span>峰值</span><b>{{ chartStats.peak }}</b><i>条/s</i></div>
              </div>
              <el-radio-group v-model="metric" size="small">
                <el-radio-button value="produce">生产速率</el-radio-button>
                <el-radio-button value="consume">消费速率</el-radio-button>
              </el-radio-group>
            </div>
          </div>
        </template>
        <RateChart :points="detail?.series || []" :metric="metric" />
      </el-card>

      <el-card shadow="never" class="km-card">
        <template #header>
          <div class="km-card-head">
            <div class="km-table-title">
              <h3>每分钟明细</h3>
              <el-tag size="small" type="info" effect="plain">{{ minutes?.total || 0 }}</el-tag>
            </div>
            <span class="km-hint-text">按分钟、节点逐行返回；分页为服务端分页</span>
          </div>
        </template>

        <el-table :data="minutes?.items || []" size="small" stripe class="km-table">
          <el-table-column label="时间" min-width="130">
            <template #default="{ row }">{{ fmtMinute(row.stat_minute) }}</template>
          </el-table-column>
          <el-table-column label="节点" min-width="130">
            <template #default="{ row }">{{ nodeLabel(row.node_id) }}</template>
          </el-table-column>
          <el-table-column label="生产条数" min-width="110" sortable :sort-by="'produced'">
            <template #default="{ row }">{{ fmtInt(row.produced) }}</template>
          </el-table-column>
          <el-table-column label="消费条数" min-width="110" sortable :sort-by="'consumed'">
            <template #default="{ row }">{{ fmtInt(row.consumed) }}</template>
          </el-table-column>
          <el-table-column label="失败" min-width="90">
            <template #default="{ row }">
              <span :class="{ 'km-fail': row.failed > 0 }">{{ fmtInt(row.failed) }}</span>
            </template>
          </el-table-column>
          <el-table-column label="采集间隔(s)" min-width="110">
            <template #default="{ row }">{{ row.interval_sec }}</template>
          </el-table-column>
          <template #empty>
            <el-empty description="当前范围暂无分钟明细" :image-size="80" />
          </template>
        </el-table>

        <div class="km-pager">
          <el-pagination
            background
            small
            layout="total, prev, pager, next"
            :total="minutes?.total || 0"
            :page-size="pageSize"
            :current-page="page"
            @current-change="onPageChange"
          />
        </div>
      </el-card>
    </template>
  </div>
</template>

<script setup lang="ts">
/**
 * Topic 详情：节点分布、KPI、速率曲线、分钟明细分页。
 * 累计生产/消费由后端在 series 中按自然日口径给出；lag 趋势属于第二阶段 Admin 消费视图。
 */
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue';
import RangeToolbar from '../components/RangeToolbar.vue';
import KpiCards from '../components/KpiCards.vue';
import RateChart from '../components/RateChart.vue';
import { monitorApi, type MinutePage, type TopicDetailData } from '../api/monitor';
import { currentRange, loadNodes, monitorUi, nodeLabel, setAnchor } from '../store';
import { fmtDateTime, fmtInt, fmtMinute, fmtRate } from '../utils/format';

const props = defineProps<{ topic: string }>();
const emit = defineEmits<{ (e: 'back'): void }>();

const detail = ref<TopicDetailData | null>(null);
const minutes = ref<MinutePage | null>(null);
const loading = ref(false);
const errorMsg = ref('');
const metric = ref<'produce' | 'consume'>('produce');
const page = ref(1);
const pageSize = 50;
const countdown = ref(60);
let timer: ReturnType<typeof setInterval> | null = null;

const kpis = computed(() => detail.value?.kpis);

const windowHint = computed(() => {
  if (!detail.value?.from || !detail.value?.to) return '统计窗口 —';
  return `统计窗口 ${fmtDateTime(detail.value.from)} ~ ${fmtDateTime(detail.value.to)}`;
});

const chartStats = computed(() => {
  const series = detail.value?.series || [];
  const key = metric.value === 'produce' ? 'produceRate' : 'consumeRate';
  if (!series.length) return { current: '—', mean: '—', peak: '—' };
  const values = series.map(p => Number((p as any)[key]) || 0);
  return {
    current: fmtRate(values[values.length - 1]),
    mean: fmtRate(values.reduce((a, b) => a + b, 0) / values.length),
    peak: fmtRate(Math.max(...values)),
  };
});

const PALETTE = ['#1db88a', '#4a9bff', '#f0b429', '#a66bff', '#ff6b81', '#22d3ee', '#f97316'];

const nodeShares = computed(() => {
  const nodes = detail.value?.nodes || {};
  const rows = Object.entries(nodes).map(([node, v]) => ({
    node,
    label: nodeLabel(node),
    produced: Number(v.produced) || 0,
  }));
  const total = rows.reduce((a, b) => a + b.produced, 0);
  return rows
    .sort((a, b) => b.produced - a.produced)
    .map((r, i) => ({
      ...r,
      percent: total > 0 ? Math.round((r.produced / total) * 1000) / 10 : 0,
      color: PALETTE[i % PALETTE.length],
    }));
});

async function loadDetail(): Promise<void> {
  const range = currentRange();
  const resp = await monitorApi.topic(props.topic, { ...range, node: monitorUi.node });
  detail.value = resp;
  setAnchor(resp.to);
}

async function loadMinutes(): Promise<void> {
  const range = currentRange();
  minutes.value = await monitorApi.minutes(props.topic, {
    ...range,
    node: monitorUi.node,
    page: page.value,
    pageSize,
  });
}

async function loadAll(): Promise<void> {
  loading.value = true;
  errorMsg.value = '';
  try {
    // 详情与分页互不依赖，但 404 等主错误以详情接口为准
    await loadDetail();
    await loadMinutes();
    countdown.value = 60;
  } catch (e: any) {
    errorMsg.value = e?.msg || e?.message || 'Topic 详情加载失败';
  } finally {
    loading.value = false;
  }
}

function onPageChange(p: number): void {
  page.value = p;
  void loadMinutes();
}

function startTimer(): void {
  stopTimer();
  timer = setInterval(() => {
    countdown.value -= 1;
    if (countdown.value <= 0) void loadAll();
  }, 1000);
}
function stopTimer(): void {
  if (timer) clearInterval(timer);
  timer = null;
}

watch(
  () => [monitorUi.range, monitorUi.node],
  () => {
    page.value = 1;
    void loadAll();
  },
);

onMounted(async () => {
  await loadNodes();
  await loadAll();
  startTimer();
});
onBeforeUnmount(stopTimer);
</script>

<style scoped>
.km-view {
  padding: 4px 2px 24px;
}
.km-crumb {
  display: flex;
  align-items: center;
  gap: 8px;
  margin-bottom: 10px;
  color: var(--jb-text-3, #8a93a6);
  font-size: 12px;
}
.km-sep {
  opacity: 0.5;
}
.km-crumb b {
  color: var(--jb-text-2, #c2c9d6);
}
.km-head {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 14px;
  margin-bottom: 14px;
}
.km-title-row {
  display: flex;
  align-items: center;
  gap: 10px;
}
.km-head h2 {
  margin: 0;
  color: var(--jb-text, #e8ecf3);
  font-size: 19px;
  font-weight: 700;
  word-break: break-all;
}
.km-head p {
  margin: 6px 0 0;
  color: var(--jb-text-3, #8a93a6);
  font-size: 12px;
}
.km-error {
  border: 1px solid var(--jb-line, rgba(128, 140, 160, 0.2));
  border-radius: 12px;
  background: var(--jb-panel, rgba(255, 255, 255, 0.02));
}
.card-like,
.km-card {
  border: 1px solid var(--jb-line, rgba(128, 140, 160, 0.2));
  border-radius: 12px;
  background: var(--jb-panel, rgba(255, 255, 255, 0.02));
}
.km-node-bar {
  display: flex;
  align-items: center;
  gap: 14px;
  flex-wrap: wrap;
  padding: 12px 16px;
  margin-bottom: 14px;
}
.km-node-title {
  color: var(--jb-text-2, #c2c9d6);
  font-size: 12.5px;
  white-space: nowrap;
}
.km-node-track {
  display: flex;
  flex: 1;
  min-width: 200px;
  height: 10px;
  overflow: hidden;
  border-radius: 6px;
  background: var(--jb-fill, rgba(128, 140, 160, 0.16));
}
.km-node-seg {
  height: 100%;
  transition: width 0.3s;
}
.km-node-legend {
  display: flex;
  gap: 14px;
  flex-wrap: wrap;
  color: var(--jb-text-3, #8a93a6);
  font-size: 11.5px;
}
.km-node-legend i {
  display: inline-block;
  width: 7px;
  height: 7px;
  margin-right: 5px;
  border-radius: 50%;
}
.km-card {
  margin-bottom: 14px;
}
.km-card :deep(.el-card__header) {
  padding: 12px 16px;
}
.km-card :deep(.el-card__body) {
  padding: 14px 16px 16px;
}
.km-card-head {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 14px;
  flex-wrap: wrap;
}
.km-card-head h3 {
  margin: 0;
  color: var(--jb-text, #e8ecf3);
  font-size: 14px;
  font-weight: 650;
}
.km-card-head p {
  margin: 5px 0 0;
  color: var(--jb-text-3, #8a93a6);
  font-size: 12px;
}
.km-head-right {
  display: flex;
  align-items: center;
  gap: 16px;
  flex-wrap: wrap;
}
.km-chart-stats {
  display: flex;
  gap: 18px;
}
.km-chart-stats > div {
  display: flex;
  align-items: baseline;
  gap: 5px;
  font-size: 11.5px;
  color: var(--jb-text-3, #8a93a6);
}
.km-chart-stats b {
  color: var(--jb-text, #e8ecf3);
  font-size: 15px;
  font-weight: 700;
}
.km-chart-stats i {
  font-style: normal;
  font-size: 10.5px;
}
.km-table-title {
  display: flex;
  align-items: center;
  gap: 8px;
}
.km-hint-text {
  color: var(--jb-text-3, #8a93a6);
  font-size: 11.5px;
}
.km-fail {
  color: #ff6b81;
  font-weight: 600;
}
.km-pager {
  display: flex;
  justify-content: flex-end;
  margin-top: 12px;
}
:deep(.km-table) {
  --el-table-bg-color: transparent;
  --el-table-tr-bg-color: transparent;
  --el-table-header-bg-color: var(--jb-panel-2, rgba(255, 255, 255, 0.03));
}
</style>
