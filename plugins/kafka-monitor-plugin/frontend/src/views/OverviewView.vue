<!--
  监控总览：KPI、趋势图、采集源状态和快捷入口。
-->
<template>
  <div class="km-view">
    <RangeToolbar
      v-model:range="monitorUi.range"
      v-model:node="monitorUi.node"
      :loading="loading"
      :countdown="countdown"
      :hint="windowHint"
      @refresh="load"
    />

    <el-result
      v-if="errorMsg"
      icon="error"
      title="监控数据加载失败"
      :sub-title="errorMsg"
      class="km-error"
    >
      <template #extra>
        <el-button type="primary" size="small" @click="load">重试</el-button>
      </template>
    </el-result>

    <template v-else>
      <KpiCards :kpis="data?.kpis" />

      <el-card shadow="never" class="km-card">
        <template #header>
          <div class="km-card-head">
            <div>
              <h3>速率曲线</h3>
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
        <RateChart :points="data?.series || []" :metric="metric" />
        <div class="km-chart-note">
          <span>数据源：MySQL · kafka_topic_minute · 最近入库 {{ lastIngest }}</span>
          <span>纵轴单位：条/秒</span>
        </div>
      </el-card>

      <el-card shadow="never" class="km-card">
        <template #header>
          <div class="km-card-head">
            <div class="km-table-title">
              <h3>Topic 明细</h3>
              <el-tag size="small" type="info" effect="plain">{{ filteredTopics.length }}</el-tag>
            </div>
            <div class="km-head-right">
              <el-input
                v-model="keyword"
                size="small"
                clearable
                placeholder="搜索 Topic"
                class="km-search"
              >
                <template #prefix>
                  <el-icon><Search /></el-icon>
                </template>
              </el-input>
              <el-checkbox v-model="onlyFail" size="small">仅看失败</el-checkbox>
            </div>
          </div>
        </template>

        <el-table
          :data="filteredTopics"
          size="small"
          stripe
          highlight-current-row
          class="km-table"
          :default-sort="{ prop: 'produceRate', order: 'descending' }"
          @row-click="openTopic"
        >
          <el-table-column prop="topic" label="Topic" min-width="220" show-overflow-tooltip>
            <template #default="{ row }">
              <span class="km-topic-link">{{ row.topic }}</span>
            </template>
          </el-table-column>
          <el-table-column prop="produced" label="生产成功" min-width="120" sortable :sort-by="'produced'">
            <template #default="{ row }">{{ fmtInt(row.produced) }}</template>
          </el-table-column>
          <el-table-column prop="consumed" label="消费成功" min-width="120" sortable :sort-by="'consumed'">
            <template #default="{ row }">{{ fmtInt(row.consumed) }}</template>
          </el-table-column>
          <el-table-column prop="produceRate" label="生产速率(条/s)" min-width="130" sortable>
            <template #default="{ row }">{{ fmtRate(row.produceRate) }}</template>
          </el-table-column>
          <el-table-column prop="consumeRate" label="消费速率(条/s)" min-width="130" sortable>
            <template #default="{ row }">{{ fmtRate(row.consumeRate) }}</template>
          </el-table-column>
          <el-table-column prop="failed" label="失败" min-width="90" sortable>
            <template #default="{ row }">
              <span :class="{ 'km-fail': row.failed > 0 }">{{ fmtInt(row.failed) }}</span>
            </template>
          </el-table-column>
          <el-table-column label="操作" width="90" align="center">
            <template #default="{ row }">
              <el-button link type="primary" size="small" @click.stop="openTopic(row)">详情</el-button>
            </template>
          </el-table-column>
          <template #empty>
            <el-empty description="当前范围暂无 Topic 统计数据" :image-size="80" />
          </template>
        </el-table>

        <div class="km-table-foot">
          <span>合计 · {{ data?.topics?.length || 0 }} 个 Topic</span>
          <span>生产 <b>{{ fmtInt(kpis?.produced) }}</b></span>
          <span>消费 <b>{{ fmtInt(kpis?.consumed) }}</b></span>
          <span>生产速率 <b>{{ fmtRate(kpis?.produceRateAvg) }}</b> 条/s（窗口均值）</span>
          <span>消费速率 <b>{{ fmtRate(kpis?.consumeRateAvg) }}</b> 条/s（窗口均值）</span>
          <span>失败 <b :class="{ 'km-fail': (kpis?.failed || 0) > 0 }">{{ fmtInt(kpis?.failed) }}</b></span>
        </div>
      </el-card>
    </template>
  </div>
</template>

<script setup lang="ts">
/**
 * 监控概览：时间范围/节点过滤、KPI、速率曲线、Topic 汇总表。
 * 数据全部来自 /stats/overview；点击 Topic 进入 TopicDetailView（由 App 切换）。
 */
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue';
import RangeToolbar from '../components/RangeToolbar.vue';
import KpiCards from '../components/KpiCards.vue';
import RateChart from '../components/RateChart.vue';
import { monitorApi, type OverviewData } from '../api/monitor';
import { currentRange, loadNodes, monitorUi, setAnchor } from '../store';
import { fmtDateTime, fmtInt, fmtRate } from '../utils/format';

const emit = defineEmits<{ (e: 'open', topic: string): void }>();

const data = ref<OverviewData | null>(null);
const loading = ref(false);
const errorMsg = ref('');
const keyword = ref('');
const onlyFail = ref(false);
const metric = ref<'produce' | 'consume'>('produce');
const countdown = ref(60);
let timer: ReturnType<typeof setInterval> | null = null;

const kpis = computed(() => data.value?.kpis);

const windowHint = computed(() => {
  if (!data.value?.from || !data.value?.to) return '统计窗口 —';
  return `统计窗口 ${fmtDateTime(data.value.from)} ~ ${fmtDateTime(data.value.to)}`;
});

const lastIngest = computed(() =>
  kpis.value?.lastIngestAt ? fmtDateTime(kpis.value.lastIngestAt) : '—',
);

const chartStats = computed(() => {
  const series = data.value?.series || [];
  const key = metric.value === 'produce' ? 'produceRate' : 'consumeRate';
  if (!series.length) return { current: '—', mean: '—', peak: '—' };
  const values = series.map(p => Number((p as any)[key]) || 0);
  const current = values[values.length - 1];
  const mean = values.reduce((a, b) => a + b, 0) / values.length;
  const peak = Math.max(...values);
  return { current: fmtRate(current), mean: fmtRate(mean), peak: fmtRate(peak) };
});

const filteredTopics = computed(() => {
  const rows = data.value?.topics || [];
  const kw = keyword.value.trim().toLowerCase();
  return rows.filter(r => {
    if (onlyFail.value && !(r.failed > 0)) return false;
    if (kw && !r.topic.toLowerCase().includes(kw)) return false;
    return true;
  });
});

async function load(): Promise<void> {
  loading.value = true;
  errorMsg.value = '';
  try {
    const range = currentRange();
    const resp = await monitorApi.overview({ ...range, node: monitorUi.node });
    data.value = resp;
    setAnchor(resp.to);
    countdown.value = 60;
  } catch (e: any) {
    errorMsg.value = e?.msg || e?.message || '接口请求失败，请确认插件 MySQL 已配置且采集任务运行中';
  } finally {
    loading.value = false;
  }
}

function openTopic(row: { topic: string }): void {
  if (row?.topic) emit('open', row.topic);
}

function startTimer(): void {
  stopTimer();
  timer = setInterval(() => {
    countdown.value -= 1;
    if (countdown.value <= 0) {
      void load();
    }
  }, 1000);
}
function stopTimer(): void {
  if (timer) clearInterval(timer);
  timer = null;
}

watch(
  () => [monitorUi.range, monitorUi.node],
  () => void load(),
);

onMounted(async () => {
  await loadNodes();
  await load();
  startTimer();
});
onBeforeUnmount(stopTimer);
</script>

<style scoped>
.km-view {
  padding: 4px 2px 24px;
}
.km-error {
  border: 1px solid var(--jb-line, rgba(128, 140, 160, 0.2));
  border-radius: 12px;
  background: var(--jb-panel, rgba(255, 255, 255, 0.02));
}
.km-card {
  margin-bottom: 14px;
  border-color: var(--jb-line, rgba(128, 140, 160, 0.2));
  background: var(--jb-panel, rgba(255, 255, 255, 0.02));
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
.km-chart-note {
  display: flex;
  justify-content: space-between;
  gap: 10px;
  flex-wrap: wrap;
  margin-top: 8px;
  color: var(--jb-text-3, #8a93a6);
  font-size: 11.5px;
}
.km-table-title {
  display: flex;
  align-items: center;
  gap: 8px;
}
.km-search {
  width: 200px;
}
.km-topic-link {
  color: var(--jb-brand-soft, #2bd6a4);
  cursor: pointer;
  font-weight: 600;
}
.km-topic-link:hover {
  text-decoration: underline;
}
.km-fail {
  color: #ff6b81;
  font-weight: 600;
}
.km-table-foot {
  display: flex;
  gap: 22px;
  flex-wrap: wrap;
  margin-top: 12px;
  padding-top: 12px;
  border-top: 1px solid var(--jb-line-soft, rgba(128, 140, 160, 0.14));
  color: var(--jb-text-3, #8a93a6);
  font-size: 12px;
}
.km-table-foot b {
  color: var(--jb-text, #e8ecf3);
}
:deep(.km-table) {
  --el-table-bg-color: transparent;
  --el-table-tr-bg-color: transparent;
  --el-table-header-bg-color: var(--jb-panel-2, rgba(255, 255, 255, 0.03));
  cursor: pointer;
}
</style>
