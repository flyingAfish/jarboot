<!--
  首页 KPI 指标卡组件。
-->
<template>
  <div class="km-kpis">
    <div v-for="card in cards" :key="card.key" class="km-kpi">
      <div class="km-kpi-label">
        <i :class="['km-dot', card.tone]" />
        {{ card.label }}
      </div>
      <div class="km-kpi-value">
        {{ card.value }}
        <em v-if="card.unit">{{ card.unit }}</em>
      </div>
      <div class="km-kpi-sub">
        <span v-if="card.now">当前 <b>{{ card.now }}</b> 条/s</span>
        <span v-if="card.avg">均值 <b>{{ card.avg }}</b></span>
        <span
          v-if="card.delta"
          :class="['km-delta', card.delta.flat ? 'flat' : card.delta.up ? 'up' : 'down']"
        >{{ card.delta.text }}</span>
      </div>
    </div>
  </div>
</template>

<script setup lang="ts">
/**
 * 概览/Topic 详情共用的 KPI 卡片行。
 * 只做展示；数值与环比由视图按后端 kpis 组装，避免在组件里写口径。
 */
import { computed } from 'vue';
import { fmtCompact, fmtDelta, fmtRate } from '../utils/format';
import type { OverviewKpis } from '../api/monitor';

const props = defineProps<{
  kpis: OverviewKpis | null | undefined;
  /** topic 模式下展示累计口径，概览模式展示总量 */
  topicMode?: boolean;
}>();

interface Card {
  key: string;
  label: string;
  value: string;
  unit?: string;
  now?: string;
  avg?: string;
  delta?: { text: string; up: boolean; flat: boolean } | null;
  tone: 'green' | 'blue' | 'red' | 'gray';
}

const cards = computed<Card[]>(() => {
  const k = props.kpis;
  if (!k) {
    return [
      { key: 'p', label: '生产总量', value: '—', tone: 'green' },
      { key: 'c', label: '消费总量', value: '—', tone: 'blue' },
      { key: 'f', label: '失败数', value: '—', tone: 'red' },
      { key: 't', label: props.topicMode ? '窗口' : 'Topic 数', value: '—', tone: 'gray' },
    ];
  }
  return [
    {
      key: 'p',
      label: '生产总量',
      value: fmtCompact(k.produced),
      now: fmtRate(k.produceRateNow),
      avg: fmtRate(k.produceRateAvg),
      delta: fmtDelta(k.produced, k.prevProduced, k.prevHasData),
      tone: 'green',
    },
    {
      key: 'c',
      label: '消费总量',
      value: fmtCompact(k.consumed),
      now: fmtRate(k.consumeRateNow),
      avg: fmtRate(k.consumeRateAvg),
      delta: fmtDelta(k.consumed, k.prevConsumed, k.prevHasData),
      tone: 'blue',
    },
    {
      key: 'f',
      label: '失败数',
      value: fmtCompact(k.failed),
      delta: fmtDelta(k.failed, k.prevFailed, k.prevHasData),
      tone: 'red',
    },
    {
      key: 't',
      label: props.topicMode ? '窗口失败' : 'Topic 数',
      value: props.topicMode ? fmtCompact(k.failed) : fmtCompact(k.topicCount),
      tone: 'gray',
    },
  ];
});
</script>

<style scoped>
.km-kpis {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 12px;
  margin-bottom: 14px;
}
.km-kpi {
  padding: 14px 16px;
  border: 1px solid var(--jb-line, rgba(128, 140, 160, 0.2));
  border-radius: 12px;
  background: var(--jb-card-grad, none), var(--jb-panel, rgba(255, 255, 255, 0.02));
}
.km-kpi-label {
  display: flex;
  align-items: center;
  gap: 7px;
  color: var(--jb-text-2, #aab2c5);
  font-size: 12px;
}
.km-dot {
  width: 6px;
  height: 6px;
  border-radius: 50%;
}
.km-dot.green { background: #1db88a; }
.km-dot.blue { background: #4a9bff; }
.km-dot.red { background: #ff6b81; }
.km-dot.gray { background: var(--jb-text-3, #8a93a6); }
.km-kpi-value {
  margin-top: 8px;
  color: var(--jb-text, #e8ecf3);
  font-size: 26px;
  font-weight: 700;
  line-height: 1;
  letter-spacing: -0.5px;
}
.km-kpi-value em {
  margin-left: 5px;
  color: var(--jb-text-3, #8a93a6);
  font-size: 12px;
  font-style: normal;
  font-weight: 500;
}
.km-kpi-sub {
  display: flex;
  align-items: center;
  gap: 10px;
  flex-wrap: wrap;
  margin-top: 9px;
  color: var(--jb-text-3, #8a93a6);
  font-size: 11.5px;
}
.km-kpi-sub b {
  color: var(--jb-text-2, #c2c9d6);
  font-weight: 600;
}
.km-delta.up { color: #1db88a; }
.km-delta.down { color: #ff6b81; }
.km-delta.flat { color: var(--jb-text-3, #8a93a6); }

@media (max-width: 1100px) {
  .km-kpis { grid-template-columns: repeat(2, minmax(0, 1fr)); }
}
</style>
