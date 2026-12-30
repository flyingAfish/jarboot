<!--
  消费 Lag 趋势图组件。
-->
<template>
  <div ref="wrapRef" class="km-lag-chart">
    <svg v-if="geometry.hasData" :width="width" :height="height">
      <g v-for="tick in geometry.yTicks" :key="`y-${tick.value}`">
        <line :x1="pad.l" :x2="width - pad.r" :y1="tick.y" :y2="tick.y" class="km-grid" />
        <text :x="pad.l - 8" :y="tick.y + 3.5" class="km-axis" text-anchor="end">{{ fmtCompact(tick.value) }}</text>
      </g>
      <text
        v-for="(label, i) in geometry.xLabels"
        :key="`x-${i}`"
        :x="label.x"
        :y="height - 8"
        class="km-axis"
        text-anchor="middle"
      >{{ label.text }}</text>
      <g v-for="line in geometry.lines" :key="line.partition">
        <path :d="line.path" fill="none" :stroke="line.color" stroke-width="1.8" stroke-linejoin="round" />
        <circle
          v-for="(p, i) in line.points"
          :key="i"
          :cx="p.x"
          :cy="p.y"
          r="2.2"
          :fill="line.color"
        >
          <title>P{{ line.partition }} · {{ fmtDateTime(p.time) }} · Lag {{ fmtInt(p.logOffset) }}</title>
        </circle>
      </g>
    </svg>
    <el-empty v-else description="所选时间范围没有 Lag 采样" :image-size="80" />

    <div v-if="geometry.hasData" class="km-legend">
      <span v-for="line in geometry.lines.slice(0, 12)" :key="line.partition">
        <i :style="{ background: line.color }" />P{{ line.partition }}
      </span>
      <em v-if="geometry.lines.length > 12">等 {{ geometry.lines.length }} 个分区</em>
    </div>
  </div>
</template>

<script setup lang="ts">
/**
 * 多分区 Lag 趋势图。后端已按分区返回降采样后的点，前端只做线性坐标映射。
 * 不引入额外图表库，颜色按分区顺序循环。
 */
import { computed, onBeforeUnmount, onMounted, ref } from 'vue';
import type { LagTrendSeries } from '../api/admin';
import { fmtCompact, fmtDateTime, fmtInt, fmtMinute } from '../utils/format';

const props = withDefaults(defineProps<{ series: LagTrendSeries[]; height?: number }>(), { height: 280 });
const pad = { t: 16, r: 18, b: 30, l: 58 };
const palette = ['#4a9bff', '#1db88a', '#f5a623', '#e56b6f', '#9b7bff', '#20c7d9', '#f472b6', '#84cc16'];

const wrapRef = ref<HTMLDivElement | null>(null);
const width = ref(760);
const height = props.height;

interface DrawPoint { time: number; logOffset: number; x: number; y: number }
interface DrawLine { partition: number; color: string; points: DrawPoint[]; path: string }
interface YTick { value: number; y: number }

const geometry = computed(() => {
  const all = props.series.flatMap(s => s.points);
  if (!all.length) {
    return { hasData: false, yTicks: [] as YTick[], xLabels: [] as { x: number; text: string }[], lines: [] as DrawLine[] };
  }
  const minTime = Math.min(...all.map(p => p.time));
  const maxTime = Math.max(...all.map(p => p.time));
  const maxLag = Math.max(1, ...all.map(p => Number(p.logOffset) || 0));
  const timeSpan = Math.max(60_000, maxTime - minTime);
  const usableW = Math.max(10, width.value - pad.l - pad.r);
  const usableH = height - pad.t - pad.b;

  const x = (time: number) => pad.l + ((time - minTime) / timeSpan) * usableW;
  const y = (value: number) => pad.t + usableH - (Math.max(0, value) / maxLag) * usableH;
  const yTicks: YTick[] = [0, maxLag * 0.25, maxLag * 0.5, maxLag * 0.75, maxLag]
    .map(value => ({ value, y: y(value) }));
  const labelCount = Math.min(6, 6);
  const xLabels = Array.from({ length: labelCount }, (_, i) => {
    const time = minTime + (timeSpan * i) / (labelCount - 1);
    return { x: x(time), text: fmtMinute(time).slice(6) };
  });
  const lines: DrawLine[] = props.series.map((s, idx) => {
    const points = s.points.map(p => ({ time: p.time, logOffset: Number(p.logOffset) || 0, x: x(p.time), y: y(p.logOffset) }));
    const path = points.map((p, i) => `${i === 0 ? 'M' : 'L'}${p.x.toFixed(1)},${p.y.toFixed(1)}`).join(' ');
    return { partition: s.partition, color: palette[idx % palette.length], points, path };
  });
  return { hasData: true, yTicks, xLabels, lines };
});

let observer: ResizeObserver | null = null;
onMounted(() => {
  if (wrapRef.value) {
    width.value = Math.max(320, wrapRef.value.clientWidth);
    observer = new ResizeObserver(entries => {
      const w = entries[0]?.contentRect.width;
      if (w) width.value = Math.max(320, w);
    });
    observer.observe(wrapRef.value);
  }
});
onBeforeUnmount(() => observer?.disconnect());
</script>

<style scoped>
.km-lag-chart { width: 100%; }
.km-grid { stroke: var(--jb-line-soft, rgba(128,140,160,.16)); stroke-width: 1; }
.km-axis { fill: var(--jb-text-3, #8a93a6); font-size: 10.5px; }
.km-legend {
  display: flex;
  flex-wrap: wrap;
  gap: 8px 12px;
  margin-top: 6px;
  color: var(--jb-text-3, #8a93a6);
  font-size: 11px;
}
.km-legend i {
  display: inline-block;
  width: 8px;
  height: 8px;
  margin-right: 4px;
  border-radius: 50%;
}
.km-legend em { font-style: normal; opacity: .8; }
</style>
