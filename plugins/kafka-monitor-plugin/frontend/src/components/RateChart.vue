<!--
  生产消费速率图组件。
-->
<template>
  <div ref="wrapRef" class="km-chart">
    <svg v-if="points.length" :width="width" :height="height" class="km-chart-svg" @mousemove="onMove" @mouseleave="hoverIndex = -1">
      <defs>
        <linearGradient :id="gradId" x1="0" y1="0" x2="0" y2="1">
          <stop offset="0%" :stop-color="color" stop-opacity="0.28" />
          <stop offset="100%" :stop-color="color" stop-opacity="0.02" />
        </linearGradient>
      </defs>

      <!-- 横向网格 + Y 轴刻度 -->
      <g v-for="(tick, i) in yTicks" :key="`y-${i}`">
        <line :x1="pad.l" :x2="width - pad.r" :y1="y(tick)" :y2="y(tick)" class="km-grid-line" />
        <text :x="pad.l - 8" :y="y(tick) + 3.5" class="km-axis-text" text-anchor="end">{{ formatTick(tick) }}</text>
      </g>

      <!-- X 轴时间刻度 -->
      <text
        v-for="(label, i) in xLabels"
        :key="`x-${i}`"
        :x="label.x"
        :y="height - 8"
        class="km-axis-text"
        text-anchor="middle"
      >{{ label.text }}</text>

      <!-- 面积 + 折线 -->
      <path :d="areaPath" :fill="`url(#${gradId})`" />
      <path :d="linePath" fill="none" :stroke="color" stroke-width="2" stroke-linejoin="round" stroke-linecap="round" />

      <!-- 悬浮辅助线与点 -->
      <g v-if="hover">
        <line :x1="hover.x" :x2="hover.x" :y1="pad.t" :y2="height - pad.b" class="km-hover-line" />
        <circle :cx="hover.x" :cy="hover.y" r="4" :stroke="color" stroke-width="2" fill="var(--jb-panel, #1a1f2e)" />
      </g>
    </svg>

    <div v-else class="km-chart-empty">
      <el-empty description="当前时间范围没有采样数据" :image-size="80" />
    </div>

    <!-- 悬浮提示 -->
    <div v-if="hover && tip" class="km-tooltip" :style="{ left: tip.left, top: tip.top }">
      <div class="km-tooltip-time">{{ tip.time }}</div>
      <div class="km-tooltip-row">
        <i :style="{ background: color }" />
        <span>{{ metricLabel }}</span>
        <b>{{ tip.value }} 条/s</b>
      </div>
    </div>
  </div>
</template>

<script setup lang="ts">
/**
 * 轻量 SVG 速率折线图（移植旧版 renderChart 的展示口径，不引入 echarts）。
 * 只负责单指标曲线 + 悬浮提示；当前/均值/峰值统计由父组件计算。
 */
import { computed, onBeforeUnmount, onMounted, ref } from 'vue';
import { fmtMinute, fmtRate } from '../utils/format';
import type { MinutePoint } from '../api/monitor';

const props = withDefaults(
  defineProps<{
    points: MinutePoint[];
    metric: 'produce' | 'consume';
    height?: number;
  }>(),
  { height: 264 },
);

const wrapRef = ref<HTMLDivElement | null>(null);
const width = ref(760);
const height = props.height;
const hoverIndex = ref(-1);

const pad = { t: 16, r: 16, b: 28, l: 52 };
const gradId = `km-grad-${props.metric}`;

const color = computed(() => (props.metric === 'produce' ? '#1db88a' : '#4a9bff'));
const metricLabel = computed(() => (props.metric === 'produce' ? '生产速率' : '消费速率'));

interface XY {
  x: number;
  y: number;
}

const rates = computed<number[]>(() =>
  props.points.map(p => (props.metric === 'produce' ? p.produceRate : p.consumeRate) || 0),
);

const maxY = computed(() => {
  const max = Math.max(1, ...rates.value);
  // 向上取整到“好看”的刻度量级
  const mag = Math.pow(10, Math.floor(Math.log10(max)));
  const norm = max / mag;
  const step = norm <= 1 ? 1 : norm <= 2 ? 2 : norm <= 5 ? 5 : 10;
  return step * mag;
});

const yTicks = computed(() => {
  const top = maxY.value;
  return [0, top * 0.25, top * 0.5, top * 0.75, top];
});

function x(i: number): number {
  const n = props.points.length;
  if (n <= 1) return pad.l;
  const usable = width.value - pad.l - pad.r;
  return pad.l + (i / (n - 1)) * usable;
}

function y(v: number): number {
  const usableH = height - pad.t - pad.b;
  return pad.t + usableH - (v / maxY.value) * usableH;
}

const coords = computed<XY[]>(() => rates.value.map((v, i) => ({ x: x(i), y: y(v) })));

const linePath = computed(() =>
  coords.value.map((c, i) => `${i === 0 ? 'M' : 'L'}${c.x.toFixed(1)},${c.y.toFixed(1)}`).join(' '),
);

const areaPath = computed(() => {
  if (!coords.value.length) return '';
  const baseY = height - pad.b;
  const first = coords.value[0];
  const last = coords.value[coords.value.length - 1];
  return `${linePath.value} L${last.x.toFixed(1)},${baseY} L${first.x.toFixed(1)},${baseY} Z`;
});

const xLabels = computed(() => {
  const n = props.points.length;
  if (!n) return [] as { x: number; text: string }[];
  const count = Math.min(6, n);
  const result: { x: number; text: string }[] = [];
  for (let k = 0; k < count; k++) {
    const i = count === 1 ? 0 : Math.round((k / (count - 1)) * (n - 1));
    result.push({ x: x(i), text: fmtMinute(props.points[i].time).slice(6) });
  }
  return result;
});

function formatTick(v: number): string {
  if (v >= 10000) return `${(v / 10000).toFixed(v % 10000 === 0 ? 0 : 1)}w`;
  return fmtRate(v);
}

const hover = computed<(XY & { index: number }) | null>(() => {
  const i = hoverIndex.value;
  if (i < 0 || !coords.value[i]) return null;
  return { ...coords.value[i], index: i };
});

const tip = computed(() => {
  const h = hover.value;
  if (!h) return null;
  const p = props.points[h.index];
  const left = Math.min(Math.max(h.x + 12, 8), width.value - 150);
  const top = Math.max(h.y - 40, 4);
  return {
    left: `${left}px`,
    top: `${top}px`,
    time: fmtMinute(p.time),
    value: fmtRate(rates.value[h.index]),
  };
});

function onMove(e: MouseEvent): void {
  const svg = e.currentTarget as SVGSVGElement;
  const rect = svg.getBoundingClientRect();
  const mx = ((e.clientX - rect.left) / rect.width) * width.value;
  const n = props.points.length;
  if (!n) return;
  const usable = width.value - pad.l - pad.r;
  const ratio = usable > 0 ? (mx - pad.l) / usable : 0;
  const i = Math.round(ratio * (n - 1));
  hoverIndex.value = Math.max(0, Math.min(n - 1, i));
}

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
.km-chart {
  position: relative;
  width: 100%;
}
.km-chart-svg {
  display: block;
  width: 100%;
}
.km-grid-line {
  stroke: var(--jb-line-soft, rgba(128, 140, 160, 0.16));
  stroke-width: 1;
}
.km-axis-text {
  fill: var(--jb-text-3, #8a93a6);
  font-size: 10.5px;
}
.km-hover-line {
  stroke: var(--jb-text-3, #8a93a6);
  stroke-width: 1;
  stroke-dasharray: 3 3;
}
.km-chart-empty {
  display: flex;
  align-items: center;
  justify-content: center;
  height: 220px;
}
.km-tooltip {
  position: absolute;
  pointer-events: none;
  min-width: 118px;
  padding: 8px 10px;
  border: 1px solid var(--jb-line, rgba(128, 140, 160, 0.25));
  border-radius: 8px;
  background: var(--jb-panel-2, #202637);
  box-shadow: 0 8px 24px rgba(0, 0, 0, 0.28);
  transform: translateY(-100%);
  font-size: 11.5px;
  z-index: 2;
}
.km-tooltip-time {
  color: var(--jb-text-3, #8a93a6);
  margin-bottom: 5px;
}
.km-tooltip-row {
  display: flex;
  align-items: center;
  gap: 6px;
  color: var(--jb-text-2, #c2c9d6);
}
.km-tooltip-row i {
  width: 7px;
  height: 7px;
  border-radius: 50%;
}
.km-tooltip-row b {
  margin-left: auto;
  color: var(--jb-text, #e8ecf3);
  font-weight: 600;
}
</style>
