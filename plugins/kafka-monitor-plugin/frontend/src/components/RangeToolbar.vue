<!--
  时间范围与刷新条件工具栏。
-->
<template>
  <div class="km-toolbar">
    <el-radio-group :model-value="range" size="small" @update:model-value="onRange">
      <el-radio-button v-for="opt in RANGE_OPTIONS" :key="opt.value" :value="opt.value">
        {{ opt.label }}
      </el-radio-button>
    </el-radio-group>

    <el-select
      :model-value="node"
      size="small"
      class="km-node-select"
      @update:model-value="v => emit('update:node', v)"
    >
      <el-option v-for="opt in options" :key="opt.value" :label="opt.label" :value="opt.value" />
    </el-select>

    <span class="km-spacer" />

    <span v-if="hint" class="km-hint">{{ hint }}</span>
    <span v-if="countdown > 0" class="km-countdown">{{ countdown }}s 后刷新</span>
    <el-button size="small" :loading="loading" @click="emit('refresh')">
      <el-icon class="km-refresh-icon"><Refresh /></el-icon>
      立即刷新
    </el-button>
  </div>
</template>

<script setup lang="ts">
/**
 * 监控页公共工具条：时间范围、节点过滤、窗口提示、手动刷新与倒计时。
 * 范围/节点通过 v-model 与共享 store 绑定；轮询由各视图自己管理。
 */
import { computed } from 'vue';
import { RANGE_OPTIONS, nodeOptions, type RangeKey } from '../store';

const props = defineProps<{
  range: RangeKey;
  node: string;
  loading?: boolean;
  countdown?: number;
  hint?: string;
}>();

const emit = defineEmits<{
  (e: 'update:range', v: RangeKey): void;
  (e: 'update:node', v: string): void;
  (e: 'refresh'): void;
}>();

const options = computed(() => nodeOptions());

function onRange(v: string | number | boolean | undefined): void {
  emit('update:range', v as RangeKey);
}

void props;
</script>

<style scoped>
.km-toolbar {
  display: flex;
  align-items: center;
  gap: 10px;
  flex-wrap: wrap;
  padding: 10px 12px;
  margin-bottom: 14px;
  border: 1px solid var(--jb-line, rgba(128, 140, 160, 0.2));
  border-radius: 12px;
  background: var(--jb-panel, rgba(255, 255, 255, 0.02));
}
.km-node-select {
  width: 150px;
}
.km-spacer {
  flex: 1;
}
.km-hint {
  color: var(--jb-text-3, #8a93a6);
  font-size: 12px;
}
.km-countdown {
  color: var(--jb-text-3, #8a93a6);
  font-size: 12px;
  white-space: nowrap;
}
.km-refresh-icon {
  margin-right: 4px;
}
</style>
