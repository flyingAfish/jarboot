<!--
  Kafka 监控插件根组件，负责数据库初始化向导与主页面布局切换。
-->

<template>
  <div class="km-root">
    <div v-if="dbChecking" v-loading="true" class="km-boot-loading" />

    <DatabaseSetupView
      v-else-if="!dbReady"
      :initial="dbConfig"
      @initialized="onDatabaseInitialized"
    />

    <template v-else>
    <header class="km-hero">
      <div>
        <h1>Kafka 监控与集群管理</h1>
        <p>按分钟汇总 Topic 生产 / 消费速率与失败数，支持按节点切换视角；Kafka Admin 提供多集群只读元数据。</p>
      </div>
      <el-tag size="small" type="success" effect="dark" class="km-hero-tag">server plugin · 3.5.4</el-tag>
    </header>

    <el-tabs v-model="tab" class="km-tabs">
      <el-tab-pane label="监控概览" name="overview" />
      <el-tab-pane label="Kafka Admin" name="admin" />
      <el-tab-pane label="采集配置" name="config" />
    </el-tabs>

    <!-- 第一阶段：概览 + Topic 详情 -->
    <OverviewView v-if="tab === 'overview' && !selectedTopic" @open="selectedTopic = $event" />
    <TopicDetailView
      v-else-if="tab === 'overview' && selectedTopic"
      :topic="selectedTopic"
      @back="selectedTopic = ''"
    />

    <!-- 第二阶段：Kafka Admin 与采集配置 -->
    <AdminView v-else-if="tab === 'admin'" />
    <ConfigView v-else />

    <footer class="km-foot">
      <span>监控数据来自插件 MySQL 分钟表；Admin 元数据通过 Kafka Admin API 只读获取。</span>
      <span>接口前缀 <code>/api/jarboot/plugin-kafka</code></span>
    </footer>
    </template>
  </div>
</template>

<script setup lang="ts">
/**
 * Kafka 监控插件根组件：顶部 Tab + 视图切换。
 * 第一阶段交付「监控概览 / Topic 详情」；Admin 与采集配置在后续阶段补齐。
 */
import { onMounted, ref } from 'vue';
import OverviewView from './views/OverviewView.vue';
import TopicDetailView from './views/TopicDetailView.vue';
import AdminView from './views/AdminView.vue';
import ConfigView from './views/ConfigView.vue';
import DatabaseSetupView from './views/DatabaseSetupView.vue';
import { configApi, type DatabaseConfig } from './api/config';

const tab = ref<'overview' | 'admin' | 'config'>('overview');
const selectedTopic = ref('');
const dbChecking = ref(true);
const dbReady = ref(false);
const dbConfig = ref<DatabaseConfig | null>(null);

onMounted(async () => {
  try {
    const data = await configApi.database();
    dbConfig.value = data;
    dbReady.value = !!data.connected || data.status === '已连接';
  } catch {
    dbReady.value = false;
  } finally {
    dbChecking.value = false;
  }
});

function onDatabaseInitialized(data: DatabaseConfig): void {
  dbConfig.value = data;
  dbReady.value = true;
}
</script>

<style scoped>
.km-root {
  padding: 18px 20px 28px;
  color: var(--jb-text, #e8ecf3);
}
.km-boot-loading {
  min-height: 320px;
}
.km-hero {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 14px;
  margin-bottom: 10px;
}
.km-hero h1 {
  margin: 0;
  font-size: 21px;
  font-weight: 700;
  letter-spacing: -0.2px;
}
.km-hero p {
  margin: 7px 0 0;
  max-width: 720px;
  color: var(--jb-text-2, #aab2c5);
  font-size: 12.5px;
  line-height: 1.7;
}
.km-hero-tag {
  flex: none;
  margin-top: 4px;
}
.km-tabs {
  margin-bottom: 4px;
}
.km-tabs :deep(.el-tabs__header) {
  margin-bottom: 14px;
}
.km-phase {
  display: flex;
  justify-content: center;
  padding: 60px 0;
  border: 1px dashed var(--jb-line, rgba(128, 140, 160, 0.25));
  border-radius: 12px;
  background: var(--jb-panel, rgba(255, 255, 255, 0.02));
}
.km-phase-actions {
  display: flex;
  justify-content: center;
}
.km-phase-hint {
  margin: 10px 0 0;
  color: var(--jb-text-3, #8a93a6);
  font-size: 11.5px;
}
.km-foot {
  display: flex;
  justify-content: space-between;
  gap: 12px;
  flex-wrap: wrap;
  margin-top: 18px;
  padding-top: 14px;
  border-top: 1px solid var(--jb-line-soft, rgba(128, 140, 160, 0.14));
  color: var(--jb-text-3, #8a93a6);
  font-size: 11.5px;
}
.km-foot code {
  padding: 1px 5px;
  border: 1px solid var(--jb-line, rgba(128, 140, 160, 0.2));
  border-radius: 5px;
  background: var(--jb-fill, rgba(128, 140, 160, 0.12));
  color: var(--jb-text-2, #c2c9d6);
}
</style>
