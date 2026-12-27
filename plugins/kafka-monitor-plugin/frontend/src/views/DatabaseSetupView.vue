<!--
  MySQL 首次接入向导：连接测试、建库、初始化表结构。
-->
<template>
  <div class="km-setup">
    <el-card shadow="never" class="km-setup-card">
      <template #header>
        <div class="km-setup-head">
          <div>
            <h2>首次接入 MySQL</h2>
            <p>插件监控数据独立存储在 MySQL 中。请填写连接信息；账号具备建库权限时可直接创建数据库并初始化表结构。</p>
          </div>
          <el-tag type="warning" effect="plain">需要初始化</el-tag>
        </div>
      </template>

      <el-alert
        v-if="lastError"
        :title="lastError"
        type="error"
        show-icon
        :closable="false"
        class="km-setup-error"
      />

      <el-form :model="form" label-width="110px" size="default" class="km-setup-form" @submit.prevent>
        <div class="km-form-grid">
          <el-form-item label="MySQL 主机" required>
            <el-input v-model="form.host" placeholder="例如：127.0.0.1" clearable />
          </el-form-item>
          <el-form-item label="端口" required>
            <el-input-number v-model="form.port" :min="1" :max="65535" controls-position="right" class="km-full" />
          </el-form-item>
          <el-form-item label="数据库名" required>
            <el-input v-model="form.name" placeholder="例如：kafka_monitor" clearable />
          </el-form-item>
          <el-form-item label="用户名" required>
            <el-input v-model="form.username" placeholder="需要建库、建表权限" autocomplete="off" clearable />
          </el-form-item>
        </div>
        <el-form-item label="密码">
          <el-input
            v-model="form.password"
            type="password"
            show-password
            autocomplete="new-password"
            placeholder="请输入数据库密码；保持 ****** 表示使用已保存密码"
          />
        </el-form-item>

        <el-form-item v-if="configPath" label="配置文件">
          <span class="km-setup-path">{{ configPath }}</span>
        </el-form-item>

        <el-form-item>
          <el-button :loading="testing" @click="testConnection">测试连接</el-button>
          <el-button type="primary" :loading="initializing" @click="initialize(true)">
            创建数据库并初始化
          </el-button>
          <el-button :loading="initializingTables" @click="initialize(false)">
            仅初始化表
          </el-button>
        </el-form-item>
      </el-form>

      <div class="km-setup-tips">
        <p><b>创建数据库并初始化：</b>执行 <code>CREATE DATABASE IF NOT EXISTS</code>，随后创建插件所需表；库和表已存在时不会删除数据。</p>
        <p><b>仅初始化表：</b>适用于数据库已由 DBA 创建，或当前账号没有 <code>CREATE DATABASE</code> 权限的场景。</p>
        <p>密码使用 AES 加密后写入插件本地 <code>config.json</code>，接口不会返回明文。</p>
      </div>
    </el-card>
  </div>
</template>

<script setup lang="ts">
import { reactive, ref } from 'vue';
import { ElMessage } from '../sdk';
import { configApi, type DatabaseConfig, type DatabaseInitializeResult } from '../api/config';

const props = defineProps<{ initial?: DatabaseConfig | null }>();
const emit = defineEmits<{
  (event: 'initialized', value: DatabaseInitializeResult): void;
}>();

const testing = ref(false);
const initializing = ref(false);
const initializingTables = ref(false);
const lastError = ref(props.initial?.lastError || '');
const configPath = ref(props.initial?.path || '');

const form = reactive({
  host: props.initial?.host || '127.0.0.1',
  port: props.initial?.port || 3306,
  name: props.initial?.name || 'kafka_monitor',
  username: props.initial?.username || '',
  password: '******',
});

async function testConnection(): Promise<void> {
  testing.value = true;
  try {
    const result = await configApi.testDatabaseForm({ ...form });
    if (result.connected) {
      ElMessage.success(result.message || '连接成功');
    } else {
      lastError.value = result.message || '连接失败';
      ElMessage.error(lastError.value);
    }
  } finally {
    testing.value = false;
  }
}

async function initialize(createDatabase: boolean): Promise<void> {
  if (createDatabase) {
    initializing.value = true;
  } else {
    initializingTables.value = true;
  }
  try {
    const result = await configApi.initializeDatabase({
      ...form,
      createDatabase,
    });
    lastError.value = '';
    ElMessage.success(result.message || '数据库初始化完成');
    emit('initialized', result);
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error || '初始化失败');
    lastError.value = message;
  } finally {
    initializing.value = false;
    initializingTables.value = false;
  }
}
</script>

<style scoped>
.km-setup {
  display: flex;
  justify-content: center;
  padding: 34px 18px;
}
.km-setup-card {
  width: min(760px, 100%);
  border-radius: 14px;
  background: var(--jb-panel, rgba(255, 255, 255, 0.025));
}
.km-setup-head h2 {
  margin: 0;
  font-size: 19px;
  font-weight: 700;
  color: var(--jb-text, #e8ecf3);
}
.km-setup-head p {
  margin: 8px 0 0;
  color: var(--jb-text-2, #aab2c5);
  font-size: 12.5px;
  line-height: 1.7;
}
.km-setup-head {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 14px;
}
.km-setup-error {
  margin-bottom: 16px;
}
.km-form-grid {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 0 18px;
}
.km-full {
  width: 100%;
}
.km-setup-path {
  word-break: break-all;
  color: var(--jb-text-3, #8a93a6);
  font-size: 12px;
}
.km-setup-tips {
  margin-top: 4px;
  padding: 13px 15px;
  border: 1px solid var(--jb-line-soft, rgba(128, 140, 160, 0.16));
  border-radius: 10px;
  background: var(--jb-fill, rgba(128, 140, 160, 0.08));
  color: var(--jb-text-3, #9aa3b5);
  font-size: 12px;
  line-height: 1.8;
}
.km-setup-tips p {
  margin: 0;
}
.km-setup-tips p + p {
  margin-top: 6px;
}
.km-setup-tips code {
  padding: 1px 5px;
  border-radius: 5px;
  background: var(--jb-fill-strong, rgba(128, 140, 160, 0.16));
  color: var(--jb-text-2, #c2c9d6);
}
@media (max-width: 720px) {
  .km-form-grid {
    grid-template-columns: 1fr;
  }
}
</style>
