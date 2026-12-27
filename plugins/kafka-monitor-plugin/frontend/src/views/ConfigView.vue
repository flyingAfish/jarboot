<!--
  采集目录、Lag 调度、数据库连接与初始化配置页面。
-->
<template>
  <div class="km-config">
    <!-- 采集目录 -->
    <el-card shadow="never" class="km-card">
      <template #header>
        <div class="km-head">
          <div>
            <h3>文件采集目录</h3>
            <p>每个目录必须绑定明确的 nodeId；SFTP 密码和私钥口令加密存入插件配置，列表只显示掩码。</p>
          </div>
          <div class="km-head-actions">
            <el-tag type="info" effect="plain">共 {{ sources.length }} 个</el-tag>
            <el-tag type="success" effect="plain">启用 {{ enabledCount }}</el-tag>
            <el-tag v-if="errorCount" type="danger" effect="dark">异常 {{ errorCount }}</el-tag>
            <el-button size="small" @click="loadSources">刷新状态</el-button>
            <el-button type="primary" size="small" @click="openCreateSource">新增目录</el-button>
          </div>
        </div>
      </template>

      <el-table :data="sources" v-loading="sourceLoading" size="small" stripe>
        <el-table-column label="名称 / 节点" min-width="190">
          <template #default="{ row }">
            <div class="km-source-name">{{ row.name }}</div>
            <div class="km-sub">{{ nodeLabel(row.nodeId) }}（{{ row.nodeId }}）</div>
          </template>
        </el-table-column>
        <el-table-column label="连接与路径" min-width="280">
          <template #default="{ row }">
            <div class="km-path">{{ row.describe }}</div>
            <div class="km-sub">{{ row.glob }} · {{ row.format }} · {{ row.counterMode }} · {{ row.effectiveInterval || row.scanIntervalSec || globalScan }}s</div>
          </template>
        </el-table-column>
        <el-table-column label="运行状态" min-width="230">
          <template #default="{ row }">
            <el-tag size="small" :type="sourceStateType(row.state)" effect="plain">{{ stateText(row.state) }}</el-tag>
            <span class="km-runtime">文件 {{ row.files ?? 0 }} / 新增 {{ row.inserted ?? 0 }} / 跳过 {{ row.skipped ?? 0 }}</span>
            <div v-if="row.error" class="km-error-text">{{ row.error }}</div>
            <div v-else-if="row.lastSuccessAt" class="km-sub">最近成功：{{ fmtDateTime(row.lastSuccessAt) }}</div>
          </template>
        </el-table-column>
        <el-table-column label="启用" width="76" align="center">
          <template #default="{ row }">
            <el-switch :model-value="!!row.enabled" :loading="row._switching" @change="v => toggleSource(row, v)" />
          </template>
        </el-table-column>
        <el-table-column label="操作" width="210" fixed="right">
          <template #default="{ row }">
            <el-button link type="primary" size="small" :loading="row._testing" @click="testSource(row)">测试</el-button>
            <el-button link type="primary" size="small" :loading="row._syncing" @click="syncSource(row)">同步</el-button>
            <el-button link type="primary" size="small" @click="openEditSource(row)">编辑</el-button>
            <el-popconfirm title="仅删除采集配置，不删除已入库数据，确认？" @confirm="deleteSource(row)">
              <template #reference><el-button link type="danger" size="small">删除</el-button></template>
            </el-popconfirm>
          </template>
        </el-table-column>
        <template #empty><el-empty :image-size="80" description="尚未配置采集目录" /></template>
      </el-table>
    </el-card>

    <!-- 全局采集与 Lag -->
    <div class="km-two-col">
      <el-card shadow="never" class="km-card">
        <template #header><h3>全局文件采集</h3></template>
        <el-form label-width="150px" size="small">
          <el-form-item label="默认扫描间隔">
            <el-select v-model="globalForm.scanIntervalSec" class="km-full">
              <el-option v-for="v in [3, 5, 15, 30, 60]" :key="v" :label="`${v} 秒`" :value="v" />
            </el-select>
          </el-form-item>
          <el-form-item label="空库演示种子">
            <el-switch v-model="globalForm.seedMockOnEmpty" />
            <span class="km-form-hint">仅在数据库完全为空且显式开启时灌入联调数据，正式环境应关闭。</span>
          </el-form-item>
          <el-form-item>
            <el-button type="primary" :loading="globalSaving" @click="saveGlobal">保存全局配置</el-button>
          </el-form-item>
        </el-form>
      </el-card>

      <el-card shadow="never" class="km-card">
        <template #header>
          <div class="km-head">
            <h3>消费 Lag 采集</h3>
            <el-tag :type="lag?.enabled ? 'success' : 'info'" size="small">{{ lag?.enabled ? '已启用' : '已停止' }}</el-tag>
          </div>
        </template>
        <el-form label-width="150px" size="small" v-loading="lagLoading">
          <el-form-item label="启用 Lag 调度">
            <el-switch v-model="lagForm.enabled" />
          </el-form-item>
          <el-form-item label="采集间隔">
            <el-select v-model="lagForm.intervalSeconds" class="km-full">
              <el-option v-for="v in lag?.options?.intervals || [30, 60, 120, 300]" :key="v" :label="`${v} 秒`" :value="v" />
            </el-select>
          </el-form-item>
          <el-form-item label="采集模式">
            <el-radio-group v-model="lagForm.mode">
              <el-radio value="PRIMARY_PER_TOPIC">每 Topic 主组</el-radio>
              <el-radio value="ALL_ACTIVE">全部消费者组</el-radio>
            </el-radio-group>
            <span class="km-form-hint">全部消费者组会采集活跃组和仍保留提交位点的 Empty 组；组数量较多时会增加采样写入量。</span>
          </el-form-item>
          <el-form-item label="明细保留">
            <el-select v-model="lagForm.retentionDays" class="km-full">
              <el-option v-for="v in lag?.options?.retentionDays || [3, 7, 14]" :key="v" :label="`${v} 天`" :value="v" />
            </el-select>
          </el-form-item>
          <el-form-item label="小时聚合保留">
            <el-select v-model="lagForm.hourRetentionDays" class="km-full">
              <el-option v-for="v in lag?.options?.hourRetentionDays || [30, 90, 180]" :key="v" :label="`${v} 天`" :value="v" />
            </el-select>
          </el-form-item>
          <div v-if="lag?.capacity" class="km-capacity">
            <span>最近分区数：<b>{{ fmtInt(lag.capacity.partitions) }}</b></span>
            <span>预计日增：<b>{{ fmtInt(lag.capacity.rowsPerDay) }}</b></span>
            <span>保留窗口：<b>{{ fmtInt(lag.capacity.rowsInWindow) }}</b></span>
            <span>历史明细：{{ fmtInt(lag.capacity.lagRows) }}</span>
          </div>
          <el-form-item>
            <el-button type="primary" :loading="lagSaving" @click="saveLag">保存调度</el-button>
            <el-button :loading="collecting" @click="collectNow">立即采集一轮</el-button>
          </el-form-item>
          <el-alert
            v-if="lagNotice"
            :title="lagNotice"
            :type="lagNoticeType"
            :closable="false"
            show-icon
            class="km-lag-notice"
          />
        </el-form>
      </el-card>
    </div>

    <!-- MySQL -->
    <el-card shadow="never" class="km-card">
      <template #header>
        <div class="km-head">
          <div>
            <h3>插件 MySQL</h3>
            <p>库不存在时可先测试表单，再创建数据库并初始化表；普通保存失败会恢复原配置，重建表属于高风险操作。</p>
          </div>
          <el-tag :type="dbConnected ? 'success' : 'danger'" effect="plain">{{ db?.status || '未知' }}</el-tag>
        </div>
      </template>
      <el-alert
        v-if="db?.lastError"
        :title="db.lastError"
        type="error"
        show-icon
        :closable="false"
        class="km-db-error"
      />
      <el-form :model="dbForm" label-width="150px" size="small" class="km-db-form" v-loading="dbLoading">
        <el-form-item label="主机"><el-input v-model="dbForm.host" /></el-form-item>
        <el-form-item label="端口"><el-input-number v-model="dbForm.port" :min="1" :max="65535" /></el-form-item>
        <el-form-item label="数据库"><el-input v-model="dbForm.name" /></el-form-item>
        <el-form-item label="用户名"><el-input v-model="dbForm.username" autocomplete="off" /></el-form-item>
        <el-form-item label="密码"><el-input v-model="dbForm.password" type="password" show-password autocomplete="new-password" /></el-form-item>
        <el-form-item label="版本 / 表数">
          <span>{{ db?.version || '—' }} · {{ db?.tableCount ?? 0 }} 张 kafka_ 表 · Schema {{ db?.schemaVersion ?? 0 }}</span>
        </el-form-item>
        <el-form-item label="配置文件">
          <span class="km-path">{{ db?.path || '—' }}</span>
        </el-form-item>
        <el-form-item>
          <el-button :loading="dbTesting" @click="testDb">测试当前连接</el-button>
          <el-button :loading="dbFormTesting" @click="testDbForm">测试表单</el-button>
          <el-button type="success" plain :loading="dbInitializing" @click="initializeDb(true)">
            创建库并初始化
          </el-button>
          <el-button :loading="dbInitializingTables" @click="initializeDb(false)">仅初始化表</el-button>
          <el-button type="primary" :loading="dbSaving" @click="saveDb">保存并重连</el-button>
          <el-popconfirm
            title="将重建插件数据表，可能清空监控数据，确认继续？"
            width="280"
            @confirm="rebuildDb"
          >
            <template #reference><el-button type="danger" plain :loading="rebuilding">重建数据表</el-button></template>
          </el-popconfirm>
        </el-form-item>
      </el-form>
    </el-card>

    <!-- 目录编辑弹窗 -->
    <el-dialog v-model="sourceDialog" :title="editingId ? '编辑采集目录' : '新增采集目录'" width="680px" append-to-body>
      <el-form :model="sourceForm" label-width="132px" size="small">
        <div class="km-form-grid">
          <el-form-item label="名称" required><el-input v-model="sourceForm.name" /></el-form-item>
          <el-form-item label="节点 ID" required>
            <el-select v-model="sourceForm.nodeId" filterable allow-create default-first-option class="km-full">
              <el-option v-for="o in nodeOptions(false)" :key="o.value" :label="o.label" :value="o.value" />
            </el-select>
          </el-form-item>
          <el-form-item label="类型">
            <el-select v-model="sourceForm.type" class="km-full">
              <el-option label="SFTP" value="SFTP" />
              <el-option label="本地目录" value="LOCAL" />
              <el-option label="挂载目录" value="MOUNT" />
            </el-select>
          </el-form-item>
          <el-form-item label="扫描间隔">
            <el-select v-model="sourceForm.scanIntervalSec" class="km-full">
              <el-option label="继承全局" :value="0" />
              <el-option v-for="v in [3, 5, 15, 30, 60]" :key="v" :label="`${v} 秒`" :value="v" />
            </el-select>
          </el-form-item>
        </div>

        <template v-if="sourceForm.type === 'SFTP'">
          <div class="km-form-grid">
            <el-form-item label="主机" required><el-input v-model="sourceForm.host" /></el-form-item>
            <el-form-item label="端口"><el-input-number v-model="sourceForm.port" :min="1" :max="65535" /></el-form-item>
            <el-form-item label="用户名"><el-input v-model="sourceForm.username" /></el-form-item>
            <el-form-item label="认证方式">
              <el-select v-model="sourceForm.authType" class="km-full">
                <el-option label="密码" value="PASSWORD" />
                <el-option label="私钥" value="PRIVATE_KEY" />
              </el-select>
            </el-form-item>
          </div>
          <el-form-item v-if="sourceForm.authType === 'PASSWORD'" label="密码">
            <el-input
              v-model="sourceForm.password"
              type="password"
              show-password
              :placeholder="editingId ? '****** 表示不修改' : '请输入 SFTP 密码'"
            />
          </el-form-item>
          <template v-else>
            <el-form-item label="私钥路径"><el-input v-model="sourceForm.privateKeyPath" /></el-form-item>
            <el-form-item label="私钥口令">
              <el-input
                v-model="sourceForm.privateKeyPassphrase"
                type="password"
                show-password
                :placeholder="editingId ? '****** 表示不修改' : '无私钥口令可留空'"
              />
            </el-form-item>
          </template>
          <el-form-item label="主机密钥">
            <el-select v-model="sourceForm.hostKeyCheck" class="km-full">
              <el-option label="首次接受并保存 (ACCEPT_NEW)" value="ACCEPT_NEW" />
              <el-option label="严格校验 (STRICT)" value="STRICT" />
              <el-option label="不校验 (OFF)" value="OFF" />
            </el-select>
          </el-form-item>
        </template>

        <el-form-item label="目录路径" required>
          <el-input v-model="sourceForm.remoteDir" placeholder="/opt/jarboot/workspace/xxx_stat" />
        </el-form-item>
        <div class="km-form-grid">
          <el-form-item label="文件匹配"><el-input v-model="sourceForm.glob" placeholder="*.jsonl" /></el-form-item>
          <el-form-item label="文件格式">
            <el-select v-model="sourceForm.format" class="km-full">
              <el-option label="自动识别" value="AUTO" />
              <el-option label="JSONL" value="JSONL" />
              <el-option label="快照 JSON" value="SNAPSHOT_JSON" />
            </el-select>
          </el-form-item>
          <el-form-item label="计数模式">
            <el-select v-model="sourceForm.counterMode" class="km-full">
              <el-option label="当天累计" value="CUMULATIVE" />
              <el-option label="区间增量" value="DELTA" />
            </el-select>
          </el-form-item>
          <el-form-item label="递归子目录">
            <el-switch v-model="sourceForm.recursive" />
          </el-form-item>
        </div>
      </el-form>
      <template #footer>
        <el-button size="small" @click="sourceDialog = false">取消</el-button>
        <el-button type="primary" size="small" :loading="sourceSaving" @click="saveSource">保存</el-button>
      </template>
    </el-dialog>

    <!-- 连接测试结果 -->
    <el-dialog v-model="testDialog" title="目录连接测试" width="560px" append-to-body>
      <el-result
        :icon="testResult?.ok ? 'success' : 'error'"
        :title="testResult?.message || (testResult?.ok ? '测试通过' : '测试失败')"
      />
      <ul v-if="testResult?.steps?.length" class="km-test-steps">
        <li v-for="(s, i) in testResult.steps" :key="i">{{ s }}</li>
      </ul>
      <div v-if="testResult?.samplePath" class="km-sub">样例文件：{{ testResult.samplePath }}</div>
    </el-dialog>
  </div>
</template>

<script setup lang="ts">
/**
 * 采集配置第二阶段页面：SFTP/本地目录、全局扫描、Lag 调度、插件 MySQL。
 * 写操作均由后端做权限校验和审计；前端不保存明文密码。
 */
import { computed, onMounted, reactive, ref } from 'vue';
import { ElMessage, ElMessageBox } from '../sdk';
import {
  configApi,
  type DatabaseConfig,
  type DatabaseInitializeResult,
  type LagStatus,
  type SourceConfig,
  type SourceTestResult,
} from '../api/config';
import { loadNodes, nodeLabel, nodeOptions } from '../store';
import { fmtDateTime, fmtInt } from '../utils/format';

type SourceRow = SourceConfig & { _switching?: boolean; _testing?: boolean; _syncing?: boolean };

const globalScan = ref(15);
const globalForm = reactive({ scanIntervalSec: 15, seedMockOnEmpty: false });
const globalSaving = ref(false);

const sources = ref<SourceRow[]>([]);
const sourceLoading = ref(false);
const sourceDialog = ref(false);
const sourceSaving = ref(false);
const editingId = ref('');
const sourceForm = reactive<SourceConfig>(emptySource());
const testDialog = ref(false);
const testResult = ref<SourceTestResult | null>(null);

const lag = ref<LagStatus | null>(null);
const lagLoading = ref(false);
const lagSaving = ref(false);
const collecting = ref(false);
const lagForm = reactive({ enabled: true, intervalSeconds: 60, mode: 'PRIMARY_PER_TOPIC', retentionDays: 7, hourRetentionDays: 30 });

const db = ref<DatabaseConfig | null>(null);
const dbLoading = ref(false);
const dbSaving = ref(false);
const dbTesting = ref(false);
const dbFormTesting = ref(false);
const dbInitializing = ref(false);
const dbInitializingTables = ref(false);
const rebuilding = ref(false);
const dbForm = reactive({ host: '', port: 3306, name: '', username: '', password: '******' });

const enabledCount = computed(() => sources.value.filter(s => s.enabled).length);
const errorCount = computed(() => sources.value.filter(s => ['ERROR', 'AUTH_FAILED'].includes(s.state || '')).length);
const dbConnected = computed(() => db.value?.status === '已连接' || /连接成功|READY|UP/i.test(db.value?.status || ''));
const lagNotice = computed(() => lag.value?.lastError || '');
const lagNoticeType = computed<'success' | 'warning' | 'error' | 'info'>(() => {
  const msg = lagNotice.value;
  if (!msg) return 'info';
  if (/没有消费者组|暂无可采集|groups=0/i.test(msg)) return 'info';
  return 'error';
});

function emptySource(): SourceConfig {
  return {
    name: '',
    type: 'SFTP',
    enabled: false,
    nodeId: '',
    host: '',
    port: 22,
    username: 'root',
    authType: 'PASSWORD',
    password: '',
    privateKeyPath: '',
    privateKeyPassphrase: '',
    remoteDir: '',
    glob: '*.jsonl',
    recursive: false,
    format: 'JSONL',
    counterMode: 'CUMULATIVE',
    scanIntervalSec: 15,
    hostKeyCheck: 'ACCEPT_NEW',
  };
}

function stateText(state?: string): string {
  const map: Record<string, string> = {
    IDLE: '空闲', ACTIVE: '正常', SCANNING: '扫描中', RUNNING: '扫描中', RETRY: '重试中',
    SUCCESS: '正常', DISABLED: '已停用', ERROR: '异常', AUTH_FAILED: '认证失败',
  };
  return map[state || ''] || state || '未知';
}
function sourceStateType(state?: string): 'success' | 'warning' | 'danger' | 'info' {
  if (state === 'SUCCESS' || state === 'ACTIVE' || state === 'IDLE') return 'success';
  if (state === 'RUNNING' || state === 'SCANNING' || state === 'RETRY') return 'warning';
  if (state === 'ERROR' || state === 'AUTH_FAILED') return 'danger';
  return 'info';
}

async function loadAll(): Promise<void> {
  await Promise.all([loadGlobal(), loadSources(), loadLag(), loadDatabase()]);
}

async function loadGlobal(): Promise<void> {
  const data = await configApi.get();
  globalScan.value = data.scanIntervalSec;
  globalForm.scanIntervalSec = data.scanIntervalSec;
  globalForm.seedMockOnEmpty = !!data.seedMockOnEmpty;
}

async function saveGlobal(): Promise<void> {
  globalSaving.value = true;
  try {
    const data = await configApi.update({ ...globalForm });
    globalScan.value = data.scanIntervalSec;
    ElMessage.success('全局配置已保存');
  } finally {
    globalSaving.value = false;
  }
}

async function loadSources(): Promise<void> {
  sourceLoading.value = true;
  try {
    const data = await configApi.directories();
    sources.value = (data.items || []).map(item => ({ ...item }));
    if (data.scanIntervalSec) globalScan.value = data.scanIntervalSec;
  } finally {
    sourceLoading.value = false;
  }
}

function openCreateSource(): void {
  editingId.value = '';
  Object.assign(sourceForm, emptySource());
  const firstNode = nodeOptions(false)[0];
  if (firstNode) sourceForm.nodeId = firstNode.value;
  sourceDialog.value = true;
}

function openEditSource(row: SourceConfig): void {
  editingId.value = row.id || '';
  Object.assign(sourceForm, emptySource(), row, {
    password: '******',
    privateKeyPassphrase: row.privateKeyPassphrase ? '******' : '',
  });
  sourceDialog.value = true;
}

async function saveSource(): Promise<void> {
  if (!sourceForm.name || !sourceForm.nodeId || !sourceForm.remoteDir) {
    ElMessage.warning('名称、节点 ID 和目录路径不能为空');
    return;
  }
  sourceSaving.value = true;
  try {
    if (editingId.value) {
      await configApi.updateDirectory(editingId.value, { ...sourceForm });
      ElMessage.success('目录已更新');
    } else {
      await configApi.createDirectory({ ...sourceForm, enabled: false });
      ElMessage.success('目录已创建，测试通过后可启用');
    }
    sourceDialog.value = false;
    await loadSources();
  } finally {
    sourceSaving.value = false;
  }
}

async function deleteSource(row: SourceRow): Promise<void> {
  if (!row.id) return;
  await configApi.deleteDirectory(row.id);
  ElMessage.success('采集配置已删除');
  await loadSources();
}

async function toggleSource(row: SourceRow, enabled: boolean): Promise<void> {
  if (!row.id) return;
  row._switching = true;
  try {
    const updated = await configApi.enableDirectory(row.id, enabled);
    Object.assign(row, updated);
    ElMessage.success(enabled ? '已启用' : '已停用');
  } finally {
    row._switching = false;
  }
}

async function testSource(row: SourceRow): Promise<void> {
  if (!row.id) return;
  row._testing = true;
  try {
    testResult.value = await configApi.testDirectory(row.id);
    testDialog.value = true;
  } finally {
    row._testing = false;
  }
}

async function syncSource(row: SourceRow): Promise<void> {
  if (!row.id) return;
  row._syncing = true;
  try {
    const r = await configApi.syncDirectory(row.id);
    ElMessage.success(`同步完成：新增 ${r.inserted ?? 0}，跳过 ${r.skipped ?? 0}，失败 ${r.failed ?? 0}`);
    await loadSources();
  } finally {
    row._syncing = false;
  }
}

async function loadLag(): Promise<void> {
  lagLoading.value = true;
  try {
    lag.value = await configApi.lag();
    Object.assign(lagForm, {
      enabled: lag.value.enabled,
      intervalSeconds: lag.value.intervalSeconds,
      mode: lag.value.mode,
      retentionDays: lag.value.retentionDays,
      hourRetentionDays: lag.value.hourRetentionDays,
    });
  } finally {
    lagLoading.value = false;
  }
}

async function saveLag(confirmAll = false): Promise<void> {
  lagSaving.value = true;
  try {
    lag.value = await configApi.updateLag({ ...lagForm, confirm: confirmAll ? 'true' : undefined });
    ElMessage.success('Lag 配置已保存并重排调度');
  } catch (e: any) {
    if (!confirmAll && e?.code === 4005) {
      try {
        await ElMessageBox.confirm(`${e.msg || 'ALL_ACTIVE 写入量较大'}，确认继续开启？`, '容量确认', {
          type: 'warning',
          confirmButtonText: '确认开启',
        });
        await saveLag(true);
        return;
      } catch {
        // 用户取消，保留弹窗当前选择，不继续提交
      }
    }
  } finally {
    lagSaving.value = false;
  }
}

async function collectNow(): Promise<void> {
  collecting.value = true;
  try {
    const r = await configApi.collectLag();
    const summary = `集群 ${r.clusters ?? 0} 个，消费者组 ${r.groups ?? 0} 个，采样记录 ${r.samples ?? r.rows ?? 0} 条`;
    const errors = Array.isArray(r.errors) ? r.errors.filter(Boolean) : [];
    const warnings = Array.isArray(r.warnings) ? r.warnings.filter(Boolean) : [];
    if (errors.length) {
      ElMessage.error(`${summary}；失败：${errors.join('；')}`);
    } else if (warnings.length) {
      ElMessage.warning(`${summary}；提示：${warnings.join('；')}`);
    } else {
      ElMessage.success(summary);
    }
    await loadLag();
  } finally {
    collecting.value = false;
  }
}

async function loadDatabase(): Promise<void> {
  dbLoading.value = true;
  try {
    db.value = await configApi.database();
    Object.assign(dbForm, {
      host: db.value.host,
      port: db.value.port,
      name: db.value.name,
      username: db.value.username,
      password: '******',
    });
  } finally {
    dbLoading.value = false;
  }
}

async function testDb(): Promise<void> {
  dbTesting.value = true;
  try {
    const r = await configApi.testDatabase();
    if (r.connected) ElMessage.success(r.message || '连接成功');
    else ElMessage.error(r.message || '连接失败');
  } finally {
    dbTesting.value = false;
  }
}

async function testDbForm(): Promise<void> {
  dbFormTesting.value = true;
  try {
    const result = await configApi.testDatabaseForm({ ...dbForm });
    if (result.connected) {
      ElMessage.success(result.message || '连接成功');
    } else {
      ElMessage.error(result.message || '连接失败');
    }
  } finally {
    dbFormTesting.value = false;
  }
}

async function initializeDb(createDatabase: boolean): Promise<void> {
  if (createDatabase) {
    dbInitializing.value = true;
  } else {
    dbInitializingTables.value = true;
  }
  try {
    const result: DatabaseInitializeResult = await configApi.initializeDatabase({
      ...dbForm,
      createDatabase,
    });
    db.value = result;
    Object.assign(dbForm, {
      host: result.host,
      port: result.port,
      name: result.name,
      username: result.username,
      password: '******',
    });
    ElMessage.success(result.message || (createDatabase ? '数据库初始化完成' : '数据表初始化完成'));
  } finally {
    dbInitializing.value = false;
    dbInitializingTables.value = false;
  }
}

async function saveDb(): Promise<void> {
  dbSaving.value = true;
  try {
    db.value = await configApi.updateDatabase({ ...dbForm });
    ElMessage.success('数据库配置已保存，连接正常');
  } finally {
    dbSaving.value = false;
  }
}

async function rebuildDb(): Promise<void> {
  rebuilding.value = true;
  try {
    db.value = await configApi.rebuildDatabase();
    ElMessage.success(db.value.seeded ? '表已重建并写入种子数据' : '表已重建');
  } finally {
    rebuilding.value = false;
  }
}

onMounted(async () => {
  await loadNodes(true);
  await loadAll();
});
</script>

<style scoped>
.km-config { padding: 4px 2px 24px; }
.km-card { margin-bottom: 14px; border-color: var(--jb-line, rgba(128,140,160,.2)); background: var(--jb-panel, rgba(255,255,255,.02)); }
.km-card :deep(.el-card__header) { padding: 12px 16px; }
.km-card :deep(.el-card__body) { padding: 14px 16px 16px; }
.km-head { display: flex; justify-content: space-between; align-items: flex-start; gap: 12px; flex-wrap: wrap; }
.km-head h3 { margin: 0; font-size: 15px; }
.km-head p { margin: 6px 0 0; color: var(--jb-text-3, #8a93a6); font-size: 11.5px; line-height: 1.6; }
.km-head-actions { display: flex; gap: 8px; align-items: center; flex-wrap: wrap; }
.km-sub { color: var(--jb-text-3, #8a93a6); font-size: 11px; line-height: 1.6; }
.km-path, .km-source-name { font-size: 12.5px; word-break: break-all; }
.km-source-name { font-weight: 600; }
.km-runtime { margin-left: 8px; color: var(--jb-text-2, #c2c9d6); font-size: 11.5px; }
.km-error-text { margin-top: 4px; color: #f56c6c; font-size: 11px; line-height: 1.5; word-break: break-all; }
.km-lag-notice { margin: 4px 0 14px; }
.km-form-hint { margin-left: 10px; color: var(--jb-text-3, #8a93a6); font-size: 11px; }
.km-two-col { display: grid; grid-template-columns: 1fr 1fr; gap: 14px; }
.km-full { width: 100%; }
.km-capacity { display: grid; grid-template-columns: repeat(2, 1fr); gap: 8px; margin: 0 0 14px; padding: 10px 12px; border-radius: 8px; background: var(--jb-fill, rgba(128,140,160,.08)); color: var(--jb-text-2, #c2c9d6); font-size: 11.5px; }
.km-db-form { max-width: 720px; }
.km-db-error { margin: 0 0 14px; }
.km-form-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 0 14px; }
.km-test-steps { margin: 0; padding-left: 20px; color: var(--jb-text-2, #c2c9d6); font-size: 12.5px; line-height: 1.9; }
@media (max-width: 1100px) { .km-two-col, .km-form-grid { grid-template-columns: 1fr; } }
</style>
