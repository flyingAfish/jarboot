<!--
  Kafka Admin 页面：集群概览、Topics、Groups 与 Topic 消费情况。
-->
<template>
  <div class="km-admin">
    <!-- 集群选择与全局操作 -->
    <el-card shadow="never" class="km-card">
      <div class="km-admin-head">
        <div class="km-admin-title">
          <span class="km-cluster-logo">K</span>
          <div class="km-admin-title-text">
            <div class="km-admin-name-line">
              <span class="km-admin-name">{{ current?.name || selectedKey || '未选择集群' }}</span>
              <el-tag v-if="current?.env" size="small" type="success" effect="plain" class="km-env-tag">
                {{ current.env }}
              </el-tag>
              <span class="km-state" :class="healthClass">{{ statusText }}</span>
            </div>
            <div class="km-admin-sub">{{ clusterSubText }}</div>
            <el-select
              v-model="selectedKey"
              filterable
              placeholder="选择集群"
              class="km-cluster-select km-admin-switch"
              @change="onClusterChange"
            >
              <el-option
                v-for="c in clusters"
                :key="c.key"
                :label="`${c.name || c.key}（${c.bootstrap || c.key}）`"
                :value="c.key"
              >
                <div class="km-option">
                  <span>{{ c.name || c.key }}</span>
                  <em>{{ c.env || '—' }} · {{ c.live ? 'LIVE' : '快照' }}</em>
                </div>
              </el-option>
            </el-select>
          </div>
        </div>
        <div class="km-admin-actions">
          <span class="km-sync-text" :title="syncFullTime">{{ syncText }}</span>
          <el-button size="small" :loading="snapshotLoading" @click="loadSnapshot(true)">刷新</el-button>
          <el-button size="small" @click="openCreate">新增</el-button>
          <el-button size="small" :disabled="!current" @click="openEdit">编辑</el-button>
          <el-popconfirm
            title="删除集群会同时清理该集群的 Topic/Group/Lag 快照，确认删除？"
            width="280"
            @confirm="removeCluster"
          >
            <template #reference>
              <el-button size="small" type="danger" plain :disabled="!current">删除</el-button>
            </template>
          </el-popconfirm>
        </div>
      </div>

      <el-alert
        v-if="snapshot?.error"
        class="km-warn"
        type="warning"
        :closable="false"
        show-icon
        :title="snapshot.error"
      />

    </el-card>

    <el-card shadow="never" class="km-card km-tabs-card">
      <el-tabs v-model="tab">
        <!-- 集群概览 -->
        <el-tab-pane label="集群概览" name="overview">
          <div v-loading="snapshotLoading" class="km-overview">
            <div class="km-kpi-grid">
              <div class="km-kpi"><span>Brokers</span><b>{{ fmtInt(brokerCount) }}</b></div>
              <div class="km-kpi"><span>Topics</span><b>{{ fmtInt(counts.topics) }}</b></div>
              <div class="km-kpi"><span>Partitions</span><b>{{ fmtInt(counts.partitions) }}</b></div>
              <div class="km-kpi"><span>Groups</span><b>{{ fmtInt(counts.groups) }}</b></div>
              <div class="km-kpi danger"><span>URP</span><b>{{ fmtInt(counts.underReplicated) }}</b></div>
              <div class="km-kpi danger"><span>Offline</span><b>{{ fmtInt(counts.offline) }}</b></div>
              <div class="km-kpi"><span>Controller</span><b>{{ controllerId ?? '—' }}</b></div>
              <div class="km-kpi"><span>版本</span><b class="km-text-value">{{ current?.version || '未知' }}</b></div>
            </div>

            <section class="km-panel">
              <div class="km-panel-head">
                <div>
                  <h3>Broker 节点</h3>
                  <p>Leader / 副本分布与节点状态，数据来自 Kafka AdminClient。</p>
                </div>
                <el-tag size="small" type="success" effect="plain">{{ brokerRows.length }} 个节点</el-tag>
              </div>
              <el-table :data="brokerRows" size="small" stripe class="km-table">
                <el-table-column label="Broker" min-width="130">
                  <template #default="{ row }"><b>broker-{{ row.id }}</b></template>
                </el-table-column>
                <el-table-column label="Host" min-width="220" show-overflow-tooltip>
                  <template #default="{ row }">
                    <span class="km-mono">{{ row.host || '—' }}<template v-if="row.port">:{{ row.port }}</template></span>
                  </template>
                </el-table-column>
                <el-table-column label="Rack" min-width="110">
                  <template #default="{ row }">{{ row.rack || '—' }}</template>
                </el-table-column>
                <el-table-column label="角色" width="130">
                  <template #default="{ row }">
                    <el-tag v-if="row.id === controllerId" size="small" type="primary" effect="plain">Controller</el-tag>
                    <span v-else class="km-text-muted">Follower</span>
                  </template>
                </el-table-column>
                <el-table-column label="Leader 分区" width="120">
                  <template #default="{ row }">{{ fmtInt(row.leaders) }}</template>
                </el-table-column>
                <el-table-column label="副本数" width="110">
                  <template #default="{ row }">{{ fmtInt(row.replicas) }}</template>
                </el-table-column>
                <el-table-column label="状态" width="100">
                  <template #default>
                    <span class="km-state is-ok">在线</span>
                  </template>
                </el-table-column>
                <template #empty><el-empty :image-size="70" description="暂无 Broker 元数据" /></template>
              </el-table>
            </section>

            <div class="km-overview-grid">
              <section class="km-panel">
                <div class="km-panel-head"><h3>集群信息</h3></div>
                <dl class="km-kv">
                  <div><dt>Cluster ID</dt><dd class="km-mono">{{ clusterIdText }}</dd></div>
                  <div><dt>Kafka 版本</dt><dd>{{ current?.version || '—' }}</dd></div>
                  <div><dt>Controller</dt><dd>{{ controllerId === null ? '—' : `broker-${controllerId}` }}</dd></div>
                  <div><dt>安全协议</dt><dd>{{ securityText }}</dd></div>
                  <div><dt>分区总数</dt><dd>{{ fmtInt(counts.partitions ?? current?.partitionTotal) }}</dd></div>
                  <div><dt>默认副本数</dt><dd>{{ fmtInt(counts.defaultReplicationFactor ?? current?.rf) }}</dd></div>
                  <div class="km-kv-wide"><dt>Bootstrap</dt><dd class="km-mono">{{ bootstrapText }}</dd></div>
                  <div class="km-kv-wide"><dt>快照时间</dt><dd>{{ snapshot?.generatedAt ? fmtDateTime(snapshot.generatedAt) : '—' }}</dd></div>
                </dl>
              </section>

              <section class="km-panel">
                <div class="km-panel-head"><h3>集群健康</h3></div>
                <div class="km-health-list">
                  <div v-for="row in healthRows" :key="row.label" class="km-health-row">
                    <span>{{ row.label }}</span>
                    <b :class="row.tone">{{ row.value }}</b>
                  </div>
                </div>
              </section>
            </div>
          </div>
        </el-tab-pane>

        <!-- Topic -->
        <el-tab-pane name="topics">
          <template #label>
            Topics<span class="km-count-pill" title="Topic 列表总数（默认不含内部 Topic）">{{ topicTotal }}</span>
          </template>
          <div class="km-filter-bar">
            <el-input
              v-model="topicQuery.keyword"
              clearable
              placeholder="搜索 Topic 名称"
              class="km-search"
              @input="scheduleTopicSearch"
              @clear="loadTopics(1)"
              @keyup.enter="loadTopics(1)"
            />
            <el-checkbox v-model="topicQuery.onlyUnhealthy" @change="loadTopics(1)">仅异常</el-checkbox>
            <el-checkbox v-model="topicQuery.includeInternal" @change="loadTopics(1)">包含内部 Topic</el-checkbox>
            <el-button type="primary" size="small" @click="loadTopics(1)">查询</el-button>
          </div>
          <el-table :data="topics" v-loading="topicsLoading" size="small" stripe class="km-table">
            <el-table-column prop="name" label="Topic" min-width="240" show-overflow-tooltip>
              <template #default="{ row }">
                <el-link type="primary" :underline="false" @click="openTopic(row.name)">{{ row.name }}</el-link>
                <el-tag v-if="row.internal" size="small" effect="plain" class="km-mini-tag">内部</el-tag>
              </template>
            </el-table-column>
            <el-table-column prop="partitions" label="分区" width="80" />
            <el-table-column prop="rf" label="RF" width="70" />
            <el-table-column label="状态" width="110">
              <template #default="{ row }">
                <el-tag size="small" :type="topicStatusType(row.status)" effect="plain">{{ row.status || '—' }}</el-tag>
              </template>
            </el-table-column>
            <el-table-column prop="urp" label="URP" width="80" />
            <el-table-column prop="offline" label="Offline" width="90" />
            <el-table-column label="消息量区间" min-width="170">
              <template #default="{ row }">
                <span v-if="row.offsetError" class="km-warn-text">部分分区偏移量读取失败</span>
                <span v-else-if="row.latestOffset >= 0">{{ fmtCompact(row.earliestOffset) }} ~ {{ fmtCompact(row.latestOffset) }}</span>
                <span v-else>—</span>
              </template>
            </el-table-column>
            <el-table-column prop="retention" label="保留" width="100" />
            <el-table-column label="操作" width="80" fixed="right">
              <template #default="{ row }">
                <el-button link type="primary" size="small" @click="openTopic(row.name)">详情</el-button>
              </template>
            </el-table-column>
            <template #empty><el-empty :image-size="70" description="暂无 Topic 数据" /></template>
          </el-table>
          <div class="km-pager">
            <el-pagination
              background
              small
              layout="total, sizes, prev, pager, next"
              :total="topicPage.total"
              :page-sizes="[20, 50, 100, 200]"
              :current-page="topicQuery.page"
              :page-size="topicQuery.pageSize"
              @current-change="p => loadTopics(p)"
              @size-change="onTopicSizeChange"
            />
          </div>
        </el-tab-pane>

        <!-- Groups -->
        <el-tab-pane name="groups">
          <template #label>
            消费者组<span class="km-count-pill" title="Kafka 消费者组列表总数">{{ groupTotal }}</span>
          </template>
          <div class="km-filter-bar">
            <el-input
              v-model="groupQuery.keyword"
              clearable
              placeholder="搜索 Group ID"
              class="km-search"
              @input="scheduleGroupSearch"
              @clear="loadGroups(1)"
              @keyup.enter="loadGroups(1)"
            />
            <el-select
              v-model="groupQuery.state"
              clearable
              :value-on-clear="''"
              placeholder="状态"
              class="km-state-select"
              @change="loadGroups(1)"
            >
              <el-option label="Stable" value="Stable" />
              <el-option label="Empty" value="Empty" />
              <el-option label="PreparingRebalance" value="PreparingRebalance" />
              <el-option label="CompletingRebalance" value="CompletingRebalance" />
              <el-option label="Dead" value="Dead" />
            </el-select>
            <el-input
              v-model="groupQuery.topic"
              clearable
              placeholder="按订阅 Topic 过滤"
              class="km-search"
              @input="scheduleGroupSearch"
              @clear="loadGroups(1)"
              @keyup.enter="loadGroups(1)"
            />
            <el-button type="primary" size="small" @click="loadGroups(1)">查询</el-button>
          </div>
          <el-table :data="groups" v-loading="groupsLoading" size="small" stripe class="km-table">
            <el-table-column prop="name" label="Group ID" min-width="240" show-overflow-tooltip>
              <template #default="{ row }">
                <el-link type="primary" :underline="false" @click="openGroup(row.name)">{{ row.name }}</el-link>
              </template>
            </el-table-column>
            <el-table-column prop="state" label="状态" width="150" />
            <el-table-column prop="members" label="成员" width="80" />
            <el-table-column prop="lag" label="总 Lag" width="110">
              <template #default="{ row }"><b :class="{ 'km-danger': Number(row.lag) > 0 }">{{ fmtInt(row.lag) }}</b></template>
            </el-table-column>
            <el-table-column prop="coordinator" label="Coordinator" width="110" />
            <el-table-column prop="topics" label="Topics" min-width="260" show-overflow-tooltip />
            <el-table-column label="操作" width="80" fixed="right">
              <template #default="{ row }">
                <el-button link type="primary" size="small" @click="openGroup(row.name)">详情</el-button>
              </template>
            </el-table-column>
            <template #empty><el-empty :image-size="70" description="暂无消费者组；Kafka 0.11 或无提交位点时可能为空" /></template>
          </el-table>
          <div class="km-pager">
            <el-pagination
              background
              small
              layout="total, sizes, prev, pager, next"
              :total="groupPage.total"
              :page-sizes="[20, 50, 100, 200]"
              :current-page="groupQuery.page"
              :page-size="groupQuery.pageSize"
              @current-change="p => loadGroups(p)"
              @size-change="onGroupSizeChange"
            />
          </div>
        </el-tab-pane>

        <!-- Topic 消费情况 -->
        <el-tab-pane label="Topic 消费情况" name="lag">
          <div class="km-filter-bar km-lag-bar">
            <el-select
              v-model="lagTopic"
              filterable
              clearable
              :value-on-clear="''"
              default-first-option
              placeholder="全部 Topic"
              class="km-lag-topic"
              @change="onTopicFilterChange"
              @clear="onTopicFilterChange"
            >
              <el-option v-for="t in lagTopicOptions" :key="t" :label="t" :value="t" />
            </el-select>
            <el-select
              v-model="lagGroup"
              filterable
              clearable
              :value-on-clear="''"
              default-first-option
              placeholder="全部消费者组"
              class="km-lag-group"
              @change="scheduleLagReload"
              @clear="scheduleLagReload"
            >
              <el-option v-for="g in lagGroupOptions" :key="g" :label="g" :value="g" />
            </el-select>
            <el-input-number
              v-model="topN"
              :min="1"
              :max="50"
              size="small"
              controls-position="right"
              :disabled="showAll"
              @input="scheduleTopNChange"
              @change="onTopNChange"
            />
            <el-checkbox v-model="showAll" @change="onShowAllChange">全部分区</el-checkbox>
            <el-button type="primary" size="small" :loading="lagLoading" @click="loadLag">查询</el-button>
            <el-button size="small" :disabled="!canShowTrend" :loading="lagLoading" @click="loadTrend">刷新趋势</el-button>
          </div>

          <div class="km-lag-summary">
            <span>Topic：<b>{{ lagTopic || '全部' }}</b></span>
            <span>Group：<b>{{ lagGroup || '全部' }}</b></span>
            <span>Topic / Group：{{ latest?.topicCount || 0 }} / {{ latest?.groupCount || 0 }}</span>
            <span>总 Lag：<b :class="{ 'km-danger': Number(latest?.totalLag) > 0 }">{{ fmtInt(latest?.totalLag || 0) }}</b></span>
            <span v-if="latest?.maxLag">
              最大 Lag：{{ latest.maxTopic }} / {{ latest.maxGroup }} / P{{ latest.maxPartition }} /
              <b :class="{ 'km-danger': Number(latest.maxLag) > 5000 }">{{ fmtInt(latest.maxLag) }}</b>
            </span>
            <span v-if="latest?.collectTime">最新采集批次：{{ fmtDateTime(latest.collectTime) }}</span>
          </div>

          <LagTrendChart v-if="canShowTrend" :series="trend?.series || []" />
          <el-empty
            v-else
            :image-size="64"
            description="选择具体 Topic 和消费者组后查看分区趋势；下方展示最新分区 Lag 明细"
          />

          <el-table :data="lagRows" size="small" stripe class="km-table" max-height="430">
            <el-table-column prop="topic" label="Topic" min-width="190" show-overflow-tooltip />
            <el-table-column prop="group" label="消费者组" min-width="180" show-overflow-tooltip />
            <el-table-column prop="partition" label="分区" width="70" />
            <el-table-column label="已提交位点" min-width="130">
              <template #default="{ row }">{{ row.noCommit || row.current === null ? '无提交' : fmtInt(row.current) }}</template>
            </el-table-column>
            <el-table-column prop="logEnd" label="Log End" min-width="120">
              <template #default="{ row }">{{ fmtInt(row.logEnd) }}</template>
            </el-table-column>
            <el-table-column prop="logOffset" label="Lag" width="100">
              <template #default="{ row }"><b :class="{ 'km-danger': Number(row.logOffset) > 5000 }">{{ fmtInt(row.logOffset) }}</b></template>
            </el-table-column>
            <el-table-column label="消费速率" width="120">
              <template #default="{ row }">{{ fmtRate(row.rate) }} 条/s</template>
            </el-table-column>
            <el-table-column label="状态" width="90">
              <template #default="{ row }">
                <el-tag size="small" :type="row.status === '落后' ? 'danger' : 'success'">{{ row.status || '—' }}</el-tag>
              </template>
            </el-table-column>
            <el-table-column label="采集时间" width="165">
              <template #default="{ row }">{{ row.collectTime ? fmtDateTime(row.collectTime) : '—' }}</template>
            </el-table-column>
            <template #empty>
              <el-empty
                :image-size="70"
                :description="lagTopic || lagGroup
                  ? '当前筛选条件在最新采集批次中无记录'
                  : '最新采集批次暂无 Lag 数据；请确认 Lag 采集已启用且消费者组已提交位点'"
              />
            </template>
          </el-table>
          <div v-if="latest?.truncated" class="km-lag-tip">结果已达到 5000 行保护上限，请增加 Topic 或消费者组筛选条件。</div>
        </el-tab-pane>
      </el-tabs>
    </el-card>

    <!-- 集群新增/编辑 -->
    <el-dialog v-model="clusterDialog" :title="editingKey ? '编辑 Kafka 集群' : '新增 Kafka 集群'" width="620px" append-to-body>
      <el-form :model="form" label-width="118px" size="small" class="km-form">
        <el-form-item label="集群标识" required>
          <el-input v-model="form.key" :disabled="!!editingKey" placeholder="例如 hadoop02，保存后不可修改" />
        </el-form-item>
        <el-form-item label="显示名称">
          <el-input v-model="form.name" placeholder="例如 Hadoop02 测试集群" />
        </el-form-item>
        <el-form-item label="环境">
          <el-input v-model="form.env" placeholder="测试 / 生产" />
        </el-form-item>
        <el-form-item label="Bootstrap" required>
          <el-input v-model="form.bootstrap" type="textarea" :rows="2" placeholder="host1:9092,host2:9092" />
        </el-form-item>
        <el-form-item label="安全协议">
          <el-select v-model="form.securityProtocol" class="km-full">
            <el-option label="PLAINTEXT" value="PLAINTEXT" />
            <el-option label="SASL_PLAINTEXT" value="SASL_PLAINTEXT" />
            <el-option label="SASL_SSL" value="SASL_SSL" />
            <el-option label="SSL" value="SSL" />
          </el-select>
        </el-form-item>
        <el-form-item v-if="form.securityProtocol?.startsWith('SASL')" label="SASL Mechanism">
          <el-select v-model="form.mechanism" class="km-full">
            <el-option label="PLAIN" value="PLAIN" />
            <el-option label="SCRAM-SHA-256" value="SCRAM-SHA-256" />
            <el-option label="SCRAM-SHA-512" value="SCRAM-SHA-512" />
          </el-select>
        </el-form-item>
        <el-form-item v-if="form.securityProtocol?.startsWith('SASL')" label="用户名">
          <el-input v-model="form.username" autocomplete="off" />
        </el-form-item>
        <el-form-item v-if="form.securityProtocol?.startsWith('SASL')" label="密码">
          <el-input v-model="form.password" type="password" show-password autocomplete="new-password" placeholder="****** 表示不修改" />
        </el-form-item>
        <el-form-item v-if="form.securityProtocol?.endsWith('SSL')" label="Truststore 路径">
          <el-input v-model="form.truststore" placeholder="插件进程可读取的 JKS/P12 路径" />
        </el-form-item>
        <el-form-item v-if="form.securityProtocol?.endsWith('SSL')" label="Truststore 密码">
          <el-input v-model="form.truststorePassword" type="password" show-password placeholder="****** 表示不修改" />
        </el-form-item>
        <el-form-item label="超时(ms)">
          <el-input-number v-model="form.timeoutMs" :min="3000" :max="60000" :step="1000" />
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button size="small" :loading="testing" @click="testForm">测试连接</el-button>
        <el-button size="small" @click="clusterDialog = false">取消</el-button>
        <el-button type="primary" size="small" :loading="saving" @click="saveCluster">保存</el-button>
      </template>
    </el-dialog>

    <!-- Topic 详情抽屉 -->
    <el-drawer v-model="topicDrawer" :title="`Topic · ${topicDetail?.name || ''}`" size="62%" append-to-body>
      <div v-loading="detailLoading" class="km-drawer-body">
        <div v-if="topicDetail" class="km-detail-grid">
          <div><span>分区</span><b>{{ topicDetail.partitions }}</b></div>
          <div><span>副本因子</span><b>{{ topicDetail.rf }}</b></div>
          <div><span>URP</span><b>{{ topicDetail.urp }}</b></div>
          <div><span>Offline</span><b>{{ topicDetail.offline }}</b></div>
          <div><span>保留</span><b>{{ topicDetail.retention || '—' }}</b></div>
          <div><span>清理策略</span><b>{{ topicDetail.policy || '—' }}</b></div>
        </div>
        <h4>分区副本</h4>
        <el-table :data="topicDetail?.partitionDetails || []" size="small" border max-height="300">
          <el-table-column prop="partition" label="P" width="70" />
          <el-table-column prop="leader" label="Leader" width="90" />
          <el-table-column label="Replicas" min-width="140">
            <template #default="{ row }">{{ (row.replicas || []).join(', ') }}</template>
          </el-table-column>
          <el-table-column label="ISR" min-width="140">
            <template #default="{ row }">{{ (row.isr || []).join(', ') }}</template>
          </el-table-column>
        </el-table>
        <h4>Topic 配置</h4>
        <el-table :data="configRows" size="small" border max-height="320">
          <el-table-column prop="key" label="配置项" min-width="240" />
          <el-table-column prop="value" label="值" min-width="220" show-overflow-tooltip />
        </el-table>
      </div>
    </el-drawer>

    <!-- Group 详情抽屉 -->
    <el-drawer
      v-model="groupDrawer"
      :title="`消费者组 · ${groupDetail?.name || ''}`"
      size="min(880px, 76%)"
      append-to-body
    >
      <div v-loading="detailLoading" class="km-drawer-body">
        <div v-if="groupDetail" class="km-detail-grid">
          <div><span>状态</span><b>{{ groupDetail.state || '—' }}</b></div>
          <div><span>Coordinator</span><b>{{ groupDetail.coordinator ?? '—' }}</b></div>
          <div><span>成员数</span><b>{{ groupDetail.members?.length || 0 }}</b></div>
          <div><span>总 Lag</span><b>{{ fmtInt(groupDetail.filteredLag) }}</b></div>
        </div>
        <h4>订阅 Topic</h4>
        <div class="km-tags">
          <el-tag v-for="t in groupDetail?.subscriptions || []" :key="t" size="small" class="km-mini-tag">{{ t }}</el-tag>
          <span v-if="!groupDetail?.subscriptions?.length">—</span>
        </div>
        <h4>成员与分配</h4>
        <el-table :data="groupDetail?.members || []" size="small" border class="km-group-table">
          <el-table-column prop="memberId" label="Member ID" min-width="180" show-overflow-tooltip />
          <el-table-column prop="clientId" label="Client" min-width="150" show-overflow-tooltip />
          <el-table-column prop="host" label="Host" width="130" show-overflow-tooltip />
          <el-table-column label="分配 Topic / 分区" min-width="220">
            <template #default="{ row }">
              <div v-for="a in row.assignments || []" :key="a.topic" class="km-assign">
                <b>{{ a.topic }}</b>
                <span>P{{ (a.partitions || []).join(', P') }}</span>
              </div>
              <span v-if="!(row.assignments || []).length" class="km-text-muted">无分区分配</span>
            </template>
          </el-table-column>
          <template #empty>
            <el-empty :image-size="70" description="该组当前没有活跃成员；Empty 状态下属于正常现象" />
          </template>
        </el-table>
        <h4>分区位点</h4>
        <el-table :data="groupDetail?.lag || []" size="small" border max-height="300" class="km-group-table">
          <el-table-column prop="topic" label="Topic" min-width="200" show-overflow-tooltip />
          <el-table-column prop="partition" label="P" width="60" />
          <el-table-column prop="committed" label="Committed" width="120" />
          <el-table-column prop="logEnd" label="Log End" width="120" />
          <el-table-column prop="logOffset" label="Lag" width="100">
            <template #default="{ row }">
              <b :class="{ 'km-danger': Number(row.logOffset) > 5000 }">{{ fmtInt(row.logOffset) }}</b>
            </template>
          </el-table-column>
          <template #empty>
            <el-empty :image-size="70" description="暂无已提交位点；Empty 组或从未提交 offset 时可能为空" />
          </template>
        </el-table>
      </div>
    </el-drawer>
  </div>
</template>

<script setup lang="ts">
/**
 * Kafka Admin 第二阶段页面。
 * 只读元数据 + 集群连接配置 CRUD；所有 Kafka 操作均不修改 Topic/Group/Broker。
 */
import { computed, onMounted, onUnmounted, reactive, ref, watch } from 'vue';
import { ElMessage, ElMessageBox } from '../sdk';
import LagTrendChart from '../components/LagTrendChart.vue';
import {
  adminApi,
  type ClusterForm,
  type ClusterSnapshot,
  type ClusterSummary,
  type ConsumptionLatest,
  type GroupDetail,
  type GroupRow,
  type LagTrend,
  type PageResult,
  type TopicDetail,
  type TopicRow,
} from '../api/admin';
import { fmtCompact, fmtDateTime, fmtInt, fmtRate } from '../utils/format';

const tab = ref<'overview' | 'topics' | 'groups' | 'lag'>('overview');
const clusters = ref<ClusterSummary[]>([]);
const selectedKey = ref('');
const current = computed(() => clusters.value.find(c => c.key === selectedKey.value));

const snapshot = ref<ClusterSnapshot | null>(null);
const snapshotLoading = ref(false);

const topics = ref<TopicRow[]>([]);
const topicsLoading = ref(false);
const topicQuery = reactive({ keyword: '', onlyUnhealthy: false, includeInternal: false, page: 1, pageSize: 50 });
const topicPage = reactive({ total: 0 });
const topicBadgeTotal = ref(0);
let topicSearchTimer: number | undefined;
let topicRequestSeq = 0;

const groups = ref<GroupRow[]>([]);
const groupsLoading = ref(false);
const groupQuery = reactive({ keyword: '', state: '', topic: '', page: 1, pageSize: 50 });
const groupPage = reactive({ total: 0 });
const groupBadgeTotal = ref(0);
let groupSearchTimer: number | undefined;
let groupRequestSeq = 0;

const lagTopic = ref('');
const lagGroup = ref('');
const topN = ref(8);
const showAll = ref(true);
const lagLoading = ref(false);
const lagLoaded = ref(false);
let lagRequestSeq = 0;
let trendRequestSeq = 0;
let trendInFlightKey = '';
let trendInFlight: Promise<void> | null = null;
let lagReloadQueued = false;
let topNSearchTimer: number | undefined;
let topNReloadQueued = false;
let suppressTopNInput = false;
const latest = ref<ConsumptionLatest | null>(null);
const trend = ref<LagTrend | null>(null);
const lagRows = computed(() => latest.value?.items || []);
const canShowTrend = computed(() => Boolean(lagTopic.value && lagGroup.value));
const lagPairs = computed(() => latest.value?.pairs || []);
const lagTopicOptions = computed(() => {
  const selectedGroup = String(lagGroup.value ?? '').trim();
  const values = selectedGroup
    ? lagPairs.value.filter(pair => pair.group === selectedGroup).map(pair => pair.topic)
    : latest.value?.topicOptions || [];
  return Array.from(new Set(values)).sort();
});
const lagGroupOptions = computed(() => {
  const selectedTopic = String(lagTopic.value ?? '').trim();
  const values = selectedTopic
    ? lagPairs.value.filter(pair => pair.topic === selectedTopic).map(pair => pair.group)
    : latest.value?.groupOptions || [];
  return Array.from(new Set(values)).sort();
});

const clusterDialog = ref(false);
const editingKey = ref('');
const saving = ref(false);
const testing = ref(false);
const form = reactive<ClusterForm & { mechanism?: string }>(emptyForm());

const topicDrawer = ref(false);
const groupDrawer = ref(false);
const detailLoading = ref(false);
const topicDetail = ref<TopicDetail | null>(null);
const groupDetail = ref<GroupDetail | null>(null);

const counts = computed(() => snapshot.value?.counts || {});
const brokerCount = computed(
  () => snapshot.value?.cluster?.brokers?.length ?? current.value?.brokers?.length ?? 0,
);
const configRows = computed(() =>
  Object.entries(topicDetail.value?.configs || {}).map(([key, value]) => ({ key, value })),
);

const statusText = computed(() => snapshot.value?.status || current.value?.status || '未知');
const healthClass = computed(() => {
  const type = healthType(statusText.value);
  if (type === 'success') return 'is-ok';
  if (type === 'warning') return 'is-warn';
  if (type === 'danger') return 'is-danger';
  return 'is-off';
});
const bootstrapText = computed(
  () => snapshot.value?.cluster?.bootstrap || current.value?.bootstrap || '—',
);
const clusterIdText = computed(
  () => snapshot.value?.cluster?.kafkaClusterId || current.value?.clusterId || '—',
);
const controllerId = computed<number | null>(() => {
  const id = snapshot.value?.cluster?.controllerId ?? current.value?.controller;
  return id === undefined || id === null ? null : Number(id);
});
const brokerRows = computed(
  () => snapshot.value?.cluster?.brokers?.length
    ? snapshot.value.cluster.brokers
    : current.value?.brokers || [],
);
const securityText = computed(() => current.value?.security || 'PLAINTEXT');
const clusterSubText = computed(() => {
  const rawVersion = current.value?.version;
  const version = !rawVersion ? '未知' : /^v/i.test(rawVersion) ? rawVersion : `v${rawVersion}`;
  return `${bootstrapText.value} · ${brokerCount.value} brokers · ${version}`;
});
// 页签角标使用“无搜索条件时的列表总数”，避免快照中的内部 Topic 数与默认列表不一致。
const topicTotal = computed(() => topicBadgeTotal.value || topicPage.total || 0);
const groupTotal = computed(() => groupBadgeTotal.value || groupPage.total || 0);

const nowTick = ref(Date.now());
let syncTimer: number | undefined;
const syncedAt = computed(() => {
  const snapshotTime = Number(snapshot.value?.syncedAt || snapshot.value?.generatedAt || 0);
  if (snapshotTime > 0) return snapshotTime;
  return Number(current.value?.updatedAt || 0);
});
const syncText = computed(() => formatSyncAgo(syncedAt.value, nowTick.value));
const syncFullTime = computed(() => (syncedAt.value ? fmtDateTime(syncedAt.value) : ''));
const healthRows = computed(() => {
  const c = counts.value as Record<string, unknown>;
  const metric = (snapshotValue: unknown, currentValue: unknown): number =>
    Number(snapshotValue ?? currentValue ?? 0);
  const offline = metric(c.offline, current.value?.offline);
  const underReplicated = metric(c.underReplicated, current.value?.urp);
  const disk = Number(current.value?.disk ?? 0);
  const connected = !snapshot.value?.error;
  return [
    {
      label: 'Controller',
      value: controllerId.value === null ? '未获取' : `broker-${controllerId.value} · 正常`,
      tone: 'ok',
    },
    { label: '离线分区', value: `${offline} 个`, tone: offline === 0 ? 'ok' : 'danger' },
    {
      label: '副本不足分区',
      value: `${underReplicated} 个`,
      tone: underReplicated === 0 ? 'ok' : 'warn',
    },
    {
      label: 'Admin 连接',
      value: connected ? `正常 · ${syncText.value}` : '读取异常',
      tone: connected ? 'ok' : 'danger',
    },
    {
      label: '磁盘使用率',
      value: disk > 0 ? `${disk}%` : '未采集',
      tone: disk >= 80 ? 'warn' : 'neutral',
    },
  ];
});

function formatSyncAgo(ts: number, now: number): string {
  if (!ts) return '尚未同步';
  const diff = Math.max(0, now - ts);
  if (diff < 5_000) return '刚刚同步';
  if (diff < 60_000) return `${Math.floor(diff / 1000)} 秒前同步`;
  if (diff < 3_600_000) return `${Math.floor(diff / 60_000)} 分钟前同步`;
  if (diff < 86_400_000) return `${Math.floor(diff / 3_600_000)} 小时前同步`;
  return `${Math.floor(diff / 86_400_000)} 天前同步`;
}

function emptyForm(): ClusterForm & { mechanism: string } {
  return {
    key: '',
    name: '',
    env: '测试',
    bootstrap: '',
    securityProtocol: 'PLAINTEXT',
    mechanism: 'PLAIN',
    username: '',
    password: '',
    truststore: '',
    truststorePassword: '',
    timeoutMs: 12000,
  };
}

function healthType(status?: string): 'success' | 'warning' | 'danger' | 'info' {
  if (status === '健康') return 'success';
  if (status === '告警' || status === '副本不足') return 'warning';
  if (status === '不可用' || status === '危险') return 'danger';
  return 'info';
}
function topicStatusType(status?: string): 'success' | 'warning' | 'danger' | 'info' {
  if (status === '正常') return 'success';
  if (status === '副本不足') return 'warning';
  if (status === '不可用') return 'danger';
  return 'info';
}

async function loadClusters(selectFirst = true): Promise<void> {
  clusters.value = (await adminApi.clusters()) || [];
  if ((!selectedKey.value || !current.value) && selectFirst && clusters.value.length) {
    selectedKey.value = clusters.value[0].key;
  }
  if (selectedKey.value) {
    await onClusterChange();
  }
}

function clearFilterTimers(): void {
  if (topicSearchTimer !== undefined) {
    window.clearTimeout(topicSearchTimer);
    topicSearchTimer = undefined;
  }
  if (groupSearchTimer !== undefined) {
    window.clearTimeout(groupSearchTimer);
    groupSearchTimer = undefined;
  }
  if (topNSearchTimer !== undefined) {
    window.clearTimeout(topNSearchTimer);
    topNSearchTimer = undefined;
  }
  topNReloadQueued = false;
  suppressTopNInput = false;
  topicRequestSeq++;
  groupRequestSeq++;
  trendRequestSeq++;
  trendInFlight = null;
  trendInFlightKey = '';
}

async function onClusterChange(): Promise<void> {
  clearFilterTimers();
  snapshot.value = null;
  topics.value = [];
  groups.value = [];
  topicPage.total = 0;
  groupPage.total = 0;
  topicBadgeTotal.value = 0;
  groupBadgeTotal.value = 0;
  latest.value = null;
  trend.value = null;
  lagLoaded.value = false;
  lagTopic.value = '';
  lagGroup.value = '';
  await Promise.all([loadSnapshot(), loadTopics(1), loadGroups(1)]);
  if (tab.value === 'lag') {
    void loadLag();
  }
}

async function loadSnapshot(force = false): Promise<void> {
  if (!selectedKey.value) return;
  snapshotLoading.value = true;
  try {
    snapshot.value = await adminApi.snapshot(selectedKey.value, force);
    if (force) ElMessage.success('元数据已刷新');
  } finally {
    snapshotLoading.value = false;
  }
}

function scheduleTopicSearch(): void {
  if (topicSearchTimer !== undefined) window.clearTimeout(topicSearchTimer);
  topicSearchTimer = window.setTimeout(() => {
    topicSearchTimer = undefined;
    topicQuery.page = 1;
    void loadTopics();
  }, 350);
}

async function loadTopics(page?: number): Promise<void> {
  if (!selectedKey.value) return;
  if (topicSearchTimer !== undefined) {
    window.clearTimeout(topicSearchTimer);
    topicSearchTimer = undefined;
  }
  if (page) topicQuery.page = page;
  const requestSeq = ++topicRequestSeq;
  topicsLoading.value = true;
  try {
    const data: PageResult<TopicRow> = await adminApi.topics(selectedKey.value, { ...topicQuery });
    if (requestSeq !== topicRequestSeq) return;
    topics.value = data.items || [];
    topicPage.total = data.total || 0;
    if (!topicQuery.keyword?.trim() && !topicQuery.onlyUnhealthy) {
      topicBadgeTotal.value = topicPage.total;
    }
  } finally {
    if (requestSeq === topicRequestSeq) topicsLoading.value = false;
  }
}
function onTopicSizeChange(size: number): void {
  topicQuery.pageSize = size;
  void loadTopics(1);
}

function scheduleGroupSearch(): void {
  if (groupSearchTimer !== undefined) window.clearTimeout(groupSearchTimer);
  groupSearchTimer = window.setTimeout(() => {
    groupSearchTimer = undefined;
    groupQuery.page = 1;
    void loadGroups();
  }, 350);
}

async function loadGroups(page?: number): Promise<void> {
  if (!selectedKey.value) return;
  if (groupSearchTimer !== undefined) {
    window.clearTimeout(groupSearchTimer);
    groupSearchTimer = undefined;
  }
  if (page) groupQuery.page = page;
  const requestSeq = ++groupRequestSeq;
  groupsLoading.value = true;
  try {
    const data = await adminApi.groups(selectedKey.value, { ...groupQuery });
    if (requestSeq !== groupRequestSeq) return;
    groups.value = data.items || [];
    groupPage.total = data.total || 0;
    if (!groupQuery.keyword?.trim() && !groupQuery.state && !groupQuery.topic?.trim()) {
      groupBadgeTotal.value = groupPage.total;
    }
  } finally {
    if (requestSeq === groupRequestSeq) groupsLoading.value = false;
  }
}
function onGroupSizeChange(size: number): void {
  groupQuery.pageSize = size;
  void loadGroups(1);
}

async function openTopic(name: string): Promise<void> {
  if (!selectedKey.value) return;
  topicDrawer.value = true;
  detailLoading.value = true;
  topicDetail.value = null;
  try {
    topicDetail.value = await adminApi.topicDetail(selectedKey.value, name);
  } finally {
    detailLoading.value = false;
  }
}

async function openGroup(name: string): Promise<void> {
  if (!selectedKey.value) return;
  groupDrawer.value = true;
  detailLoading.value = true;
  groupDetail.value = null;
  try {
    groupDetail.value = await adminApi.groupDetail(selectedKey.value, name);
  } finally {
    detailLoading.value = false;
  }
}

async function loadLag(): Promise<void> {
  if (!selectedKey.value) return;
  const requestSeq = ++lagRequestSeq;
  lagLoading.value = true;
  try {
    const topic = String(lagTopic.value ?? '').trim();
    const group = String(lagGroup.value ?? '').trim();
    const data = await adminApi.consumptionLatest(selectedKey.value, { topic, group });
    if (requestSeq !== lagRequestSeq) return;
    latest.value = data;
    lagLoaded.value = true;
    if (topic && group) {
      await loadTrend();
    } else {
      trend.value = null;
    }
  } finally {
    if (requestSeq === lagRequestSeq) {
      lagLoading.value = false;
    }
  }
}

async function loadTrend(): Promise<void> {
  if (!selectedKey.value || !canShowTrend.value) {
    trendRequestSeq++;
    trendInFlight = null;
    trendInFlightKey = '';
    trend.value = null;
    return;
  }
  const topic = String(lagTopic.value ?? '').trim();
  const params = {
    group: String(lagGroup.value ?? '').trim(),
    topN: topN.value,
    showAll: showAll.value,
  };
  const requestKey = JSON.stringify([selectedKey.value, topic, params]);
  // 查询按钮和 TopN change 可能在同一次回车中触发相同请求；复用进行中的 Promise，避免重复打接口。
  if (trendInFlight && trendInFlightKey === requestKey) {
    return trendInFlight;
  }
  const requestSeq = ++trendRequestSeq;
  const task = (async (): Promise<void> => {
    const data = await adminApi.trend(selectedKey.value as string, topic, params);
    if (requestSeq === trendRequestSeq) {
      trend.value = data;
    }
  })();
  trendInFlightKey = requestKey;
  trendInFlight = task;
  try {
    await task;
  } finally {
    if (trendInFlight === task) {
      trendInFlight = null;
      trendInFlightKey = '';
    }
  }
}

function scheduleLagReload(): void {
  // Element Plus 清除按钮可能在同一次操作中连续触发 change/clear；合并到同一微任务，避免重复请求。
  if (lagReloadQueued) return;
  lagReloadQueued = true;
  queueMicrotask(() => {
    lagReloadQueued = false;
    void loadLag();
  });
}

function onTopicFilterChange(): void {
  const topic = String(lagTopic.value ?? '').trim();
  const group = String(lagGroup.value ?? '').trim();
  if (topic && group && lagPairs.value.length
    && !lagPairs.value.some(pair => pair.topic === topic && pair.group === group)) {
    lagGroup.value = '';
  }
  scheduleLagReload();
}

function queueTopNReload(): void {
  if (topNReloadQueued) return;
  topNReloadQueued = true;
  queueMicrotask(() => {
    topNReloadQueued = false;
    if (canShowTrend.value && !showAll.value) void loadTrend();
  });
}

function onShowAllChange(): void {
  if (topNSearchTimer !== undefined) {
    window.clearTimeout(topNSearchTimer);
    topNSearchTimer = undefined;
  }
  if (canShowTrend.value) {
    void loadTrend();
  }
}

function scheduleTopNChange(): void {
  // 数字按钮会在 change 后再派发一次 input；该 input 不应再启动防抖请求。
  if (suppressTopNInput) return;
  if (!canShowTrend.value || showAll.value) return;
  if (topNSearchTimer !== undefined) window.clearTimeout(topNSearchTimer);
  topNSearchTimer = window.setTimeout(() => {
    topNSearchTimer = undefined;
    queueTopNReload();
  }, 400);
}

function onTopNChange(): void {
  if (topNSearchTimer !== undefined) {
    window.clearTimeout(topNSearchTimer);
    topNSearchTimer = undefined;
  }
  suppressTopNInput = true;
  queueMicrotask(() => {
    suppressTopNInput = false;
  });
  queueTopNReload();
}

function openCreate(): void {
  editingKey.value = '';
  Object.assign(form, emptyForm());
  clusterDialog.value = true;
}

function openEdit(): void {
  if (!current.value) return;
  editingKey.value = current.value.key;
  const protocol = parseProtocol(current.value.security);
  Object.assign(form, emptyForm(), {
    key: current.value.key,
    name: current.value.name || '',
    env: current.value.env || '',
    bootstrap: current.value.bootstrap || '',
    securityProtocol: protocol.protocol,
    mechanism: protocol.mechanism,
    username: '',
    password: '******',
    truststore: '',
    truststorePassword: '******',
    timeoutMs: 12000,
  });
  clusterDialog.value = true;
}

function parseProtocol(security?: string): { protocol: string; mechanism: string } {
  const raw = security || 'PLAINTEXT';
  const [protocol, mechanism] = raw.split('·').map(s => s.trim());
  return { protocol: protocol || 'PLAINTEXT', mechanism: mechanism || 'PLAIN' };
}

function buildBody(): ClusterForm {
  const mechanism = form.securityProtocol?.startsWith('SASL') ? form.mechanism : '';
  return {
    ...form,
    security: mechanism ? `${form.securityProtocol} · ${mechanism}` : form.securityProtocol,
  };
}

async function testForm(): Promise<void> {
  if (!form.bootstrap) {
    ElMessage.warning('请先填写 Bootstrap');
    return;
  }
  testing.value = true;
  try {
    const r = await adminApi.testCluster(buildBody());
    ElMessage.success(r.message || '连接成功');
    if (r.warning) ElMessageBox.alert(r.warning, '广播地址提示', { type: 'warning' });
  } finally {
    testing.value = false;
  }
}

async function saveCluster(): Promise<void> {
  if (!form.key || !form.bootstrap) {
    ElMessage.warning('集群标识和 Bootstrap 不能为空');
    return;
  }
  saving.value = true;
  try {
    if (editingKey.value) {
      await adminApi.updateCluster(editingKey.value, buildBody());
      ElMessage.success('集群已更新');
    } else {
      await adminApi.createCluster(buildBody());
      ElMessage.success('集群已新增');
    }
    clusterDialog.value = false;
    await loadClusters(false);
    if (!editingKey.value) selectedKey.value = form.key!;
    await onClusterChange();
  } finally {
    saving.value = false;
  }
}

async function removeCluster(): Promise<void> {
  if (!selectedKey.value) return;
  const key = selectedKey.value;
  await adminApi.deleteCluster(key);
  ElMessage.success('集群已删除');
  selectedKey.value = '';
  snapshot.value = null;
  await loadClusters(true);
}

watch(tab, value => {
  if (value === 'lag' && selectedKey.value && !lagLoaded.value && !lagLoading.value) {
    void loadLag();
  }
});

onMounted(() => {
  syncTimer = window.setInterval(() => {
    nowTick.value = Date.now();
  }, 10_000);
  void loadClusters(true);
});

onUnmounted(() => {
  if (syncTimer) {
    window.clearInterval(syncTimer);
  }
  if (topicSearchTimer !== undefined) window.clearTimeout(topicSearchTimer);
  if (groupSearchTimer !== undefined) window.clearTimeout(groupSearchTimer);
  if (topNSearchTimer !== undefined) window.clearTimeout(topNSearchTimer);
});
</script>

<style scoped>
.km-admin { padding: 4px 2px 24px; }
.km-card { margin-bottom: 14px; border-color: var(--jb-line, rgba(128,140,160,.2)); background: var(--jb-panel, rgba(255,255,255,.02)); }
.km-card :deep(.el-card__header) { padding: 12px 16px; }
.km-card :deep(.el-card__body) { padding: 14px 16px 16px; }
.km-admin-head { display: flex; align-items: flex-start; justify-content: space-between; gap: 16px; flex-wrap: wrap; }
.km-admin-title { display: flex; align-items: flex-start; gap: 12px; min-width: 0; }
.km-cluster-logo {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  flex: none;
  width: 42px;
  height: 42px;
  border-radius: 12px;
  background: var(--jb-gradient, linear-gradient(135deg, #6a49f5, #8b5cf6));
  color: #fff;
  font-size: 18px;
  font-weight: 700;
  box-shadow: 0 8px 22px rgba(106, 73, 245, .28);
}
.km-admin-title-text { min-width: 0; }
.km-admin-name-line { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
.km-admin-name {
  font-family: var(--jb-mono, ui-monospace, SFMono-Regular, Menlo, Consolas, monospace);
  font-size: 16.5px;
  font-weight: 700;
  color: var(--jb-text, #e8ecf3);
}
.km-env-tag { --el-tag-border-color: rgba(52, 199, 89, 0.34); }
@supports (border-color: color-mix(in srgb, red 34%, transparent)) {
  .km-env-tag { --el-tag-border-color: color-mix(in srgb, var(--el-color-success) 34%, transparent); }
}
.km-state {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  color: var(--jb-ok, #34c759);
  font-size: 11.5px;
  white-space: nowrap;
}
.km-state::before { width: 6px; height: 6px; border-radius: 50%; background: currentColor; content: ''; }
.km-state.is-warn { color: var(--jb-warn, #e6a23c); }
.km-state.is-danger { color: var(--jb-danger, #f56c6c); }
.km-state.is-off { color: var(--jb-text-3, #8a93a6); }
.km-admin-sub {
  max-width: 680px;
  margin-top: 4px;
  overflow: hidden;
  color: var(--jb-text-3, #8a93a6);
  font-family: var(--jb-mono, ui-monospace, SFMono-Regular, Menlo, Consolas, monospace);
  font-size: 10.8px;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.km-admin-switch { width: 340px; max-width: 72vw; margin-top: 9px; }
.km-option { display: flex; justify-content: space-between; gap: 12px; }
.km-option em { color: var(--jb-text-3, #8a93a6); font-style: normal; font-size: 11px; }
.km-admin-actions { display: flex; align-items: center; justify-content: flex-end; gap: 8px; flex-wrap: wrap; }
.km-sync-text { color: var(--jb-text-3, #8a93a6); font-size: 12px; white-space: nowrap; }
.km-count-pill {
  display: inline-flex;
  align-items: center;
  height: 18px;
  min-width: 22px;
  justify-content: center;
  padding: 0 7px;
  border: 1px solid rgba(34, 184, 132, 0.24);
  border-radius: 999px;
  background: rgba(34, 184, 132, 0.13);
  color: #4fd3a5 !important;
  font-family: var(--jb-mono, ui-monospace, SFMono-Regular, Menlo, Consolas, monospace);
  font-size: 11px;
  font-weight: 600;
  line-height: 1;
}
@supports (border-color: color-mix(in srgb, red 24%, transparent)) {
  .km-count-pill {
    border-color: color-mix(in srgb, var(--el-color-primary, #22b884) 24%, transparent);
    background: color-mix(in srgb, var(--el-color-primary, #22b884) 13%, transparent);
    color: color-mix(
      in srgb,
      var(--el-color-primary, #22b884) 78%,
      var(--el-text-color-primary, #1f2937)
    ) !important;
  }
}
:deep(.el-tabs__item) .km-count-pill { margin-left: 2px; }
.km-warn { margin: 12px 0; }
.km-kpi-grid { display: grid; grid-template-columns: repeat(8, minmax(90px, 1fr)); gap: 10px; margin-top: 14px; }
.km-kpi { padding: 10px 12px; border: 1px solid var(--jb-line-soft, rgba(128,140,160,.14)); border-radius: 10px; background: var(--jb-fill, rgba(128,140,160,.08)); }
.km-kpi span { display: block; color: var(--jb-text-3, #8a93a6); font-size: 11px; margin-bottom: 5px; }
.km-kpi b { font-size: 18px; color: var(--jb-text, #e8ecf3); }
.km-kpi.danger b, .km-danger { color: #f56c6c; }
.km-text-value { font-size: 13px !important; word-break: break-all; }
.km-meta-line { display: flex; gap: 18px; flex-wrap: wrap; margin-top: 12px; color: var(--jb-text-3, #8a93a6); font-size: 11.5px; }
.km-filter-bar { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; margin-bottom: 12px; }
.km-search { width: 240px; }
.km-state-select { width: 170px; }
.km-table { width: 100%; }
.km-mini-tag { margin-left: 6px; }
.km-warn-text { color: #e6a23c; font-size: 11.5px; }
.km-pager { display: flex; justify-content: flex-end; margin-top: 12px; }
.km-lag-bar .km-lag-topic { width: 260px; }
.km-lag-bar .km-lag-group { width: 240px; }
.km-lag-summary { display: flex; gap: 20px; flex-wrap: wrap; margin: 4px 0 12px; color: var(--jb-text-2, #c2c9d6); font-size: 12px; }
.km-lag-tip { margin-top: 8px; color: var(--jb-warn, #e6a23c); font-size: 12px; }
.km-form .km-full { width: 100%; }
.km-drawer-body { min-width: 0; padding: 0 18px 24px; }
.km-group-table { width: 100%; }
.km-group-table :deep(.el-table__cell) { padding: 7px 0; }
.km-text-muted { color: var(--jb-text-3, #8a93a6); font-size: 11.5px; }
.km-detail-grid { display: grid; grid-template-columns: repeat(3, 1fr); gap: 10px; margin-bottom: 18px; }
.km-detail-grid div { padding: 10px; border-radius: 8px; background: var(--jb-fill, rgba(128,140,160,.08)); }
.km-detail-grid span { display: block; color: var(--jb-text-3, #8a93a6); font-size: 11px; margin-bottom: 4px; }
.km-drawer-body h4 { margin: 18px 0 8px; font-size: 13px; }
.km-tags { display: flex; flex-wrap: wrap; gap: 6px; }
.km-assign { display: flex; flex-direction: column; gap: 2px; font-size: 11.5px; line-height: 1.55; }
.km-assign + .km-assign { margin-top: 6px; }
.km-assign b { font-weight: 600; word-break: break-all; }
.km-assign span { color: var(--jb-text-3, #8a93a6); word-break: break-all; }
.km-mono { font-family: var(--jb-mono, ui-monospace, SFMono-Regular, Menlo, Consolas, monospace); }
.km-overview { display: flex; flex-direction: column; gap: 14px; }
.km-overview .km-kpi-grid { margin-top: 0; }
.km-panel {
  padding: 14px 16px;
  border: 1px solid var(--jb-line-soft, rgba(128, 140, 160, .14));
  border-radius: 12px;
  background: var(--jb-panel, rgba(255, 255, 255, .02));
}
.km-panel-head { display: flex; align-items: flex-start; justify-content: space-between; gap: 12px; margin-bottom: 12px; }
.km-panel-head h3 { margin: 0; font-size: 14px; color: var(--jb-text, #e8ecf3); }
.km-panel-head p { margin: 4px 0 0; color: var(--jb-text-3, #8a93a6); font-size: 11.5px; }
.km-overview-grid { display: grid; grid-template-columns: minmax(0, 1.15fr) minmax(0, 1fr); gap: 14px; }
.km-kv { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 0 18px; margin: 0; }
.km-kv div { display: flex; align-items: flex-start; justify-content: space-between; gap: 12px; padding: 9px 0; border-bottom: 1px dashed var(--jb-line-soft, rgba(128, 140, 160, .14)); }
.km-kv div:last-child { border-bottom: 0; }
.km-kv .km-kv-wide { grid-column: 1 / -1; }
.km-kv dt { flex: none; color: var(--jb-text-3, #8a93a6); font-size: 12px; }
.km-kv dd { min-width: 0; margin: 0; text-align: right; font-size: 12.5px; word-break: break-all; }
.km-health-list { display: flex; flex-direction: column; }
.km-health-row { display: flex; align-items: center; justify-content: space-between; gap: 12px; padding: 10px 0; border-bottom: 1px dashed var(--jb-line-soft, rgba(128, 140, 160, .14)); font-size: 12.5px; }
.km-health-row:last-child { border-bottom: 0; }
.km-health-row span { color: var(--jb-text-3, #8a93a6); }
.km-health-row b { text-align: right; }
.km-health-row .ok { color: var(--jb-ok, #34c759); }
.km-health-row .warn { color: var(--jb-warn, #e6a23c); }
.km-health-row .danger { color: var(--jb-danger, #f56c6c); }
.km-health-row .neutral { color: var(--jb-text-2, #c2c9d6); font-weight: 500; }
@media (max-width: 1280px) { .km-kpi-grid { grid-template-columns: repeat(4, 1fr); } }
@media (max-width: 1100px) { .km-overview-grid { grid-template-columns: 1fr; } }
</style>
