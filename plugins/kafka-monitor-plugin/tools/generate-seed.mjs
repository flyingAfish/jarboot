import fs from 'node:fs';
import path from 'node:path';
import vm from 'node:vm';
import { fileURLToPath } from 'node:url';

const here = path.dirname(fileURLToPath(import.meta.url));
const pluginRoot = path.resolve(here, '..');
const mockFile = path.join(pluginRoot, 'src/main/resources/page/data/mock-data.js');
const outFile = path.join(pluginRoot, 'src/main/resources/db/seed-mock.sql');

const sandbox = { window: {} };
vm.runInNewContext(fs.readFileSync(mockFile, 'utf8'), sandbox, { filename: mockFile });
const DATA = sandbox.window.KAFKA_MOCK_DATA;

const SEED_DATE = process.env.SEED_DATE || '2026-12-07';
const dayStart = new Date(`${SEED_DATE}T00:00:00+08:00`).getTime();
const DAY_END = DATA.dayEnd;
const NOW = dayStart + DAY_END * 60000;
const TOPIC_NAME_POOL = DATA.topicNamePool;
const GROUP_NAME_POOL = DATA.groupNamePool;

function sqlString(value) {
  if (value === null || value === undefined) return 'NULL';
  return `'${String(value).replace(/\\/g, '\\\\').replace(/'/g, "''")}'`;
}
function sqlNumber(value) {
  if (value === null || value === undefined || Number.isNaN(Number(value))) return 'NULL';
  return String(Math.round(Number(value)));
}
function sqlDecimal(value, digits = 6) {
  return Number(value).toFixed(digits);
}
function chunks(list, size) {
  const result = [];
  for (let i = 0; i < list.length; i += size) result.push(list.slice(i, i + size));
  return result;
}
function insertSql(table, columns, rows, { ignore = true, batchSize = 500 } = {}) {
  if (!rows.length) return '';
  const verb = ignore ? 'INSERT IGNORE' : 'REPLACE';
  return chunks(rows, batchSize).map((part) => {
    const values = part.map((row) => `(${row.join(',')})`).join(',\n');
    return `${verb} INTO ${table} (${columns.join(', ')}) VALUES\n${values};`;
  }).join('\n');
}
function expandTopics(cluster) {
  if (cluster._allTopics) return cluster._allTopics;
  const list = cluster.topics.slice();
  const usedPartitions = list.reduce((sum, topic) => sum + topic.partitions, 0);
  const remaining = Math.max(0, cluster.topicTotal - list.length);
  const budget = Math.max(0, cluster.partitionTotal - usedPartitions);
  const base = remaining ? Math.floor(budget / remaining) : 0;
  const extra = remaining ? budget - base * remaining : 0;
  const retentions = ['1 天', '3 天', '7 天', '7 天', '30 天', '90 天'];
  for (let i = 0; i < remaining; i++) {
    const partitions = base + (i < extra ? 1 : 0);
    list.push({
      name: TOPIC_NAME_POOL[i % TOPIC_NAME_POOL.length] + '-' + ('00' + (i + 1)).slice(-3),
      partitions,
      rf: cluster.rf,
      retention: retentions[i % retentions.length],
      size: (partitions * 0.34 + (i % 7) * 0.21 + 0.4).toFixed(1) + ' GB',
      policy: i % 9 === 4 ? 'compact' : 'delete'
    });
  }
  cluster._allTopics = list;
  return list;
}
function expandGroups(cluster) {
  if (cluster._allGroups) return cluster._allGroups;
  const list = cluster.groups.slice();
  const remaining = Math.max(0, cluster.groupTotal - list.length);
  const topics = expandTopics(cluster).filter((topic) => !topic.internal);
  const memberCycle = [2, 4, 6, 3, 8, 1];
  for (let i = 0; i < remaining; i++) {
    const empty = i % 11 === 10;
    const first = topics[(i * 3 + 4) % topics.length];
    const second = topics[(i * 5 + 7) % topics.length];
    list.push({
      name: GROUP_NAME_POOL[i % GROUP_NAME_POOL.length] + '-' + ('0' + (i + 2)).slice(-2),
      state: empty ? 'Empty' : 'Stable',
      members: empty ? 0 : memberCycle[i % memberCycle.length],
      topics: empty ? '—' : (i % 4 === 0 ? first.name + ', ' + second.name : first.name),
      lag: empty ? 0 : (i % 9) * 137 + (i % 4) * 260 + 40,
      coordinator: 1 + (i % cluster.brokers.length)
    });
  }
  cluster._allGroups = list;
  return list;
}
function topicList(group) {
  if (!group.topics || group.topics === '—') return [];
  return group.topics.split(',').map((item) => item.trim()).filter(Boolean);
}
function baseMinute(minute) {
  if (minute < 0) return 0;
  return 1380 + 380 * Math.sin(minute / 97 + 0.6) + 160 * Math.sin(minute / 19 + 1.1)
    + 70 * Math.sin(minute / 5.3 + 2.0);
}
function retentionMs(text) {
  if (!text) return 604800000;
  if (text.includes('90')) return 90 * 86400000;
  if (text.includes('30')) return 30 * 86400000;
  if (text.includes('7')) return 7 * 86400000;
  if (text.includes('3')) return 3 * 86400000;
  return 86400000;
}
function partitionRows(cluster, topic) {
  const rows = [];
  for (let p = 0; p < topic.partitions; p++) {
    const brokerIds = cluster.brokers.map((broker) => broker.id);
    const count = Math.min(cluster.brokers.length, topic.rf || cluster.rf);
    const replicas = [];
    for (let k = 0; k < count; k++) {
      replicas.push(brokerIds[(p + k) % brokerIds.length]);
    }
    const unhealthy = topic.status === '副本不足';
    const isr = unhealthy ? replicas.slice(0, Math.max(0, replicas.length - 1)) : replicas;
    rows.push({
      partition: p,
      leader: brokerIds[p % brokerIds.length],
      replicas,
      isr,
      begin: 0,
      end: 1280000 + (p * 173) % 24000 + (topic.partitions || 0) * 37
    });
  }
  return rows;
}

const sql = [];
sql.push('-- Generated from page/data/mock-data.js. Do not edit by hand.');
sql.push(`-- seed date: ${SEED_DATE}, dayEnd: ${DAY_END}`);
sql.push('SET NAMES utf8mb4;');

// 1. monitor topics / nodes / split / lookups
sql.push(insertSql('kafka_monitor_topic', ['topic_key', 'parts', 'share', 'fail_day', 'seed', 'sort_no'],
  DATA.topics.map((topic, i) => [sqlString(topic.key), sqlNumber(topic.parts), sqlDecimal(topic.share), sqlNumber(topic.failDay), sqlDecimal(topic.seed, 3), i]), { ignore: false }));
sql.push(insertSql('kafka_monitor_node', ['node_id', 'label', 'long_label', 'host', 'produce_ratio', 'sort_no'],
  Object.entries(DATA.nodes).map(([id, node], i) => [
    sqlString(id), sqlString(node.label), sqlString(node.long), sqlString(node.host || null), sqlDecimal(node.produce || 1, 4), i
  ]), { ignore: false }));
const splitRows = [];
Object.entries(DATA.nodeSplit).forEach(([topic, weights]) => {
  splitRows.push([sqlString(topic), sqlString('node-1'), sqlNumber(weights[0])]);
  splitRows.push([sqlString(topic), sqlString('node-2'), sqlNumber(weights[1])]);
});
sql.push(insertSql('kafka_monitor_topic_node', ['topic_key', 'node_id', 'weight'], splitRows, { ignore: false }));
const lookupRows = [];
DATA.topicNamePool.forEach((item, i) => lookupRows.push([sqlString('topic'), sqlString(item), i]));
DATA.groupNamePool.forEach((item, i) => lookupRows.push([sqlString('group'), sqlString(item), i]));
DATA.lagColors.forEach((item, i) => lookupRows.push([sqlString('lagColor'), sqlString(item), i]));
sql.push(insertSql('kafka_lookup_item', ['list_type', 'item_value', 'sort_no'], lookupRows, { ignore: false }));

// 2. clusters / brokers / topic metadata / partitions / configs
const clusterRows = [];
const brokerRows = [];
const topicMetaRows = [];
const topicConfigRows = [];
const partitionRowsAll = [];
const groupRows = [];
const subscriptionRows = [];
const memberRows = [];
const assignmentRows = [];
const lagRows = [];
const topicByCluster = new Map();

DATA.clusters.forEach((cluster, clusterIndex) => {
  clusterRows.push([
    sqlString(cluster.key), sqlString(cluster.name), sqlString(cluster.env), sqlString(cluster.status),
    sqlString(cluster.bootstrap), sqlString(cluster.version), sqlString(cluster.clusterId),
    sqlNumber(cluster.controller), sqlString(cluster.security.split(' · ')[0]), sqlString(cluster.security),
    sqlNumber(cluster.rf), sqlNumber(cluster.topicTotal), sqlNumber(cluster.partitionTotal),
    sqlNumber(cluster.groupTotal), sqlNumber(cluster.urp), sqlNumber(cluster.offline), sqlNumber(cluster.disk),
    clusterIndex, NOW, NOW
  ]);
  cluster.brokers.forEach((broker) => {
    brokerRows.push([
      sqlString(cluster.key), sqlNumber(broker.id), sqlString(broker.host), 9092, sqlString(broker.rack),
      sqlNumber(broker.leaders), sqlNumber(broker.replicas), sqlString(cluster.status === '告警' ? 'UP' : 'UP')
    ]);
  });

  const topics = expandTopics(cluster);
  topicByCluster.set(cluster.key, new Map(topics.map((topic) => [topic.name, topic])));
  topics.forEach((topic, topicIndex) => {
    topicMetaRows.push([
      sqlString(cluster.key), sqlString(topic.name), sqlNumber(topic.partitions), sqlNumber(topic.rf || cluster.rf),
      sqlString(topic.retention), sqlString(topic.size), sqlString(topic.policy), topic.internal ? 1 : 0,
      topic.status === '副本不足' ? 1 : 0, 0, sqlString(topic.status || null), topicIndex
    ]);
    const configs = [
      ['retention.ms', String(retentionMs(topic.retention)), 'DYNAMIC'],
      ['cleanup.policy', topic.policy || 'delete', 'DYNAMIC'],
      ['min.insync.replicas', '2', 'STATIC'],
      ['max.message.bytes', '1048576', 'DEFAULT'],
      ['segment.bytes', '1073741824', 'DEFAULT']
    ];
    configs.forEach(([key, value, source]) => topicConfigRows.push([
      sqlString(cluster.key), sqlString(topic.name), sqlString(key), sqlString(value), sqlString(source)
    ]));
    partitionRows(cluster, topic).forEach((partition) => {
      partitionRowsAll.push([
        sqlString(cluster.key), sqlString(topic.name), sqlNumber(partition.partition), sqlNumber(partition.leader),
        sqlString(partition.replicas.join(',')), sqlString(partition.isr.join(',')),
        sqlNumber(partition.begin), sqlNumber(partition.end)
      ]);
    });
  });

  const groups = expandGroups(cluster);
  groups.forEach((group, groupIndex) => {
    const topicsForGroup = topicList(group);
    const allPartitions = [];
    topicsForGroup.forEach((topicName) => {
      const meta = topicByCluster.get(cluster.key).get(topicName);
      if (!meta) return;
      for (let p = 0; p < meta.partitions; p++) allPartitions.push({ topic: topicName, partition: p });
      subscriptionRows.push([
        sqlString(cluster.key), sqlString(group.name), sqlString(topicName), sqlNumber(meta.partitions)
      ]);
    });

    // risk-engine / risk-alert 的分区 Lag 与页面原型保持一致，其余组按组总 Lag 均摊
    let lags;
    if (cluster.key === 'prod-east' && group.name === 'risk-engine' && topicsForGroup.includes('risk-alert')) {
      lags = [2120, 1297, 2274, 3251, 4228, 7005];
    } else if (allPartitions.length) {
      const total = Math.max(0, group.lag || 0);
      const base = Math.floor(total / allPartitions.length);
      const remainder = total - base * allPartitions.length;
      lags = allPartitions.map((_, i) => base + (i < remainder ? 1 : 0));
    } else {
      lags = [];
    }
    const totalLag = lags.reduce((sum, value) => sum + value, 0);
    groupRows.push([
      sqlString(cluster.key), sqlString(group.name), sqlString(group.state), sqlNumber(group.members),
      sqlString(group.topics), sqlNumber(totalLag), sqlNumber(group.coordinator), groupIndex
    ]);

    const memberCount = Math.max(0, group.members || 0);
    const memberIds = [];
    for (let m = 0; m < memberCount; m++) {
      const memberId = `${group.name}-${m}`;
      memberIds.push(memberId);
      memberRows.push([
        sqlString(cluster.key), sqlString(group.name), sqlString(memberId), sqlString(`client-${1000 + groupIndex * 13 + m}`),
        sqlString(`10.20.8.${41 + m}`), sqlString('')
      ]);
    }
    if (memberCount) {
      allPartitions.forEach((item, index) => {
        const memberId = memberIds[index % memberCount];
        assignmentRows.push([
          sqlString(cluster.key), sqlString(group.name), sqlString(memberId), sqlString(item.topic), sqlNumber(item.partition)
        ]);
      });
    }

    allPartitions.forEach((item, index) => {
      const meta = topicByCluster.get(cluster.key).get(item.topic);
      const partitionMeta = meta ? partitionRows(cluster, meta)[item.partition] : null;
      const logEnd = partitionMeta ? partitionMeta.end : 1280000 + item.partition * 173;
      const lag = lags[index] || 0;
      const committed = Math.max(0, logEnd - lag);
      lagRows.push([
        sqlString(cluster.key), sqlString(group.name), sqlString(item.topic), sqlNumber(item.partition),
        NOW, sqlNumber(logEnd), sqlNumber(committed), sqlNumber(lag), NOW
      ]);

      const history = (cluster.key === 'prod-east' && group.name === 'risk-engine' && item.topic === 'risk-alert')
        || (cluster.key === 'prod-east' && group.name === 'order-service' && item.topic === 'order-events');
      if (history) {
        const minutes = item.topic === 'risk-alert' ? DAY_END : 180;
        const start = DAY_END - minutes;
        for (let minute = start; minute < DAY_END; minute++) {
          const progress = minutes <= 1 ? 1 : (minute - start) / (minutes - 1);
          const wave = Math.sin((minute + item.partition * 7) / 11) * Math.max(1, lag) * 0.08;
          const pointLag = Math.max(0, Math.round(lag * (0.64 + 0.36 * progress) + wave));
          const pointTime = dayStart + minute * 60000;
          lagRows.push([
            sqlString(cluster.key), sqlString(group.name), sqlString(item.topic), sqlNumber(item.partition),
            pointTime, sqlNumber(logEnd), sqlNumber(Math.max(0, logEnd - pointLag)), sqlNumber(pointLag), pointTime
          ]);
        }
      }
    });

    // 成员分配摘要（列表页不展示，抽屉可读）
    if (memberCount) {
      // 交给上面的 assignment 表，summary 稍后按 member 聚合即可；这里保留空串。
    }
  });
});

sql.push(insertSql('kafka_cluster', ['cluster_key', 'name', 'env', 'status', 'bootstrap_servers', 'kafka_version',
  'kafka_cluster_id', 'controller_id', 'security_protocol', 'security_detail', 'default_rf', 'topic_total',
  'partition_total', 'group_total', 'under_replicated', 'offline_partitions', 'disk_percent', 'sort_no', 'created_at', 'updated_at'],
clusterRows, { ignore: false }));
sql.push(insertSql('kafka_cluster_broker', ['cluster_key', 'broker_id', 'host', 'port', 'rack', 'leader_count', 'replica_count', 'status'],
  brokerRows, { ignore: false }));
sql.push(insertSql('kafka_topic_meta', ['cluster_key', 'topic_name', 'partitions', 'replication_factor', 'retention_text',
  'size_text', 'cleanup_policy', 'internal', 'under_replicated', 'offline_partitions', 'status_text', 'sort_no'],
topicMetaRows, { ignore: false }));
sql.push(insertSql('kafka_topic_config', ['cluster_key', 'topic_name', 'config_key', 'config_value', 'config_source'],
  topicConfigRows, { ignore: false }));
sql.push(insertSql('kafka_topic_partition', ['cluster_key', 'topic_name', 'partition_no', 'leader_id', 'replicas', 'isr', 'begin_offset', 'end_offset'],
  partitionRowsAll, { ignore: false }));
sql.push(insertSql('kafka_consumer_group', ['cluster_key', 'group_id', 'state', 'member_count', 'topics_text', 'total_lag', 'coordinator_id', 'sort_no'],
  groupRows, { ignore: false }));
sql.push(insertSql('kafka_group_subscription', ['cluster_key', 'group_id', 'topic_name', 'partition_count'],
  subscriptionRows, { ignore: false }));
sql.push(insertSql('kafka_group_member', ['cluster_key', 'group_id', 'member_id', 'client_id', 'host', 'assignment_summary'],
  memberRows, { ignore: false }));
sql.push(insertSql('kafka_group_assignment', ['cluster_key', 'group_id', 'member_id', 'topic_name', 'partition_no'],
  assignmentRows, { ignore: false }));
sql.push(insertSql('kafka_partition_lag', ['cluster_id', 'group_id', 'topic', 'partition_no', 'collect_time',
  'log_end_offset', 'committed_offset', 'lag', 'collected_at'], lagRows, { batchSize: 800 }));

// 3. minute metrics / counter state
const minuteRows = [];
const counterRows = [];
const nodeWeights = DATA.nodes;
const nodeIds = Object.keys(DATA.nodes).filter((id) => id !== 'all');
const failuresByTopic = new Map();
DATA.topics.forEach((topic) => {
  const list = [];
  const count = Math.max(0, topic.failDay || 0);
  for (let i = 0; i < count; i++) {
    const minute = Math.floor(((i + 0.5) * DAY_END) / count);
    list.push({ minute, nodeIndex: i < Math.round(count * 0.75) ? 0 : 1 });
  }
  failuresByTopic.set(topic.key, list);
});

DATA.topics.forEach((topic) => {
  const split = DATA.nodeSplit[topic.key] || [1, 1];
  const totalSplit = split[0] + split[1];
  nodeIds.forEach((nodeId, nodeIndex) => {
    const node = nodeWeights[nodeId];
    let producedTotal = 0;
    let consumedTotal = 0;
    let failedTotal = 0;
    for (let minute = 0; minute < DAY_END; minute++) {
      const share = topic.share;
      const produced = Math.round(Math.max(0, Math.round(baseMinute(minute) * share)) * (node.produce || 1));
      const consumed = Math.round(Math.max(0, Math.round(baseMinute(minute - 1) * share * 0.985)) * (split[nodeIndex] / totalSplit));
      const failed = (failuresByTopic.get(topic.key) || []).some((item) => item.minute === minute && item.nodeIndex === nodeIndex) ? 1 : 0;
      producedTotal += produced;
      consumedTotal += consumed;
      failedTotal += failed;
      minuteRows.push([
        sqlString(nodeId), sqlString(topic.key), dayStart + minute * 60000,
        sqlNumber(produced), sqlNumber(consumed), sqlNumber(failed), 60, NOW
      ]);
    }
    counterRows.push([
      sqlString(nodeId), sqlString(topic.key), sqlString(SEED_DATE), NOW,
      sqlNumber(producedTotal), sqlNumber(consumedTotal), sqlNumber(failedTotal), NOW
    ]);
  });
});
sql.push(insertSql('kafka_topic_minute', ['node_id', 'topic', 'stat_minute', 'produced', 'consumed', 'failed', 'interval_sec', 'updated_at'],
  minuteRows, { batchSize: 800 }));
sql.push(insertSql('kafka_counter_state', ['node_id', 'topic', 'stat_date', 'last_update_ts', 'last_produced', 'last_consumed', 'last_failed', 'updated_at'],
  counterRows, { ignore: false }));

// 4. runtime config / metadata / collect run
const metaRows = [
  [sqlString('seed_date'), sqlString(SEED_DATE), NOW],
  [sqlString('day_end'), sqlString(String(DAY_END)), NOW],
  [sqlString('seed_version'), sqlString('1'), NOW],
  [sqlString('generated_at'), sqlString(new Date(NOW).toISOString()), NOW]
];
sql.push(insertSql('kafka_plugin_meta', ['meta_key', 'meta_value', 'updated_at'], metaRows, { ignore: false }));
const configRows = [
  ['scan_interval_sec', '5'], ['lag_interval_sec', '60'], ['lag_mode', 'PRIMARY_PER_TOPIC'],
  ['monitor_retention_days', '30'], ['lag_retention_days', '7'], ['lag_hour_retention_days', '30']
].map(([key, value]) => [sqlString(key), sqlString(value), NOW]);
sql.push(insertSql('kafka_plugin_config', ['config_key', 'config_value', 'updated_at'], configRows, { ignore: false }));
sql.push(insertSql('kafka_collect_run', ['source_id', 'started_at', 'finished_at', 'files', 'line_count', 'inserted', 'failed', 'error'],
  [[sqlString('seed-mock'), NOW, NOW, 1, minuteRows.length, minuteRows.length, 0, sqlString(null)]], { ignore: false }));

fs.writeFileSync(outFile, sql.filter(Boolean).join('\n'), 'utf8');
console.log(`wrote ${outFile}`);
console.log(`clusters=${clusterRows.length} topics=${topicMetaRows.length} partitions=${partitionRowsAll.length}`);
console.log(`groups=${groupRows.length} assignments=${assignmentRows.length} lagRows=${lagRows.length}`);
console.log(`minutes=${minuteRows.length}`);
