package io.github.majianzheng.jarboot.plugin.kafka.server;


import io.github.majianzheng.jarboot.plugin.kafka.dao.IngestRepository;
import io.github.majianzheng.jarboot.plugin.kafka.model.ingest.FileEntry;
import io.github.majianzheng.jarboot.plugin.kafka.client.file.FileSource;
import io.github.majianzheng.jarboot.plugin.kafka.client.file.LocalFileSource;
import io.github.majianzheng.jarboot.plugin.kafka.client.file.SftpFileSource;
import io.github.majianzheng.jarboot.plugin.kafka.config.PluginConfig;
import io.github.majianzheng.jarboot.plugin.kafka.config.PluginConfigStore;
import io.github.majianzheng.jarboot.plugin.kafka.model.ingest.Snapshot;
import io.github.majianzheng.jarboot.plugin.kafka.model.ingest.TopicSample;
import io.github.majianzheng.jarboot.plugin.kafka.model.source.SourceSyncResultModel;
import io.github.majianzheng.jarboot.plugin.kafka.utils.SnapshotParser;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Pattern;

/**
 * 采集主链路：按目录配置扫描文件、按游标续读、解析快照、把"当天累计差"落到分钟表。
 *
 * <p>与 Lag 采集线程完全独立：这里只碰业务上报文件，不调用 AdminClient。</p>
 */
@Component
public class SourceScanner implements org.springframework.beans.factory.DisposableBean {
    private static final Logger log = LoggerFactory.getLogger(SourceScanner.class);
    private static final int TICK_MS = 2000;
    private static final int MAX_FILES_PER_SCAN = 2000;
    private static final int MAX_CONSECUTIVE_FAILURE = 5;

    private final PluginConfigStore configStore;
    private final IngestRepository repository;
    private final SnapshotParser parser = new SnapshotParser();
    private final Map<String, Runtime> runtimes = new ConcurrentHashMap<>();
    private final Map<String, ReentrantLock> locks = new ConcurrentHashMap<>();
    private volatile boolean running;

   /** 创建 {@link SourceScanner} 实例。 */
    public SourceScanner(PluginConfigStore configStore, IngestRepository repository) {
        this.configStore = configStore;
        this.repository = repository;
    }

    /** 单个目录的运行态，只在内存里保存，页面通过 /stats/sources 读取。 */
    public static class Runtime {
        public volatile String state = "IDLE";
        public volatile long lastScanAt;
        public volatile long lastSuccessAt;
        public volatile int files;
        public volatile String lastFile;
        public volatile long inserted;
        public volatile long failed;
        public volatile int skipped;
        public volatile String error;
        public volatile int consecutiveFailure;
        public volatile long finishedAt;
        public volatile long durationMs;
    }

    /** 启动。 */
    @org.springframework.context.event.EventListener(org.springframework.boot.context.event.ApplicationReadyEvent.class)
    public void start() {
        running = true;
        Thread thread = new Thread(this::loop, "kafka-scan-1");
        thread.setDaemon(true);
        thread.start();
        log.info("[kafka-monitor] 文件扫描线程已启动");
    }

    /** 停止。 */
    public void stop() {
        running = false;
    }

    /** {@inheritDoc} */
    @Override
    public void destroy() {
        stop();
    }

    /** loop。 */
    private void loop() {
        while (running) {
            try {
                Thread.sleep(TICK_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            PluginConfig config;
            try {
                config = configStore.get();
            } catch (Exception e) {
                log.warn("[kafka-monitor] 读取采集配置失败: {}", e.getMessage());
                continue;
            }
            if (!repository.isReady()) {
                // MySQL 未就绪时跳过本轮，避免把连接错误记成目录故障
                continue;
            }
            long now = System.currentTimeMillis();
            for (PluginConfig.Source source : config.effectiveSources()) {
                Runtime runtime = runtimeOf(source.id);
                if ("AUTH_FAILED".equals(runtime.state)) {
                    // 认证失败不自动重试，等用户修好配置后手动同步
                    continue;
                }
                int interval = source.effectiveInterval(config.scanIntervalSec);
                if (now - runtime.lastScanAt < interval * 1000L) {
                    continue;
                }
                try {
                    scan(source);
                } catch (Exception e) {
                    log.warn("[kafka-monitor] 扫描目录 {} 失败: {}", source.name, e.getMessage());
                }
            }
        }
    }

    /** 运行态Of。 */
    public Runtime runtimeOf(String sourceId) {
        return runtimes.computeIfAbsent(sourceId, key -> new Runtime());
    }

    /** 运行态快照。 */
    public Map<String, Runtime> runtimeSnapshot() {
        return new LinkedHashMap<>(runtimes);
    }

    /** 手动同步：忽略间隔限制立即扫一次。 */
    public SourceSyncResultModel syncNow(String sourceId) throws Exception {
        PluginConfig config = configStore.get();
        PluginConfig.Source source = config.findSource(sourceId);
        if (null == source) {
            throw new IllegalArgumentException("目录不存在: " + sourceId);
        }
        Result result = scan(source);
        SourceSyncResultModel summary = new SourceSyncResultModel();
        summary.sourceId = sourceId;
        summary.name = source.name;
        summary.state = result.error != null ? "ERROR" : "ACTIVE";
        summary.files = result.files;
        summary.inserted = result.inserted;
        summary.failed = result.failed;
        summary.error = result.error;
        return summary;
    }

    public static class Result {
        public int files;
        public long inserted;
        public long failed;
        public String error;
    }

    /** 扫描。 */
    public Result scan(PluginConfig.Source source) throws Exception {
        ReentrantLock lock = locks.computeIfAbsent(source.id, key -> new ReentrantLock());
        if (!lock.tryLock()) {
            throw new IllegalStateException("该目录正在扫描中");
        }
        long startedAt = System.currentTimeMillis();
        Result result = new Result();
        Runtime runtime = runtimeOf(source.id);
        runtime.lastScanAt = startedAt;
        runtime.error = null;
        runtime.state = "SCANNING";
        // 运行卡展示“本轮扫描”结果；失败/入库/跳过都按本轮重置，避免历史错误一直挂着
        runtime.failed = 0;
        runtime.inserted = 0;
        runtime.skipped = 0;
        runtime.files = 0;
        try {
            FileSource fileSource = createSource(source, configStore);
            List<FileEntry> entries;
            try {
                entries = fileSource.list();
            } catch (Exception e) {
                runtime.consecutiveFailure++;
                runtime.error = e.getMessage();
                String message = e.getMessage() == null ? "" : e.getMessage();
                if (message.contains("Auth fail") || message.contains("auth")) {
                    runtime.state = "AUTH_FAILED";
                } else {
                    runtime.state = runtime.consecutiveFailure >= MAX_CONSECUTIVE_FAILURE ? "ERROR" : "RETRY";
                }
                repository.recordRun(source.id, startedAt, 0, 0, 0, 0, e.getMessage());
                result.error = e.getMessage();
                return result;
            }
            runtime.consecutiveFailure = 0;
            runtime.files = entries.size();
            result.files = entries.size();
            // 记录目录里仍存在的文件；未出现的游标打上 missing_since，7 天后由清理任务删除
            List<String> presentHashes = new ArrayList<>();
            for (FileEntry entry : entries) {
                presentHashes.add(sha256(entry.path));
            }
            repository.markPresence(source.id, presentHashes);
            int scanned = 0;
            for (FileEntry entry : entries) {
                if (scanned >= MAX_FILES_PER_SCAN) {
                    break;
                }
                scanned++;
                try {
                    result.inserted += scanFile(source, fileSource, entry);
                } catch (Exception e) {
                    result.failed++;
                    runtime.failed++;
                    runtime.error = entry.path + ": " + e.getMessage();
                    log.warn("[kafka-monitor] 处理文件 {} 失败: {}", entry.path, e.getMessage());
                }
                runtime.lastFile = entry.path;
            }
            if (result.inserted > 0 || result.failed > 0 || result.error != null) {
                // 只有真正写入或出错才落运行记录，避免每 5 秒扫描都写一行
                repository.recordRun(source.id, startedAt, scanned, 0, result.inserted, result.failed, result.error);
            }
            runtime.state = "ACTIVE";
            runtime.lastSuccessAt = System.currentTimeMillis();
            return result;
        } finally {
            runtime.finishedAt = System.currentTimeMillis();
            runtime.durationMs = runtime.finishedAt - startedAt;
            if (!"AUTH_FAILED".equals(runtime.state) && !"ERROR".equals(runtime.state) && null == runtime.error) {
                runtime.state = "ACTIVE";
            }
            lock.unlock();
        }
    }

    /** 扫描文件。 */
    private long scanFile(PluginConfig.Source source, FileSource fileSource, FileEntry entry) throws Exception {
        String pathHash = sha256(entry.path);
        IngestRepository.CursorUpdate cursor = repository.loadCursor(source.id, pathHash);
        long offset = 0;
        String fingerprint = fingerprint(fileSource, entry.path);
        if (null != cursor) {
            offset = cursor.offset;
            // 文件被原地覆盖或截断：从头重读，重复数据靠 updateTs 去重
            if (entry.size < offset || (null != cursor.fingerprint && !cursor.fingerprint.equals(fingerprint))) {
                offset = 0;
            } else if (entry.size == offset) {
                runtimeOf(source.id).skipped++;
                return 0;
            }
        }
        SnapshotParser.Result parsed;
        try (InputStream in = fileSource.open(entry.path)) {
            parsed = parser.parse(in, offset, source.format);
        }
        if (offset > 0 && parsed.snapshots.isEmpty() && parsed.samples.isEmpty()) {
            // 整文件 JSON 数组被整体重写时，按字节偏移读到的尾巴不是合法 JSON；
            // 回退为整文件解析，重复数据靠 updateTs 去重，避免新快照被静默丢掉。
            try (InputStream in = fileSource.open(entry.path)) {
                SnapshotParser.Result full = parser.parse(in, 0, source.format);
                if (!full.snapshots.isEmpty() || !full.samples.isEmpty()) {
                    parsed = full;
                    offset = 0;
                    fingerprint = fingerprint(fileSource, entry.path);
                }
            }
        }
        return ingest(source, parsed, entry, pathHash, offset, fingerprint);
    }

    /** ingest 方法。 */
    private long ingest(PluginConfig.Source source, SnapshotParser.Result parsed, FileEntry entry,
                        String pathHash, long offset, String fingerprint) {
        String nodeId = source.nodeId == null || source.nodeId.isBlank() ? source.id : source.nodeId;
        String nodeLabel = source.name;
        String nodeHost = source.isLocal() ? "local" : source.host;
        List<IngestRepository.MinuteRow> rows = new ArrayList<>();
        List<IngestRepository.StateRow> states = new ArrayList<>();
        if (!parsed.samples.isEmpty()) {
            rows.addAll(fromLegacy(parsed.samples, nodeId));
        }
        if (!parsed.snapshots.isEmpty()) {
            Map<String, Map<String, IngestRepository.StateRow>> cache = new LinkedHashMap<>();
            for (Snapshot snapshot : parsed.snapshots) {
                Map<String, IngestRepository.StateRow> stateMap = cache.computeIfAbsent(snapshot.statDate,
                    date -> repository.loadStates(nodeId, date));
                fromSnapshot(source, snapshot, stateMap, nodeId, rows, states);
            }
        }
        IngestRepository.CursorUpdate update = new IngestRepository.CursorUpdate();
        update.sourceId = source.id;
        update.pathHash = pathHash;
        update.filePath = entry.path;
        update.offset = offset + parsed.consumedBytes;
        update.size = entry.size;
        update.mtime = entry.mtime;
        update.fingerprint = fingerprint;
        update.status = "ACTIVE";
        update.lastError = parsed.lastError;
        // 分钟行、计数状态、游标同一事务提交
        repository.apply(nodeId, nodeLabel, nodeHost, rows, states, update);
        Runtime runtime = runtimeOf(source.id);
        runtime.failed += parsed.badLines;
        runtime.inserted += rows.size();
        runtime.error = parsed.badLines > 0 ? "坏行 " + parsed.badLines + " 条" : null;
        if (parsed.snapshots.size() + parsed.samples.size() > 0) {
            runtime.lastSuccessAt = System.currentTimeMillis();
        }
        return rows.size();
    }

    /** 从...转换Legacy。 */
    private List<IngestRepository.MinuteRow> fromLegacy(List<TopicSample> samples, String nodeId) {
        List<IngestRepository.MinuteRow> rows = new ArrayList<>();
        for (TopicSample sample : samples) {
            IngestRepository.MinuteRow row = new IngestRepository.MinuteRow();
            row.nodeId = nodeId;
            row.topic = sample.topic;
            row.minute = sample.minute;
            row.produced = sample.produced;
            row.consumed = sample.consumed;
            row.failed = sample.failed;
            row.intervalSec = sample.intervalSec;
            row.overwrite = true;
            rows.add(row);
        }
        return rows;
    }

    /**
     * 累计转增量（design.md §4）：首次见到 (node, topic, date) 只建基线；
     * cur &lt; last 视为重置，delta 取 cur；updateTs 不大于上次则跳过。
     */
    private void fromSnapshot(PluginConfig.Source source, Snapshot snapshot,
                              Map<String, IngestRepository.StateRow> states,
                              String nodeId, List<IngestRepository.MinuteRow> rows,
                              List<IngestRepository.StateRow> stateOut) {
        boolean deltaMode = "DELTA".equalsIgnoreCase(source.counterMode);
        Map<String, Long> topics = new LinkedHashMap<>();
        topics.putAll(snapshot.produceSuccess);
        for (String topic : snapshot.consumeSuccess.keySet()) {
            topics.putIfAbsent(topic, 0L);
        }
        for (String topic : snapshot.produceFail.keySet()) {
            topics.putIfAbsent(topic, 0L);
        }
        long minute = snapshot.minuteStart();
        for (String topic : topics.keySet()) {
            long produced = snapshot.produceSuccess.getOrDefault(topic, 0L);
            long consumed = snapshot.consumeSuccess.getOrDefault(topic, 0L);
            long failed = snapshot.produceFail.getOrDefault(topic, 0L);
            IngestRepository.StateRow previous = states.get(topic);
            boolean baseline = null == previous;
            boolean stale = !baseline && snapshot.updateTs <= previous.updateTs;
            if (!baseline && !stale) {
                long dp;
                long dc;
                long df;
                if (deltaMode) {
                    dp = produced;
                    dc = consumed;
                    df = failed;
                } else {
                    dp = produced >= previous.produced ? produced - previous.produced : produced;
                    dc = consumed >= previous.consumed ? consumed - previous.consumed : consumed;
                    df = failed >= previous.failed ? failed - previous.failed : failed;
                }
                if (dp > 0 || dc > 0 || df > 0) {
                    IngestRepository.MinuteRow row = new IngestRepository.MinuteRow();
                    row.nodeId = nodeId;
                    row.topic = topic;
                    row.minute = minute;
                    row.produced = Math.max(0, dp);
                    row.consumed = Math.max(0, dc);
                    row.failed = Math.max(0, df);
                    row.intervalSec = 60;
                    rows.add(row);
                }
            }
            if (!stale) {
                IngestRepository.StateRow state = new IngestRepository.StateRow();
                state.nodeId = nodeId;
                state.topic = topic;
                state.date = snapshot.statDate;
                state.updateTs = snapshot.updateTs;
                state.produced = produced;
                state.consumed = consumed;
                state.failed = failed;
                stateOut.add(state);
                states.put(topic, state);
            }
        }
    }

    /** 创建采集源。 */
    public static FileSource createSource(PluginConfig.Source source, PluginConfigStore store) {
        if (source.isLocal()) {
            return new LocalFileSource(source.remoteDir, source.glob, source.recursive);
        }
        return new SftpFileSource(source.host, source.port, source.username, source.authType,
            store.decrypt(source.password), source.privateKeyPath, store.decrypt(source.privateKeyPassphrase),
            source.remoteDir, source.glob, source.recursive, source.hostKeyCheck, source.knownHostsPath);
    }

    /** fingerprint。 */
    private String fingerprint(FileSource fileSource, String path) throws Exception {
        try (InputStream in = fileSource.open(path)) {
            byte[] buffer = new byte[4096];
            int total = 0;
            while (total < buffer.length) {
                int read = in.read(buffer, total, buffer.length - total);
                if (read < 0) {
                    break;
                }
                total += read;
            }
            byte[] head = new byte[total];
            System.arraycopy(buffer, 0, head, 0, total);
            return sha256Bytes(head);
        }
    }

    /** sha256。 */
    private static String sha256(String value) {
        return sha256Bytes(value.getBytes(StandardCharsets.UTF_8));
    }

    /** sha256字节数。 */
    private static String sha256Bytes(byte[] value) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(value);
            StringBuilder builder = new StringBuilder(hash.length);
            for (byte item : hash) {
                builder.append(String.format("%02x", item));
            }
            return builder.toString();
        } catch (Exception e) {
            throw new IllegalStateException("SHA-256 不可用", e);
        }
    }

    /** glob（支持 * ? 与逗号分隔多模式）转正则。 */
    public static Pattern globToPattern(String glob) {
        String value = glob == null || glob.isBlank() ? "*" : glob.trim();
        StringBuilder regex = new StringBuilder();
        String[] patterns = value.split(",");
        for (int i = 0; i < patterns.length; i++) {
            if (i > 0) {
                regex.append('|');
            }
            String pattern = patterns[i].trim();
            for (int j = 0; j < pattern.length(); j++) {
                char ch = pattern.charAt(j);
                switch (ch) {
                    case '*':
                        regex.append("[^/]*");
                        break;
                    case '?':
                        regex.append("[^/]");
                        break;
                    case '.': case '+': case '(': case ')': case '[': case ']':
                    case '{': case '}': case '^': case '$': case '|': case '\\':
                        regex.append('\\').append(ch);
                        break;
                    default:
                        regex.append(ch);
                }
            }
        }
        return Pattern.compile("^(?:" + regex + ")$", Pattern.CASE_INSENSITIVE);
    }
}

