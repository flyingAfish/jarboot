package io.github.majianzheng.jarboot.plugin.kafka.collect;

import io.github.majianzheng.jarboot.plugin.kafka.config.PluginConfig;
import io.github.majianzheng.jarboot.plugin.kafka.config.PluginConfigStore;
import io.github.majianzheng.jarboot.plugin.kafka.parse.SnapshotParser;
import org.springframework.stereotype.Service;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * 采集目录的增删改查与连接测试。密码只在写库前加密、返回页面时统一掩码。
 */
@Service
public class DirectoryService {
    private static final String MASK = "******";

    private final PluginConfigStore store;
    private final SourceScanner scanner;
    private final SnapshotParser parser = new SnapshotParser();

    public DirectoryService(PluginConfigStore store, SourceScanner scanner) {
        this.store = store;
        this.scanner = scanner;
    }

    public Map<String, Object> list() {
        PluginConfig config = store.get();
        Map<String, SourceScanner.Runtime> runtimes = scanner.runtimeSnapshot();
        List<Map<String, Object>> items = new ArrayList<>();
        for (PluginConfig.Source source : config.sources) {
            items.add(view(source, runtimes.get(source.id)));
        }
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("items", items);
        data.put("scanIntervalSec", config.scanIntervalSec);
        data.put("totals", totals(items));
        return data;
    }

    public Map<String, Object> create(Map<String, Object> body) {
        PluginConfig config = store.get();
        PluginConfig.Source source = new PluginConfig.Source();
        source.id = "src-" + UUID.randomUUID().toString().substring(0, 8);
        // 新目录默认暂停，避免填错地址就开始扫；测试通过后再启用
        source.enabled = false;
        apply(source, body, true);
        validate(source);
        config.sources.add(source);
        store.save(config);
        return view(source, scanner.runtimeOf(source.id));
    }

    public Map<String, Object> update(String id, Map<String, Object> body) {
        PluginConfig config = store.get();
        PluginConfig.Source source = require(config, id);
        apply(source, body, false);
        validate(source);
        store.save(config);
        // 配置变更后清掉认证失败标记，让下一轮重新尝试
        SourceScanner.Runtime runtime = scanner.runtimeOf(id);
        if ("AUTH_FAILED".equals(runtime.state)) {
            runtime.state = "IDLE";
        }
        return view(source, runtime);
    }

    public void delete(String id) {
        PluginConfig config = store.get();
        PluginConfig.Source source = require(config, id);
        config.sources.remove(source);
        store.save(config);
    }

    public Map<String, Object> setEnabled(String id, boolean enabled) {
        PluginConfig config = store.get();
        PluginConfig.Source source = require(config, id);
        source.enabled = enabled;
        store.save(config);
        SourceScanner.Runtime runtime = scanner.runtimeOf(id);
        runtime.state = enabled ? "IDLE" : "DISABLED";
        return view(source, runtime);
    }

    /** 连接测试：能登录、能列目录、能读最近一个文件并解析出至少一条记录。 */
    public Map<String, Object> test(String id) {
        PluginConfig.Source source = require(store.get(), id);
        Map<String, Object> data = new LinkedHashMap<>();
        List<String> steps = new ArrayList<>();
        data.put("steps", steps);
        FileSource fileSource = SourceScanner.createSource(source, store);
        try {
            List<FileEntry> entries = fileSource.list();
            steps.add("列目录成功，匹配 " + entries.size() + " 个文件");
            if (entries.isEmpty()) {
                data.put("ok", false);
                data.put("message", "目录可访问，但没有匹配 " + source.glob + " 的文件");
                return data;
            }
            FileEntry latest = entries.get(entries.size() - 1);
            SnapshotParser.Result parsed;
            try (InputStream in = fileSource.open(latest.path)) {
                parsed = parser.parse(in, 0, source.format);
            }
            steps.add("读取文件成功：" + latest.path);
            steps.add("解析到快照 " + parsed.snapshots.size() + " 个、旧格式记录 " + parsed.samples.size()
                + " 条，坏行 " + parsed.badLines + " 条");
            data.put("files", entries.size());
            data.put("samplePath", latest.path);
            data.put("snapshots", parsed.snapshots.size());
            data.put("samples", parsed.samples.size());
            data.put("badLines", parsed.badLines);
            data.put("droppedTopics", parsed.droppedTopics);
            boolean ok = parsed.snapshots.size() + parsed.samples.size() > 0;
            data.put("ok", ok);
            data.put("message", ok ? "读取并解析成功" : "文件可读但没有解析出合法记录，请检查 format 配置");
            return data;
        } catch (Exception e) {
            steps.add("失败：" + e.getMessage());
            data.put("ok", false);
            data.put("message", e.getMessage());
            return data;
        }
    }

    public Map<String, Object> sync(String id) throws Exception {
        return scanner.syncNow(id);
    }

    /** 目录状态汇总，供采集配置页顶栏与 /status 使用。 */
    public Map<String, Object> summary() {
        Map<String, Object> data = new LinkedHashMap<>();
        PluginConfig config = store.get();
        Map<String, SourceScanner.Runtime> runtimes = scanner.runtimeSnapshot();
        int total = config.sources == null ? 0 : config.sources.size();
        int active = 0;
        int paused = 0;
        int error = 0;
        int files = 0;
        long inserted = 0;
        long failed = 0;
        long lastSuccess = 0;
        for (PluginConfig.Source source : config.sources) {
            SourceScanner.Runtime runtime = runtimes.get(source.id);
            if (!source.enabled) {
                paused++;
                continue;
            }
            active++;
            if (null == runtime) {
                continue;
            }
            if ("ERROR".equals(runtime.state) || "AUTH_FAILED".equals(runtime.state)) {
                error++;
            }
            files += runtime.files;
            inserted += runtime.inserted;
            failed += runtime.failed;
            lastSuccess = Math.max(lastSuccess, runtime.lastSuccessAt);
        }
        data.put("total", total);
        data.put("active", active);
        data.put("paused", paused);
        data.put("error", error);
        data.put("files", files);
        data.put("inserted", inserted);
        data.put("failed", failed);
        data.put("lastSuccessAt", lastSuccess);
        data.put("scanIntervalSec", config.scanIntervalSec);
        data.put("delaySeconds", lastSuccess > 0 ? (System.currentTimeMillis() - lastSuccess) / 1000 : -1);
        return data;
    }

    private Map<String, Object> view(PluginConfig.Source source, SourceScanner.Runtime runtime) {
        Map<String, Object> item = new LinkedHashMap<>();
        item.put("id", source.id);
        item.put("name", source.name);
        item.put("type", source.type);
        item.put("enabled", source.enabled);
        item.put("nodeId", source.nodeId);
        item.put("host", source.host);
        item.put("port", source.port);
        item.put("username", source.username);
        item.put("authType", source.authType);
        item.put("password", source.password == null || source.password.isEmpty() ? "" : MASK);
        item.put("privateKeyPath", source.privateKeyPath);
        item.put("privateKeyPassphrase", source.privateKeyPassphrase == null || source.privateKeyPassphrase.isEmpty()
            ? "" : MASK);
        item.put("remoteDir", source.remoteDir);
        item.put("glob", source.glob);
        item.put("recursive", source.recursive);
        item.put("format", source.format);
        item.put("counterMode", source.counterMode);
        item.put("scanIntervalSec", source.scanIntervalSec);
        item.put("effectiveInterval", source.effectiveInterval(store.get().scanIntervalSec));
        item.put("hostKeyCheck", source.hostKeyCheck);
        item.put("knownHostsPath", source.knownHostsPath);
        if (null != runtime) {
            item.put("state", runtime.state);
            item.put("lastScanAt", runtime.lastScanAt);
            item.put("lastSuccessAt", runtime.lastSuccessAt);
            item.put("files", runtime.files);
            item.put("lastFile", runtime.lastFile);
            item.put("inserted", runtime.inserted);
            item.put("failed", runtime.failed);
            item.put("skipped", runtime.skipped);
            item.put("error", runtime.error);
            item.put("durationMs", runtime.durationMs);
        } else {
            item.put("state", source.enabled ? "IDLE" : "DISABLED");
        }
        item.put("describe", source.isLocal() ? "本地目录 " + source.remoteDir
            : "SFTP " + source.username + "@" + source.host + ":" + source.port + source.remoteDir);
        return item;
    }

    private Map<String, Object> totals(List<Map<String, Object>> items) {
        Map<String, Object> totals = new LinkedHashMap<>();
        totals.put("total", items.size());
        totals.put("enabled", items.stream().filter(item -> Boolean.TRUE.equals(item.get("enabled"))).count());
        totals.put("error", items.stream().filter(item -> "ERROR".equals(item.get("state"))
            || "AUTH_FAILED".equals(item.get("state"))).count());
        return totals;
    }

    private void apply(PluginConfig.Source source, Map<String, Object> body, boolean creating) {
        if (body.containsKey("name")) {
            source.name = text(body.get("name"));
        }
        if (body.containsKey("type")) {
            String type = text(body.get("type"));
            source.type = type == null ? "SFTP" : type.toUpperCase();
        }
        if (body.containsKey("enabled")) {
            source.enabled = Boolean.parseBoolean(String.valueOf(body.get("enabled")));
        }
        if (body.containsKey("nodeId")) {
            source.nodeId = text(body.get("nodeId"));
        }
        if (body.containsKey("host")) {
            source.host = text(body.get("host"));
        }
        if (body.containsKey("port")) {
            source.port = intValue(body.get("port"), source.port);
        }
        if (body.containsKey("username")) {
            source.username = text(body.get("username"));
        }
        if (body.containsKey("authType")) {
            source.authType = text(body.get("authType"));
        }
        // 掩码表示"沿用已保存的密码"，不覆盖
        if (body.containsKey("password") && !MASK.equals(text(body.get("password")))) {
            source.password = text(body.get("password"));
        }
        if (body.containsKey("privateKeyPath")) {
            source.privateKeyPath = text(body.get("privateKeyPath"));
        }
        if (body.containsKey("privateKeyPassphrase")
            && !MASK.equals(text(body.get("privateKeyPassphrase")))) {
            source.privateKeyPassphrase = text(body.get("privateKeyPassphrase"));
        }
        if (body.containsKey("remoteDir")) {
            source.remoteDir = text(body.get("remoteDir"));
        }
        if (body.containsKey("glob")) {
            source.glob = text(body.get("glob"));
        }
        if (body.containsKey("recursive")) {
            source.recursive = Boolean.parseBoolean(String.valueOf(body.get("recursive")));
        }
        if (body.containsKey("format")) {
            source.format = text(body.get("format"));
        }
        if (body.containsKey("counterMode")) {
            source.counterMode = text(body.get("counterMode"));
        }
        if (body.containsKey("scanIntervalSec")) {
            source.scanIntervalSec = intValue(body.get("scanIntervalSec"), 0);
        }
        if (body.containsKey("hostKeyCheck")) {
            source.hostKeyCheck = text(body.get("hostKeyCheck"));
        }
        if (body.containsKey("knownHostsPath")) {
            source.knownHostsPath = text(body.get("knownHostsPath"));
        }
        if (creating && source.name == null) {
            source.name = source.remoteDir;
        }
    }

    private void validate(PluginConfig.Source source) {
        if (source.name == null || source.name.isBlank()) {
            throw new IllegalArgumentException("目录名称不能为空");
        }
        if (source.remoteDir == null || source.remoteDir.isBlank()) {
            throw new IllegalArgumentException("目录路径不能为空");
        }
        if (source.nodeId == null || source.nodeId.isBlank()) {
            // 节点身份必须显式配置，否则两台 HA 机器的数据会被合并
            throw new IllegalArgumentException("节点标识 nodeId 不能为空");
        }
        if (!source.isLocal() && (source.host == null || source.host.isBlank())) {
            throw new IllegalArgumentException("SFTP 目录必须填写主机");
        }
        if (source.port <= 0 || source.port > 65535) {
            throw new IllegalArgumentException("端口不合法");
        }
        source.scanIntervalSec = Math.max(0, Math.min(300, source.scanIntervalSec));
    }

    private PluginConfig.Source require(PluginConfig config, String id) {
        PluginConfig.Source source = config.findSource(id);
        if (null == source) {
            throw new IllegalArgumentException("目录不存在: " + id);
        }
        return source;
    }

    private String text(Object value) {
        return value == null ? null : String.valueOf(value).trim();
    }

    private int intValue(Object value, int fallback) {
        try {
            return value == null ? fallback : Integer.parseInt(String.valueOf(value));
        } catch (NumberFormatException e) {
            return fallback;
        }
    }
}
