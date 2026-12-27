package io.github.majianzheng.jarboot.plugin.kafka.utils;


import io.github.majianzheng.jarboot.plugin.kafka.model.ingest.Snapshot;
import io.github.majianzheng.jarboot.plugin.kafka.model.ingest.TopicSample;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

/**
 * 快照解析器。支持三种落盘方式：
 * <ul>
 *   <li>单对象快照 JSON（{@code SNAPSHOT_JSON}）</li>
 *   <li>对象数组</li>
 *   <li>一行一个对象的追加文件 / 旧格式 Topic 行（{@code JSONL}）</li>
 * </ul>
 *
 * <p>{@code AUTO} 先按整文件 JSON 解析，失败再逐行解析。解析器只负责"字节 → 对象"，
 * 累计差、基数与入库交给 {@link io.github.majianzheng.jarboot.plugin.kafka.server.SourceScanner}。</p>
 */
public class SnapshotParser {
    private static final Logger log = LoggerFactory.getLogger(SnapshotParser.class);
    private static final long MAX_OBJECT_BYTES = 1024 * 1024L;
    private static final int MAX_TOPICS_PER_SNAPSHOT = 10_000;
    private static final DateTimeFormatter TIME_FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static final ZoneId ZONE = ZoneId.of("Asia/Shanghai");

    private final ObjectMapper mapper = new ObjectMapper();

    public static class Result {
        public final List<Snapshot> snapshots = new ArrayList<>();
        public final List<TopicSample> samples = new ArrayList<>();
        public int badLines;
        public int droppedTopics;
        public long consumedBytes;
        public long totalBytes;
        public String lastError;
    }

    /** 解析。 */
    public Result parse(InputStream in, long offset, String format) throws Exception {
        Result result = new Result();
        byte[] data = readFrom(in, offset);
        result.totalBytes = data.length;
        if (data.length == 0) {
            return result;
        }
        Charset charset = StandardCharsets.UTF_8;
        boolean jsonl = "JSONL".equalsIgnoreCase(format);
        if (!jsonl) {
            try {
                JsonNode root = mapper.readTree(data);
                if (root != null && !root.isMissingNode()) {
                    if (root.isArray()) {
                        for (JsonNode node : root) {
                            accept(node, result);
                        }
                    } else {
                        accept(root, result);
                    }
                    // 整文件解析成功就按整文件消费；即使内容被判为非法，也不回退成逐行重复计数
                    result.consumedBytes = data.length;
                    return result;
                }
            } catch (Exception e) {
                if (!"AUTO".equalsIgnoreCase(format)) {
                    result.badLines++;
                    result.lastError = summarize(e);
                    return result;
                }
            }
        }
        parseLines(data, charset, result);
        return result;
    }

    /** 解析Lines。 */
    private void parseLines(byte[] data, Charset charset, Result result) {
        long lineStart = 0;
        int lineNo = 0;
        for (int i = 0; i < data.length; i++) {
            if (data[i] != '\n') {
                continue;
            }
            lineNo++;
            byte[] line = new byte[i - (int) lineStart];
            System.arraycopy(data, (int) lineStart, line, 0, line.length);
            lineStart = i + 1L;
            if (line.length > MAX_OBJECT_BYTES) {
                result.badLines++;
                continue;
            }
            String text = new String(line, charset).trim();
            if (text.isEmpty()) {
                continue;
            }
            try {
                accept(mapper.readTree(text), result);
            } catch (Exception e) {
                result.badLines++;
                result.lastError = "第 " + lineNo + " 行解析失败: " + summarize(e);
            }
        }
        // 只消费完整行，末尾未换行的半条数据留到下一轮。
        // 但如果末尾那一段本身就是一个合法 JSON（常见于单文件没有结尾换行），可以整体消费。
        long remaining = data.length - lineStart;
        if (remaining > 0 && remaining <= MAX_OBJECT_BYTES) {
            byte[] tail = new byte[(int) remaining];
            System.arraycopy(data, (int) lineStart, tail, 0, tail.length);
            String text = new String(tail, charset).trim();
            if (!text.isEmpty()) {
                try {
                    accept(mapper.readTree(text), result);
                    result.consumedBytes = data.length;
                    return;
                } catch (Exception ignored) {
                    // 解析不了说明是半条数据，保留给下一轮
                }
            }
        }
        result.consumedBytes = lineStart;
    }

    /** accept。 */
    private void accept(JsonNode node, Result result) {
        if (node == null || node.isNull()) {
            result.badLines++;
            return;
        }
        if (node.has("produceSuccess") || node.has("consumeSuccess") || node.has("produceFail")) {
            acceptSnapshot(node, result);
        } else if (node.has("topic") && (node.has("produced") || node.has("consumed")
            || node.has("produceCount") || node.has("consumeCount"))) {
            acceptLegacy(node, result);
        } else {
            result.badLines++;
        }
    }

    /** accept快照。 */
    private void acceptSnapshot(JsonNode node, Result result) {
        long updateTs = longValue(node, "updateTs", 0);
        if (updateTs <= 0) {
            updateTs = parseTime(node.path("updateTime").asText(null));
        }
        if (updateTs <= 0) {
            result.badLines++;
            result.lastError = "快照缺少 updateTs/updateTime";
            return;
        }
        if (updateTs > System.currentTimeMillis() + 10 * 60_000L) {
            result.badLines++;
            result.lastError = "快照时间超前 10 分钟，已丢弃";
            return;
        }
        Snapshot snapshot = new Snapshot();
        snapshot.updateTs = updateTs;
        snapshot.statDate = text(node, "date");
        if (snapshot.statDate == null || snapshot.statDate.isEmpty()) {
            snapshot.statDate = java.time.Instant.ofEpochMilli(updateTs).atZone(ZONE).toLocalDate().toString();
        }
        readMap(node.get("produceSuccess"), snapshot.produceSuccess, result);
        readMap(node.get("consumeSuccess"), snapshot.consumeSuccess, result);
        readMap(node.get("produceFail"), snapshot.produceFail, result);
        if (snapshot.produceSuccess.size() + snapshot.consumeSuccess.size() > MAX_TOPICS_PER_SNAPSHOT) {
            result.badLines++;
            result.lastError = "单个快照 Topic 数超过 " + MAX_TOPICS_PER_SNAPSHOT + "，已拒绝";
            return;
        }
        if (snapshot.produceSuccess.isEmpty() && snapshot.consumeSuccess.isEmpty() && snapshot.produceFail.isEmpty()) {
            return;
        }
        result.snapshots.add(snapshot);
    }

    /** readMap。 */
    private void readMap(JsonNode node, Map<String, Long> target, Result result) {
        if (node == null || !node.isObject()) {
            return;
        }
        Iterator<Map.Entry<String, JsonNode>> fields = node.fields();
        while (fields.hasNext()) {
            Map.Entry<String, JsonNode> field = fields.next();
            String topic = field.getKey();
            if (!validTopic(topic)) {
                result.droppedTopics++;
                continue;
            }
            // 业务样例里的全角键是测试占位：原样保留，不做全角转半角、不合并
            target.put(topic, field.getValue().asLong(0));
        }
    }

    /** acceptLegacy。 */
    private void acceptLegacy(JsonNode node, Result result) {
        String topic = text(node, "topic");
        if (!validTopic(topic)) {
            result.droppedTopics++;
            return;
        }
        TopicSample sample = new TopicSample();
        sample.topic = topic;
        long minute = longValue(node, "minute", 0);
        if (minute <= 0) {
            minute = longValue(node, "ts", 0);
        }
        if (minute <= 0) {
            minute = longValue(node, "updateTs", 0);
        }
        if (minute <= 0) {
            minute = parseTime(node.path("updateTime").asText(null));
        }
        if (minute <= 0) {
            result.badLines++;
            return;
        }
        // 允许毫秒或分钟值：小于 1e10 视为已经是分钟
        sample.minute = minute < 10_000_000_000L ? minute * 60_000L : minute - (minute % 60_000L);
        sample.produced = firstLong(node, "produced", "produceCount");
        sample.consumed = firstLong(node, "consumed", "consumeCount");
        sample.failed = firstLong(node, "failed", "failCount");
        long interval = longValue(node, "intervalSec", 60);
        sample.intervalSec = interval <= 0 ? 60 : (int) Math.min(300, interval);
        result.samples.add(sample);
    }

    /** firstLong。 */
    private long firstLong(JsonNode node, String first, String second) {
        long value = longValue(node, first, 0);
        return value > 0 ? value : longValue(node, second, 0);
    }

    /** long值。 */
    private long longValue(JsonNode node, String field, long fallback) {
        JsonNode value = node.get(field);
        if (value == null || value.isNull()) {
            return fallback;
        }
        if (value.isNumber()) {
            return value.asLong(fallback);
        }
        try {
            return Long.parseLong(value.asText().trim());
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    /** 转换为文本。 */
    private String text(JsonNode node, String field) {
        JsonNode value = node.get(field);
        return value == null || value.isNull() ? null : value.asText(null);
    }

    /** 解析Time。 */
    private long parseTime(String value) {
        if (value == null || value.isEmpty()) {
            return 0;
        }
        try {
            return LocalDateTime.parse(value.trim(), TIME_FORMAT).atZone(ZONE).toInstant().toEpochMilli();
        } catch (Exception e) {
            return 0;
        }
    }

    /** validTopic。 */
    static boolean validTopic(String topic) {
        if (topic == null || topic.isBlank() || topic.length() > 249) {
            return false;
        }
        for (int i = 0; i < topic.length(); i++) {
            char ch = topic.charAt(i);
            if (ch < 0x20 || ch == 0x7f) {
                return false;
            }
        }
        // 内部 Topic 不进入监控页
        return !topic.startsWith("__");
    }

    /** read从...转换。 */
    private byte[] readFrom(InputStream in, long offset) throws Exception {
        long skipped = 0;
        while (skipped < offset) {
            long step = in.skip(offset - skipped);
            if (step <= 0) {
                // 流不支持 skip 或已到末尾
                int read = in.read();
                if (read < 0) {
                    break;
                }
                skipped++;
            } else {
                skipped += step;
            }
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream(1 << 16);
        byte[] buffer = new byte[8192];
        int read;
        while ((read = in.read(buffer)) >= 0) {
            out.write(buffer, 0, read);
        }
        return out.toByteArray();
    }

    /** summarize。 */
    private String summarize(Exception e) {
        String message = e.getMessage();
        if (message == null) {
            message = e.getClass().getSimpleName();
        }
        return message.length() > 200 ? message.substring(0, 200) : message;
    }
}
