package io.github.majianzheng.jarboot.plugin.kafka.parse;

import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 快照解析的边界：数组、追加行、坏行、内部 Topic 过滤、尾部半行不消费。
 */
public class SnapshotParserTest {
    private final SnapshotParser parser = new SnapshotParser();

    private SnapshotParser.Result parse(String content, String format) throws Exception {
        byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
        return parser.parse(new ByteArrayInputStream(bytes), 0, format);
    }

    @Test
    public void parseArrayOfSnapshots() throws Exception {
        String json = "[{\"updateTs\":1796692800000,\"date\":\"2026-12-08\",\"produceSuccess\":{\"a\":10},"
            + "\"consumeSuccess\":{\"a\":8},\"produceFail\":{}},"
            + "{\"updateTs\":1796692860000,\"date\":\"2026-12-08\",\"produceSuccess\":{\"a\":12},"
            + "\"consumeSuccess\":{\"a\":9},\"produceFail\":{}}]";
        SnapshotParser.Result result = parse(json, "AUTO");
        assertThat(result.snapshots).hasSize(2);
        assertThat(result.snapshots.get(1).produceSuccess.get("a")).isEqualTo(12L);
        assertThat(result.consumedBytes).isEqualTo((long) json.getBytes(StandardCharsets.UTF_8).length);
        assertThat(result.badLines).isZero();
    }

    @Test
    public void parseAppendLinesAndSkipPartialTail() throws Exception {
        String line1 = "{\"updateTs\":1796692800000,\"produceSuccess\":{\"a\":10}}";
        String line2 = "{\"updateTs\":1796692860000,\"produceSuccess\":{\"a\":11}}";
        String bad = "{not-json}";
        String partial = "{\"updateTs\":1796692920000,\"produce";
        String content = line1 + "\n" + line2 + "\n" + bad + "\n" + partial;
        SnapshotParser.Result result = parse(content, "JSONL");
        assertThat(result.snapshots).hasSize(2);
        assertThat(result.badLines).isEqualTo(1);
        // 末尾没有换行的半行不推进游标
        assertThat(result.consumedBytes).isLessThan((long) content.getBytes(StandardCharsets.UTF_8).length);
        assertThat(result.consumedBytes)
            .isEqualTo((long) (line1 + "\n" + line2 + "\n" + bad + "\n").getBytes(StandardCharsets.UTF_8).length);
    }

    @Test
    public void dropInternalAndInvalidTopics() throws Exception {
        String json = "{\"updateTs\":1796692800000,\"produceSuccess\":"
            + "{\"__consumer_offsets\":1,\"\":2,\"ok.topic\":3}}";
        SnapshotParser.Result result = parse(json, "AUTO");
        assertThat(result.snapshots).hasSize(1);
        assertThat(result.snapshots.get(0).produceSuccess).hasSize(1);
        assertThat(result.snapshots.get(0).produceSuccess.get("ok.topic")).isEqualTo(3L);
        assertThat(result.droppedTopics).isEqualTo(2);
    }

    @Test
    public void parseLegacyTopicLine() throws Exception {
        String line = "{\"topic\":\"order.created\",\"minute\":1796692800000,\"produced\":120,"
            + "\"consumed\":100,\"failed\":2}";
        SnapshotParser.Result result = parse(line, "JSONL");
        assertThat(result.samples).hasSize(1);
        assertThat(result.samples.get(0).topic).isEqualTo("order.created");
        assertThat(result.samples.get(0).produced).isEqualTo(120L);
        assertThat(result.samples.get(0).failed).isEqualTo(2L);
    }

    @Test
    public void dropFutureSnapshot() throws Exception {
        long future = System.currentTimeMillis() + 30 * 60_000L;
        String json = "{\"updateTs\":" + future + ",\"produceSuccess\":{\"a\":10}}";
        SnapshotParser.Result result = parse(json, "SNAPSHOT_JSON");
        assertThat(result.snapshots).isEmpty();
        assertThat(result.badLines).isEqualTo(1);
    }

    @Test
    public void fullWidthKeyKeptAsIs() throws Exception {
        // 业务样例里的全角键是测试占位，原样保留，不与半角键合并
        String json = "{\"updateTs\":1796692800000,\"produceSuccess\":{\"\uFF46\uFF46.user.active.summary\":2039}}";
        SnapshotParser.Result result = parse(json, "AUTO");
        assertThat(result.snapshots).hasSize(1);
        assertThat(result.snapshots.get(0).produceSuccess)
            .containsKey("\uFF46\uFF46.user.active.summary");
    }
}
