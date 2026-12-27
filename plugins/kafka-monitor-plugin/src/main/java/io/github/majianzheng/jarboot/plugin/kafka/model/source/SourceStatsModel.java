package io.github.majianzheng.jarboot.plugin.kafka.model.source;

import java.util.ArrayList;
import java.util.List;

/**
 * 采集源统计页响应：汇总字段与目录明细保持在同一层，兼容现有前端结构。
 */
public class SourceStatsModel extends SourceSummaryModel {
    /** 明细列表。 */
    public List<SourceModel> items = new ArrayList<>();

    /** of。 */
    public static SourceStatsModel of(SourceSummaryModel summary, List<SourceModel> items) {
        SourceStatsModel model = new SourceStatsModel();
        model.total = summary.total;
        model.active = summary.active;
        model.paused = summary.paused;
        model.error = summary.error;
        model.files = summary.files;
        model.inserted = summary.inserted;
        model.failed = summary.failed;
        model.lastSuccessAt = summary.lastSuccessAt;
        model.scanIntervalSec = summary.scanIntervalSec;
        model.delaySeconds = summary.delaySeconds;
        model.items = items;
        return model;
    }
}
