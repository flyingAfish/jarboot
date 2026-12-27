package io.github.majianzheng.jarboot.plugin.kafka.model.source;

import java.util.ArrayList;
import java.util.List;

/**
 * 全量立即刷新响应。
 */
public class SourceRefreshResultModel {
    /** 明细列表。 */
    public List<SourceSyncResultModel> items = new ArrayList<>();
    /** 汇总信息。 */
    public SourceSummaryModel summary;
}
