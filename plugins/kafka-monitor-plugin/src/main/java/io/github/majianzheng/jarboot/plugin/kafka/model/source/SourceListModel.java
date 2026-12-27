package io.github.majianzheng.jarboot.plugin.kafka.model.source;

import java.util.ArrayList;
import java.util.List;

/**
 * 采集目录列表响应。
 */
public class SourceListModel {
    /** 明细列表。 */
    public List<SourceModel> items = new ArrayList<>();
    /** 扫描间隔（秒）。 */
    public int scanIntervalSec;
    /** 计数汇总。 */
    public SourceTotalsModel totals;
}
