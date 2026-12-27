package io.github.majianzheng.jarboot.plugin.kafka.utils;

/**
 * 趋势查询的参数护栏：限制单次跨度与分区条数，避免一次查询把库和浏览器拖死。
 * 纯函数，便于单测。
 */
public final class LagQueryGuards {
    /** 单次趋势查询最大时间跨度：7 天 */
    public static final long MAX_SPAN_MS = 7L * 86_400_000L;
    /** 单次趋势查询最多返回的分区曲线：128 条 */
    public static final int MAX_PARTITIONS = 128;
    /** 最新消费明细默认返回行数。 */
    public static final int DEFAULT_LATEST_LIMIT = 2000;
    /** 最新消费明细硬保护上限，避免无筛选时一次拉取过多分区行。 */
    public static final int MAX_LATEST_LIMIT = 5000;

   /** 创建 {@link LagQueryGuards} 实例。 */
    private LagQueryGuards() {
    }

    /**
     * 规整最新消费明细的返回行数。
     */
    public static int normalizeLatestLimit(int limit) {
        if (limit <= 0) {
            return DEFAULT_LATEST_LIMIT;
        }
        return Math.min(limit, MAX_LATEST_LIMIT);
    }

    /**
     * 校验并规整时间窗口，保证 {@code from < to} 且在允许跨度内。
     *
     * @throws IllegalArgumentException 跨度超限或时间非法
     */
    public static long[] normalizeSpan(long from, long to) {
        long start = Math.min(from, to);
        long end = Math.max(from, to);
        if (end - start > MAX_SPAN_MS) {
            throw new IllegalArgumentException("查询跨度超过 7 天，请缩小时间范围");
        }
        return new long[]{start, end};
    }

    /**
     * 校验分区数量。
     *
     * @throws IllegalArgumentException 超过上限
     */
    public static void checkPartitionCount(int count) {
        if (count > MAX_PARTITIONS) {
            throw new IllegalArgumentException("单次最多查询 " + MAX_PARTITIONS + " 个分区，请先筛选分区");
        }
    }
}
