package io.github.majianzheng.jarboot.plugin.kafka.utils;

/**
 * Lag 明细容量估算。纯函数，便于单测；页面与配置接口用同一套口径，避免“提示一个数、实际另一个数”。
 *
 * <p>口径：每轮采集每个分区写 1 行，因此 行数 = 分区数 × 86400 / 采集间隔。</p>
 */
public final class CapacityEstimator {
    /** ALL_ACTIVE 二次确认阈值：7 天超过 1 亿行 */
    public static final long ALL_ACTIVE_CONFIRM_ROWS = 100_000_000L;
    /** 容量告警：窗口内行数超过 1000 万 */
    public static final long LEVEL_WARN_ROWS = 10_000_000L;
    /** 容量危险：窗口内行数超过 5000 万 */
    public static final long LEVEL_DANGER_ROWS = 50_000_000L;

   /** 创建 {@link CapacityEstimator} 实例。 */
    private CapacityEstimator() {
    }

    /** 每天写入明细的行数（一个分区一条）。 */
    public static long rowsPerDay(int partitions, int intervalSeconds) {
        if (partitions <= 0) {
            return 0L;
        }
        int interval = Math.max(10, intervalSeconds);
        return (long) partitions * (86_400L / interval);
    }

    /** 指定窗口内的行数，窗口按 24 小时的整数倍计算。 */
    public static long rowsInWindow(int partitions, int intervalSeconds, int days) {
        return rowsPerDay(partitions, intervalSeconds) * Math.max(1, days);
    }

    /** 容量水位：OK / WARN / DANGER。 */
    public static String level(long rows) {
        if (rows >= LEVEL_DANGER_ROWS) {
            return "DANGER";
        }
        if (rows >= LEVEL_WARN_ROWS) {
            return "WARN";
        }
        return "OK";
    }

    /** ALL_ACTIVE 是否需要在开启前二次确认。 */
    public static boolean allActiveNeedsConfirm(int partitions, int intervalSeconds) {
        return rowsInWindow(partitions, intervalSeconds, 7) >= ALL_ACTIVE_CONFIRM_ROWS;
    }
}
