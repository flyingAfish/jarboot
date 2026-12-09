package io.github.majianzheng.jarboot.plugin.kafka.collect;

import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 容量估算口径的回归测试：页面提示、ALL_ACTIVE 二次确认、状态接口都依赖这些数字。
 */
public class CapacityEstimatorTest {

    @Test
    public void rowsPerDayShouldFollowIntervalAndPartitionCount() {
        // 4 分区、60 秒一次 → 每天 1440 轮，5760 行
        assertThat(CapacityEstimator.rowsPerDay(4, 60)).isEqualTo(5760L);
        // 48 分区、30 秒一次 → 每天 2880 轮
        assertThat(CapacityEstimator.rowsPerDay(48, 30)).isEqualTo(48L * 2880L);
        // 没有分区时不写入
        assertThat(CapacityEstimator.rowsPerDay(0, 60)).isEqualTo(0L);
    }

    @Test
    public void rowsInWindowShouldMultiplyByDays() {
        assertThat(CapacityEstimator.rowsInWindow(4, 60, 7)).isEqualTo(5760L * 7);
        // 窗口至少按 1 天计算
        assertThat(CapacityEstimator.rowsInWindow(4, 60, 0)).isEqualTo(5760L);
    }

    @Test
    public void levelShouldUseWarnAndDangerThresholds() {
        assertThat(CapacityEstimator.level(0L)).isEqualTo("OK");
        assertThat(CapacityEstimator.level(CapacityEstimator.LEVEL_WARN_ROWS - 1)).isEqualTo("OK");
        assertThat(CapacityEstimator.level(CapacityEstimator.LEVEL_WARN_ROWS)).isEqualTo("WARN");
        assertThat(CapacityEstimator.level(CapacityEstimator.LEVEL_DANGER_ROWS - 1)).isEqualTo("WARN");
        assertThat(CapacityEstimator.level(CapacityEstimator.LEVEL_DANGER_ROWS)).isEqualTo("DANGER");
    }

    @Test
    public void allActiveConfirmShouldTriggerAroundOneHundredMillionRows() {
        // 7 天行数 = 分区数 × 1440 × 7；9921 个分区刚好越过 1 亿
        assertThat(CapacityEstimator.allActiveNeedsConfirm(9_000, 60)).isFalse();
        assertThat(CapacityEstimator.allActiveNeedsConfirm(9_921, 60)).isTrue();
    }
}
