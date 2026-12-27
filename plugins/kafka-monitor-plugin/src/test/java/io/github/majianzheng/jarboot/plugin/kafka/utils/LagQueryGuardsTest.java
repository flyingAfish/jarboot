package io.github.majianzheng.jarboot.plugin.kafka.utils;

import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 趋势查询护栏：7 天跨度、128 条分区曲线。
 */
public class LagQueryGuardsTest {
    private static final long DAY = 86_400_000L;

    @Test
    public void normalizeSpanShouldOrderBounds() {
        long[] span = LagQueryGuards.normalizeSpan(2000L, 1000L);
        assertThat(span[0]).isEqualTo(1000L);
        assertThat(span[1]).isEqualTo(2000L);
    }

    @Test
    public void normalizeSpanShouldAllowExactlySevenDays() {
        long[] span = LagQueryGuards.normalizeSpan(0L, 7 * DAY);
        assertThat(span[1] - span[0]).isEqualTo(LagQueryGuards.MAX_SPAN_MS);
    }

    @Test
    public void normalizeSpanShouldRejectMoreThanSevenDays() {
        assertThatThrownBy(() -> LagQueryGuards.normalizeSpan(0L, 7 * DAY + 1))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("7 天");
    }

    @Test
    public void partitionCountShouldAllowMax() {
        LagQueryGuards.checkPartitionCount(LagQueryGuards.MAX_PARTITIONS);
        assertThat(LagQueryGuards.MAX_PARTITIONS).isEqualTo(128);
    }

    @Test
    public void partitionCountShouldRejectOverLimit() {
        assertThatThrownBy(() -> LagQueryGuards.checkPartitionCount(LagQueryGuards.MAX_PARTITIONS + 1))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("128");
    }

    @Test
    public void latestLimitShouldUseDefaultAndHardCap() {
        assertThat(LagQueryGuards.normalizeLatestLimit(0)).isEqualTo(2000);
        assertThat(LagQueryGuards.normalizeLatestLimit(-1)).isEqualTo(2000);
        assertThat(LagQueryGuards.normalizeLatestLimit(100)).isEqualTo(100);
        assertThat(LagQueryGuards.normalizeLatestLimit(10000)).isEqualTo(5000);
    }
}
