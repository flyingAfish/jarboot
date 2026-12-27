package io.github.majianzheng.jarboot.plugin.kafka.model;

import io.github.majianzheng.jarboot.plugin.kafka.model.config.DatabaseInitializeResultModel;
import io.github.majianzheng.jarboot.plugin.kafka.model.config.DatabaseModel;
import io.github.majianzheng.jarboot.plugin.kafka.model.lag.LagConfigResponseModel;
import io.github.majianzheng.jarboot.plugin.kafka.model.lag.LagStatusModel;
import org.junit.Test;

import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 响应模型继承字段显式拷贝测试。
 *
 * <p>这些模型只有公开字段、没有 JavaBean getter/setter，不能依赖 Spring BeanUtils 复制。</p>
 */
public class ResponseModelCopyTest {

    /** 验证 Lag 状态中的配置、调度和动态对象字段均能复制到配置响应。 */
    @Test
    public void lagStatusShouldCopyAllFieldsToConfigResponse() {
        LagStatusModel source = new LagStatusModel();
        source.enabled = true;
        source.intervalSeconds = 60;
        source.mode = "ALL_ACTIVE";
        source.retentionDays = 7;
        source.hourRetentionDays = 30;
        source.running = false;
        source.nextRunAt = 100L;
        source.lastRunAt = 90L;
        source.lastAggregateAt = 80L;
        source.lastCleanupAt = 70L;
        source.lastError = "error";
        source.writeTable = "lag";
        source.hourTable = "lag_hour";
        source.lastRun = Collections.singletonMap("rows", 1);
        source.table = Collections.singletonMap("count", 2);
        source.tableError = "table-error";
        source.liveClusters = Collections.singletonList("c1");

        LagConfigResponseModel target = new LagConfigResponseModel();
        target.copyStatusFrom(source);

        assertThat(target.enabled).isTrue();
        assertThat(target.intervalSeconds).isEqualTo(60);
        assertThat(target.mode).isEqualTo("ALL_ACTIVE");
        assertThat(target.retentionDays).isEqualTo(7);
        assertThat(target.hourRetentionDays).isEqualTo(30);
        assertThat(target.running).isFalse();
        assertThat(target.nextRunAt).isEqualTo(100L);
        assertThat(target.lastRunAt).isEqualTo(90L);
        assertThat(target.lastAggregateAt).isEqualTo(80L);
        assertThat(target.lastCleanupAt).isEqualTo(70L);
        assertThat(target.lastError).isEqualTo("error");
        assertThat(target.writeTable).isEqualTo("lag");
        assertThat(target.hourTable).isEqualTo("lag_hour");
        assertThat(target.lastRun).isEqualTo(source.lastRun);
        assertThat(target.table).isEqualTo(source.table);
        assertThat(target.tableError).isEqualTo("table-error");
        assertThat(target.liveClusters).isEqualTo(source.liveClusters);
    }

    /** 验证数据库状态复制不会覆盖初始化结果子类独有的动作字段。 */
    @Test
    public void databaseStatusCopyShouldKeepInitializeResultFields() {
        DatabaseModel status = new DatabaseModel();
        status.host = "db.example";
        status.port = 3306;
        status.name = "kafka";
        status.username = "root";
        status.password = "******";
        status.connected = true;
        status.needsSetup = false;
        status.version = "5.7";
        status.schemaVersion = 4;
        status.tableCount = 22L;
        status.pool = Collections.singletonMap("active", 1);

        DatabaseInitializeResultModel result = DatabaseInitializeResultModel.created(true, "初始化完成");
        result.copyDatabaseFrom(status);

        assertThat(result.host).isEqualTo("db.example");
        assertThat(result.port).isEqualTo(3306);
        assertThat(result.name).isEqualTo("kafka");
        assertThat(result.username).isEqualTo("root");
        assertThat(result.password).isEqualTo("******");
        assertThat(result.connected).isTrue();
        assertThat(result.needsSetup).isFalse();
        assertThat(result.version).isEqualTo("5.7");
        assertThat(result.schemaVersion).isEqualTo(4);
        assertThat(result.tableCount).isEqualTo(22L);
        assertThat(result.pool).isEqualTo(status.pool);
        assertThat(result.databaseCreated).isTrue();
        assertThat(result.message).isEqualTo("初始化完成");
    }
}
