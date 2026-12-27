package io.github.majianzheng.jarboot.plugin.kafka.common;


import io.github.majianzheng.jarboot.plugin.kafka.config.KafkaDataSourceProvider;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * 事务辅助：插件数据源会被降级重连整体替换，所以按当前连接池临时构造事务模板，
 * 不缓存 {@code DataSourceTransactionManager}。
 */
public final class PluginTransactions {
   /** 创建 {@link PluginTransactions} 实例。 */
    private PluginTransactions() {
    }

    /** new模板。 */
    public static TransactionTemplate newTemplate(KafkaDataSourceProvider provider) {
        if (!provider.isReady()) {
            throw new io.github.majianzheng.jarboot.common.JarbootException(5107, "MySQL 未连接，无法写入采集数据");
        }
        TransactionTemplate template = new TransactionTemplate(new DataSourceTransactionManager(provider.dataSource()));
        template.setPropagationBehavior(TransactionTemplate.PROPAGATION_REQUIRES_NEW);
        return template;
    }
}
