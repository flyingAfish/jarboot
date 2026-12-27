package io.github.majianzheng.jarboot.plugin.kafka.controller;

import io.github.majianzheng.jarboot.common.JarbootException;
import io.github.majianzheng.jarboot.common.annotation.EnableAuditLog;
import io.github.majianzheng.jarboot.common.annotation.PrivilegeCheck;
import io.github.majianzheng.jarboot.common.pojo.ResponseVo;
import io.github.majianzheng.jarboot.common.utils.HttpResponseUtils;
import io.github.majianzheng.jarboot.plugin.kafka.config.KafkaDataSourceProvider;
import io.github.majianzheng.jarboot.plugin.kafka.config.PluginConfig;
import io.github.majianzheng.jarboot.plugin.kafka.config.PluginConfigStore;
import io.github.majianzheng.jarboot.plugin.kafka.model.config.DatabaseInitializeResultModel;
import io.github.majianzheng.jarboot.plugin.kafka.model.config.DatabaseModel;
import io.github.majianzheng.jarboot.plugin.kafka.model.config.DatabaseRebuildResultModel;
import io.github.majianzheng.jarboot.plugin.kafka.model.config.DatabaseTestResultModel;
import io.github.majianzheng.jarboot.plugin.kafka.server.DatabaseSetupService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/**
 * 插件 MySQL 连接、首次建库初始化和表重建接口。
 */
@RestController
@RequestMapping("/api/jarboot/plugin-kafka")
public class DatabaseController {
    private final KafkaDataSourceProvider dataSource;
    private final DatabaseSetupService databaseSetupService;
    private final PluginConfigStore configStore;
    private final ConfigViewAssembler views;

    /** DatabaseController 方法。 */
    public DatabaseController(KafkaDataSourceProvider dataSource,
                              DatabaseSetupService databaseSetupService,
                              PluginConfigStore configStore,
                              ConfigViewAssembler views) {
        this.dataSource = dataSource;
        this.databaseSetupService = databaseSetupService;
        this.configStore = configStore;
        this.views = views;
    }

    /** 数据库配置。 */
    @GetMapping("/config/database")
    public ResponseVo<DatabaseModel> databaseConfig() {
        return HttpResponseUtils.success(views.databaseView());
    }

    /** 更新数据库。 */
    @PutMapping("/config/database")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog(value = "修改插件MySQL连接", show_param = false)
    public ResponseVo<DatabaseModel> updateDatabase(@RequestBody Map<String, Object> body) {
        PluginConfig config = configStore.get();
        PluginConfig.Database db = config.database;
        String oldHost = db.host;
        int oldPort = db.port;
        String oldName = db.name;
        String oldUsername = db.username;
        String oldPassword = db.password;
        if (body.containsKey("host")) db.host = String.valueOf(body.get("host"));
        if (body.containsKey("port")) db.port = views.intValue(body.get("port"), db.port);
        if (body.containsKey("name")) db.name = String.valueOf(body.get("name"));
        if (body.containsKey("username")) db.username = String.valueOf(body.get("username"));
        String password = views.stringValue(body.get("password"));
        if (password != null && !password.isEmpty() && !"******".equals(password)) db.password = password;
        configStore.save(config);
        dataSource.connect();
        if (!dataSource.isReady()) {
            String reason = dataSource.lastError();
            db.host = oldHost;
            db.port = oldPort;
            db.name = oldName;
            db.username = oldUsername;
            db.password = oldPassword;
            configStore.save(config);
            dataSource.connect();
            throw new JarbootException(5108, "连接失败，已恢复原配置：" + reason);
        }
        return HttpResponseUtils.success(views.databaseView());
    }

    /** 测试数据库。 */
    @PostMapping("/config/database/test")
    public ResponseVo<DatabaseTestResultModel> testDatabase() {
        DatabaseTestResultModel result = new DatabaseTestResultModel();
        result.connected = dataSource.isReady();
        result.message = dataSource.isReady() ? "连接成功" : dataSource.lastError();
        return HttpResponseUtils.success(result);
    }

    /** 保存配置前测试表单中的 MySQL 服务连接；库不存在也允许测试通过。 */
    @PostMapping("/config/database/test-form")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog(value = "测试MySQL表单连接", show_param = false)
    public ResponseVo<DatabaseTestResultModel> testDatabaseForm(
        @RequestBody(required = false) Map<String, Object> body) {
        return HttpResponseUtils.success(databaseSetupService.testForm(body));
    }

    /** 创建数据库（可选）、保存连接并执行幂等建表；不会 DROP 已有表。 */
    @PostMapping("/config/database/initialize")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog(value = "初始化MySQL数据库", show_param = false)
    public ResponseVo<DatabaseInitializeResultModel> initializeDatabase(@RequestBody Map<String, Object> body) {
        boolean createDatabase = body == null
            || !"false".equalsIgnoreCase(String.valueOf(body.get("createDatabase")));
        DatabaseInitializeResultModel result = databaseSetupService.initialize(body, createDatabase);
        result.copyDatabaseFrom(views.databaseView());
        result.databaseCreated = createDatabase;
        return HttpResponseUtils.success(result);
    }

    /** 重建数据库。 */
    @PostMapping("/config/database/rebuild")
    @PrivilegeCheck("KAFKA_MONITOR_ADMIN")
    @EnableAuditLog(value = "重建插件数据表", show_param = false)
    public ResponseVo<DatabaseRebuildResultModel> rebuildDatabase() {
        boolean seeded = dataSource.rebuild();
        DatabaseRebuildResultModel result = new DatabaseRebuildResultModel();
        result.copyDatabaseFrom(views.databaseView());
        result.seeded = seeded;
        return HttpResponseUtils.success(result);
    }
}
