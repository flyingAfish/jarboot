package io.github.majianzheng.jarboot.plugin.kafka.model.config;

/**
 * 首次建库、初始化表接口响应；除初始化动作结果外，还携带最新数据库状态。
 */
public class DatabaseInitializeResultModel extends DatabaseModel {
    /** 本次是否创建了数据库。 */
    public Boolean databaseCreated;
    /** 提示信息。 */
    public String message;

    /** created。 */
    public static DatabaseInitializeResultModel created(boolean databaseCreated, String message) {
        DatabaseInitializeResultModel model = new DatabaseInitializeResultModel();
        model.connected = true;
        model.databaseCreated = databaseCreated;
        model.message = message;
        return model;
    }
}
