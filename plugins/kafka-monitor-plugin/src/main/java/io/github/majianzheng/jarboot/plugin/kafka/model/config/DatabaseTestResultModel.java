package io.github.majianzheng.jarboot.plugin.kafka.model.config;

import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * MySQL 表单连接测试结果。
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public class DatabaseTestResultModel {
    /** 是否连接成功。 */
    public boolean connected;
    /** 数据库是否已存在。 */
    public Boolean databaseExists;
    /** 数据库版本。 */
    public String version;
    /** 提示信息。 */
    public String message;

    /** ok。 */
    public static DatabaseTestResultModel ok(String version, boolean databaseExists, String message) {
        DatabaseTestResultModel model = new DatabaseTestResultModel();
        model.connected = true;
        model.version = version;
        model.databaseExists = databaseExists;
        model.message = message;
        return model;
    }

    /** fail。 */
    public static DatabaseTestResultModel fail(String message) {
        DatabaseTestResultModel model = new DatabaseTestResultModel();
        model.connected = false;
        model.databaseExists = false;
        model.message = message;
        return model;
    }
}
