package io.github.majianzheng.jarboot.plugin.kafka.dao;

import org.springframework.stereotype.Repository;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * 首次接入 MySQL 时使用的库级管理 SQL。连接由初始化服务按“服务连接/目标库连接”分别创建。
 */
@Repository
public class DatabaseAdminDao {
    /** 数据库是否存在。 */
    public boolean databaseExists(Connection connection, String databaseName) throws SQLException {
        try (PreparedStatement ps = connection.prepareStatement(
                "SELECT 1 FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = ? LIMIT 1")) {
            ps.setString(1, databaseName);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    /** createDatabase 方法。 */
    public void createDatabase(Connection connection, String databaseName,
                               String charset, String collation) throws SQLException {
        String sql = "CREATE DATABASE IF NOT EXISTS `" + databaseName + "` CHARACTER SET "
            + charset + " COLLATE " + collation;
        try (Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }
}
