package io.github.majianzheng.jarboot.plugin.kafka.client.file;


import io.github.majianzheng.jarboot.plugin.kafka.model.ingest.FileEntry;
import java.io.InputStream;
import java.util.List;

/**
 * 采集源抽象：本机目录、共享挂载、SFTP 都实现这一层。
 *
 * <p>文件内容按需打开流读取，扫描器负责游标与解析，源本身不保存状态。</p>
 */
public interface FileSource {
    /** 列出目录下匹配 glob 的文件，按 mtime、path 升序。 */
    List<FileEntry> list() throws Exception;

    /** 打开文件流；调用方关闭流即释放底层连接。 */
    InputStream open(String path) throws Exception;

    /** 最近一次操作的描述，用于错误提示。 */
    String describe();

    /** 关闭。 */
    default void close() {
        // 默认无长连接，SFTP 实现里在流关闭时释放 session
    }
}
