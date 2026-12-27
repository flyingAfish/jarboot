package io.github.majianzheng.jarboot.plugin.kafka.model.ingest;

/**
 * 采集源上的一个文件条目。只保留排查与排序需要的元数据，不缓存内容。
 */
public class FileEntry {
    /** 配置或数据文件路径。 */
    public final String path;
    /** 文件大小（字节）。 */
    public final long size;
    /** 文件修改时间（毫秒时间戳）。 */
    public final long mtime;

   /** 创建 {@link FileEntry} 实例。 */
    public FileEntry(String path, long size, long mtime) {
        this.path = path;
        this.size = size;
        this.mtime = mtime;
    }

    /** {@inheritDoc} */
    @Override
    public String toString() {
        return path + "(" + size + "B," + mtime + ")";
    }
}
