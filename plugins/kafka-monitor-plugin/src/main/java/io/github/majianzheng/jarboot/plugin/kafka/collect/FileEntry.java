package io.github.majianzheng.jarboot.plugin.kafka.collect;

/**
 * 采集源上的一个文件条目。只保留排查与排序需要的元数据，不缓存内容。
 */
public class FileEntry {
    public final String path;
    public final long size;
    public final long mtime;

    public FileEntry(String path, long size, long mtime) {
        this.path = path;
        this.size = size;
        this.mtime = mtime;
    }

    @Override
    public String toString() {
        return path + "(" + size + "B," + mtime + ")";
    }
}
