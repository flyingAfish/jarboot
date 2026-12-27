package io.github.majianzheng.jarboot.plugin.kafka.client.file;


import io.github.majianzheng.jarboot.plugin.kafka.server.SourceScanner;
import io.github.majianzheng.jarboot.plugin.kafka.model.ingest.FileEntry;
import java.io.File;
import java.io.FileInputStream;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.regex.Pattern;

/**
 * 本机目录 / 共享挂载读取。NFS、SMB 挂到本机后走同一实现。
 */
public class LocalFileSource implements FileSource {
    private static final int MAX_DEPTH = 3;
    private final String rootDir;
    private final Pattern glob;
    private final boolean recursive;

   /** 创建 {@link LocalFileSource} 实例。 */
    public LocalFileSource(String rootDir, String glob, boolean recursive) {
        this.rootDir = rootDir;
        this.glob = SourceScanner.globToPattern(glob);
        this.recursive = recursive;
    }

    /** {@inheritDoc} */
    @Override
    public List<FileEntry> list() throws Exception {
        Path root = Paths.get(rootDir);
        if (!Files.isDirectory(root)) {
            throw new IllegalStateException("目录不存在或不可读: " + rootDir);
        }
        List<FileEntry> entries = new ArrayList<>();
        Files.walk(root, recursive ? MAX_DEPTH : 1)
            .filter(Files::isRegularFile)
            .filter(path -> glob.matcher(path.getFileName().toString()).matches())
            .forEach(path -> {
                File file = path.toFile();
                // 跳过临时文件，业务侧"临时文件 + rename"写入时不会读到半个 JSON
                String name = file.getName();
                if (name.startsWith(".") || name.endsWith(".tmp") || name.endsWith(".part")) {
                    return;
                }
                entries.add(new FileEntry(file.getAbsolutePath(), file.length(), file.lastModified()));
            });
        entries.sort(Comparator.comparingLong((FileEntry entry) -> entry.mtime).thenComparing(entry -> entry.path));
        return entries;
    }

    /** {@inheritDoc} */
    @Override
    public InputStream open(String path) throws Exception {
        return new FileInputStream(path);
    }

    /** {@inheritDoc} */
    @Override
    public String describe() {
        return "本地目录 " + rootDir;
    }
}
