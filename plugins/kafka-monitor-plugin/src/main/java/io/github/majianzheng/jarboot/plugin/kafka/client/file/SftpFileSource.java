package io.github.majianzheng.jarboot.plugin.kafka.client.file;


import io.github.majianzheng.jarboot.plugin.kafka.server.SourceScanner;
import io.github.majianzheng.jarboot.plugin.kafka.model.ingest.FileEntry;
import com.jcraft.jsch.ChannelSftp;
import com.jcraft.jsch.JSch;
import com.jcraft.jsch.Session;
import com.jcraft.jsch.SftpATTRS;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Properties;
import java.util.Vector;
import java.util.regex.Pattern;

/**
 * SFTP 采集源（跨机器主方案）。每次列目录/读文件建立一个 Session，读完即关闭，
 * 不在请求线程里长期持有连接。
 */
public class SftpFileSource implements FileSource {
    private static final int MAX_DEPTH = 3;
    private static final int CONNECT_TIMEOUT_MS = 10_000;
    private static final int READ_TIMEOUT_MS = 60_000;

    private final String host;
    private final int port;
    private final String username;
    private final String authType;
    private final String password;
    private final String privateKeyPath;
    private final String passphrase;
    private final String remoteDir;
    private final boolean recursive;
    private final String hostKeyCheck;
    private final String knownHostsPath;
    private final Pattern glob;

    /** SftpFileSource 方法。 */
    public SftpFileSource(String host, int port, String username, String authType, String password,
                          String privateKeyPath, String passphrase, String remoteDir, String glob,
                          boolean recursive, String hostKeyCheck, String knownHostsPath) {
        this.host = host;
        this.port = port <= 0 ? 22 : port;
        this.username = username;
        this.authType = authType == null ? "PASSWORD" : authType;
        this.password = password;
        this.privateKeyPath = privateKeyPath;
        this.passphrase = passphrase;
        this.remoteDir = remoteDir;
        this.recursive = recursive;
        this.hostKeyCheck = hostKeyCheck == null ? "ACCEPT_NEW" : hostKeyCheck;
        this.knownHostsPath = knownHostsPath;
        this.glob = SourceScanner.globToPattern(glob);
    }

    /** session。 */
    private Session session() throws Exception {
        JSch jsch = new JSch();
        if ("PRIVATE_KEY".equalsIgnoreCase(authType)) {
            if (privateKeyPath == null || privateKeyPath.isBlank()) {
                throw new IllegalStateException("私钥路径为空");
            }
            if (passphrase == null || passphrase.isEmpty()) {
                jsch.addIdentity(privateKeyPath);
            } else {
                jsch.addIdentity(privateKeyPath, passphrase);
            }
        }
        if (knownHostsPath != null && !knownHostsPath.isBlank()) {
            jsch.setKnownHosts(knownHostsPath);
        }
        Session session = jsch.getSession(username, host, port);
        if ("PASSWORD".equalsIgnoreCase(authType)) {
            session.setPassword(password == null ? "" : password);
        }
        Properties config = new Properties();
        if ("STRICT".equalsIgnoreCase(hostKeyCheck)) {
            config.put("StrictHostKeyChecking", "yes");
        } else {
            config.put("StrictHostKeyChecking", "no");
        }
        session.setConfig(config);
        session.setTimeout(READ_TIMEOUT_MS);
        session.connect(CONNECT_TIMEOUT_MS);
        return session;
    }

    /** {@inheritDoc} */
    @Override
    public List<FileEntry> list() throws Exception {
        Session session = null;
        ChannelSftp channel = null;
        try {
            session = session();
            channel = (ChannelSftp) session.openChannel("sftp");
            channel.connect(CONNECT_TIMEOUT_MS);
            List<FileEntry> entries = new ArrayList<>();
            walk(channel, remoteDir, 1, entries);
            entries.sort(Comparator.comparingLong((FileEntry entry) -> entry.mtime).thenComparing(entry -> entry.path));
            return entries;
        } finally {
            if (channel != null) {
                channel.disconnect();
            }
            if (session != null) {
                session.disconnect();
            }
        }
    }

    /** walk。 */
    @SuppressWarnings("unchecked")
    private void walk(ChannelSftp channel, String dir, int depth, List<FileEntry> entries) throws Exception {
        Vector<ChannelSftp.LsEntry> list = channel.ls(dir);
        for (ChannelSftp.LsEntry entry : list) {
            String name = entry.getFilename();
            if (".".equals(name) || "..".equals(name) || name.startsWith(".")) {
                continue;
            }
            String path = dir.endsWith("/") ? dir + name : dir + "/" + name;
            SftpATTRS attrs = entry.getAttrs();
            if (attrs.isDir()) {
                if (recursive && depth < MAX_DEPTH) {
                    walk(channel, path, depth + 1, entries);
                }
                continue;
            }
            if (name.endsWith(".tmp") || name.endsWith(".part")) {
                continue;
            }
            if (!glob.matcher(name).matches()) {
                continue;
            }
            entries.add(new FileEntry(path, attrs.getSize(), attrs.getMTime() * 1000L));
        }
    }

    /** {@inheritDoc} */
    @Override
    public InputStream open(String path) throws Exception {
        Session session = session();
        ChannelSftp channel = (ChannelSftp) session.openChannel("sftp");
        channel.connect(CONNECT_TIMEOUT_MS);
        InputStream raw = channel.get(path);
        // 流读完关闭通道与会话；扫描器只读一个文件，未读完也会在 finally 里关闭
        return new FilterInputStream(raw) {
            /** {@inheritDoc} */
            @Override
            public void close() throws IOException {
                try {
                    super.close();
                } finally {
                    channel.disconnect();
                    session.disconnect();
                }
            }
        };
    }

    /** {@inheritDoc} */
    @Override
    public String describe() {
        return "SFTP " + username + "@" + host + ":" + port + remoteDir;
    }

    /** {@inheritDoc} */
    @Override
    public String toString() {
        return describe();
    }
}
