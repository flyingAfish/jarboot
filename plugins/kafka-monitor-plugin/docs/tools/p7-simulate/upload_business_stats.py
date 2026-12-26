# -*- coding: utf-8 -*-
"""把本地 business-data/<host> 下的 ydf/gtt/hhy 目录批量上传到远端六个目录。"""
import os
import sys
import paramiko

USER = "root"
PWD = "123456"
PREFIXES = ["ydf", "gtt", "hhy"]


def main(host, local_root, remote_root="/opt/jarboot/workspace"):
    cli = paramiko.SSHClient()
    cli.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    cli.connect(host, username=USER, password=PWD, timeout=15)
    sftp = cli.open_sftp()
    uploaded = 0
    total = 0
    try:
        for prefix in PREFIXES:
            src = os.path.join(local_root, prefix)
            dst = f"{remote_root}/syncho_{prefix}_stat"
            for name in sorted(os.listdir(src)):
                if not name.endswith(".jsonl"):
                    continue
                local = os.path.join(src, name)
                sftp.put(local, f"{dst}/{name}")
                uploaded += 1
                total += os.path.getsize(local)
        print(f"UPLOADED={uploaded} BYTES={total} HOST={host}")
    finally:
        sftp.close()
        cli.close()


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
