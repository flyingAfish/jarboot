# P7 业务目录仿真脚本

> 本 README 使用测试地址与占位密码：`192.0.2.x` 为 RFC 5737 测试地址，远端密码以占位符表示。

用于在 test-node-02 / test-node-03 上复现“每台机器 3 个业务目录、每天一个 JSONL”的接入验收。

## 用法

```bash
# 1) 生成本地数据：./business-data/<host>/{test_a,test_b,test_c}/YYYY-MM-DD.jsonl
python gen_business_stats.py

# 2) 上传到远端目录：/opt/jarboot/workspace/syncho_<prefix>_stat/
python upload_business_stats.py 192.0.2.51 ./business-data/test-node-02
python upload_business_stats.py 192.0.2.52 ./business-data/test-node-03
```

- `gen_business_stats.py`：2026-12-01 起每天一个文件，00:00 起每分钟一条快照（今天只生成到当前分钟）；两台机器、三个前缀流量系数不同，`consumeSuccess` 按每分钟 86%–95% 逐分钟累加，保证约 10% 稳定滞后。
- `upload_business_stats.py`：单连接批量 SFTP，按前缀写入对应目录。
- 远端默认 `root/<TEST_PASSWORD>`，如环境不同请改脚本顶部常量。

## 接入顺序

1. 页面/接口建 6 个 SFTP 目录（`format=JSONL`、`counterMode=CUMULATIVE`、`scanIntervalSec=15`），先保持停用；
2. 上传 54 个文件；
3. 只启用、不手工 `sync`，等扫描线程完成首轮解析；
4. 校验 `kafka_topic_minute`（每节点 6 Topic、约 7.6 万行）与 `/stats/overview?node=...`。

> 不要在同一目录“启用 + 立即同步”并行执行：扫描线程与手工同步会并发写同一批分钟行，导致消费增量失真。
