# 前端 mock 数据

`mock-data.js` 从 `docs/prototype` 提取，包含：

- Topic 基础信息与失败数；
- 两台节点及消费占比权重；
- Kafka Admin 的三个集群、Broker、Topic、消费者组；
- Topic 名称池（用于把少量 Topic 扩到集群声明的总数）；
- 消费者组名称池与 Lag 曲线调色板。

页面入口 `index.html` 先加载本文件，再加载 `assets/app.js`。接入后端后，把 `app.js` 中的数据读取替换为接口请求，并删除本目录即可。

注意：当前分钟曲线仍由 `app.js` 基于这些参数模拟生成，不是真实上报数据。
