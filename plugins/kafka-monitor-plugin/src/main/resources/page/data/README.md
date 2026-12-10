# 演示数据（仅原型与本地种子）

`mock-data.js` 只用于 `docs/prototype` 原型预览和 `scripts/generate-seed.mjs` 生成联调种子数据，**不再由插件运行页加载**。

插件页 `index.html` 现在只加载 `data/api-data.js`，由它请求 `/api/jarboot/plugin-kafka/bootstrap` 获取真实的 MySQL 数据；接口不可用时页面进入错误态并允许重试、编辑配置，不会展示本文件中的演示数据。

因此不要把 `mock-data.js` 重新引入运行时页面，也不要用它冒充业务数据。
