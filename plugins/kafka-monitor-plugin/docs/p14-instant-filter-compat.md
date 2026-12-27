# P14 Kafka Admin 筛选即时刷新与旧浏览器兼容修复

## 1. 本次范围

- Kafka Admin 下 Topics、消费者组、Topic 消费情况页签的筛选控件，在输入、清除、回车、选中、翻页或切换开关后立即刷新。
- 保留原有“查询”按钮，用于显式手动查询。
- 修复消费筛选清除时 Element Plus 将值置为 `undefined` 导致的 `.trim()` 异常和不刷新问题。
- 合并同一次清除、数字按钮操作产生的重复事件请求。
- 锁定插件前端构建目标，并补充旧浏览器不支持的 CSS 颜色函数兜底。

集群新增、编辑、删除等录入表单不属于筛选场景，仍保持用户提交后再请求，避免边输入边保存。

## 2. 修改文件

### 前端

- `frontend/src/views/AdminView.vue`
  - Topics 搜索框：
    - 输入停止 350ms 后自动查询。
    - 清除、回车立即查询。
    - “仅异常”“包含内部 Topic”状态变化立即查询。
    - 保留“查询”按钮。
  - 消费者组：
    - Group ID、订阅 Topic 输入停止 350ms 后自动查询。
    - 清除、回车立即查询。
    - 状态下拉清除或选择后立即查询。
    - 保留“查询”按钮。
  - Topic 消费情况：
    - Topic、消费者组下拉选择或清除后立即查询。
    - Topic-only、Group-only、Topic + Group 组合筛选继续沿用最新采集批次口径。
    - “全部分区”开关立即刷新趋势。
    - TopN 输入防抖刷新；数字按钮的 `change/input` 连续事件合并为一次趋势请求。
    - 下拉清除值固定为空字符串，并对所有筛选值读取增加空值兜底，避免 `undefined.trim()`。
    - 同一事件循环内的 `change/clear` 合并为一次消费明细请求。
  - 列表请求保留递增请求序号，慢响应不会覆盖新筛选结果。
  - 切换集群或卸载组件时清理防抖定时器。
  - `color-mix()` 前增加静态颜色兜底，旧浏览器使用半透明绿色边框和背景；支持 `color-mix()` 的现代浏览器仍使用主题变量动态混色。

- `../../jarboot-ui2/vite.kafka-plugin.config.ts`
  - 增加插件构建目标：
    - `chrome80`
    - `edge80`
    - `firefox72`
  - 同步设置 `cssTarget`。

### 构建产物与部署

- 已重新生成：
  - `src/main/resources/page/index.js`
  - `src/main/resources/page/index.css`
- 已重新打包：
  - `target/kafka-monitor-plugin.jar`
- 已复制到本地 Jarboot：
  - `plugins/server/kafka-monitor-plugin.jar`
  - `fe/kafka-monitor-plugin/index.js`
  - `fe/kafka-monitor-plugin/index.css`

本轮没有修改 Java 业务代码。

## 3. 自动化与接口验证

### 3.1 后端测试

执行：

```bash
mvn -f plugins/kafka-monitor-plugin/pom.xml test
```

结果：

```text
Tests run: 22, Failures: 0, Errors: 0, Skipped: 0
BUILD SUCCESS
```

### 3.2 前端构建

执行：

```bash
npm --prefix jarboot-ui2 run build:plugin-kafka
```

结果：

```text
✓ 36 modules transformed
index.css   19.98 kB
index.js   113.95 kB
built successfully
```

### 3.3 现代 Chromium 内核浏览器实测

本地 Jarboot 重启后，通过内置浏览器对 `http://127.0.0.1:9899` 进行了真实页面操作和网络请求核对。

Topics：

- 输入 `test` 后自动请求：

```text
GET /admin/clusters/hadoop02/topics?keyword=test&onlyUnhealthy=false&includeInternal=false&page=1&pageSize=50
```

- 清空后自动恢复 `keyword=`。
- “仅异常”和“包含内部 Topic”分别立即发出 `onlyUnhealthy=true`、`includeInternal=true` 请求。

消费者组：

- Group ID 输入 `real` 后自动请求。
- Topic 输入 `test_topic` 后自动组合查询。
- 状态选择 `Empty` 后立即携带 `state=Empty` 查询。

Topic 消费情况：

- 默认展示最新采集批次的 4 条分区明细，总 Lag 为 49。
- 仅选择 `func-real-a`：

```text
GET /consumption/latest?topic=&group=func-real-a&limit=2000
```

页面仅显示该组 P1 明细。

- 追加 `test_topic` 后：

```text
GET /consumption/latest?topic=test_topic&group=func-real-a&limit=2000
GET /consumption/test_topic/trend?group=func-real-a&...&showAll=true
```

- 清除 Group 后只产生一次空 Group 查询，并恢复最新批次全部 4 条明细。
- Topic + `func-accept-group` 组合下：
  - 取消“全部分区”立即请求 `showAll=false`。
  - TopN 从 8 调整到 9 时只产生一次 `topN=9&showAll=false` 趋势请求。
  - 清除 Topic 后进入 Group-only，显示 `func-accept-group` 的 P1/P2 两条明细。
- 点击“查询”按钮仍会手动发出一次当前条件请求。

## 4. 旧浏览器兼容说明

### 4.1 已完成的插件侧处理

- 插件自身 JS/CSS 构建目标已降到 2020 年前后的 Chrome/Edge/Firefox 版本。
- 扫描插件源码后，未发现 `replaceAll`、`at()`、`Object.hasOwn`、`findLast`、`structuredClone` 等明显更新的内置 API；`flatMap`、`ResizeObserver` 在目标版本范围内可用。
- 对 Chrome 111+ 才支持的 CSS `color-mix()` 增加了旧浏览器静态兜底。

### 4.2 便携旧内核实测

已将官方/官方快照浏览器下载到临时目录，不覆盖本机浏览器：

- Chromium `80.0.3987.0`（Puppeteer 对应快照 `722234`）。
- Chromium `85.0.4182.0`（Puppeteer 对应快照 `782078`）。
- Firefox `72.0` 中文便携安装目录。
- geckodriver `0.26.0`。

自动化脚本位于：

```text
D:\tmp\old-browsers\automation\check-chrome80.js
D:\tmp\old-browsers\automation\check-firefox72.js
```

#### Chromium 80

访问 `/#/kafka_monitor` 后白屏，宿主入口包直接报错：

```text
SyntaxError: Unexpected token '='
index-Be7-m4oR.js:2:16499
```

对应压缩代码为：

```js
o ||= new ar;
```

逻辑赋值运算符 `||=` 需要 Chrome/Edge 85+，因此 Chrome 80、Edge 80 无法解析宿主包，插件代码尚未开始加载。

截图：`docs/p14-screenshots/chromium80-blank.png`。

#### Firefox 72

Firefox 72 同样白屏，geckodriver 日志给出同一语法阻断：

```text
JavaScript error: index-Be7-m4oR.js, line 2:
SyntaxError: expected expression, got '='
```

截图：`docs/p14-screenshots/firefox72-blank.png`。

#### Chromium 85

Chromium 85 可以解析 `||=`，但首次登录后的路由初始化被以下运行时错误中断：

```text
TypeError: Object.hasOwn is not a function
    at Tm (index-Be7-m4oR.js:30:33502)
    at Proxy.setCurrentUser (...)
```

`Object.hasOwn` 需要 Chrome/Edge 93+、Firefox 92+。该调用来自宿主运行时，而不是 Kafka 插件包。

为继续探测后续兼容问题，仅在自动化浏览器页面初始化阶段临时注入：

```js
if (!Object.hasOwn) {
  Object.hasOwn = function (obj, prop) {
    return Object.prototype.hasOwnProperty.call(Object(obj), prop);
  };
}
```

注入后 Chromium 85 实测结果：

- 登录、`getCurrentUser`、头像、插件列表、插件 i18n、`index.js/index.css` 均加载成功。
- Kafka 监控概览正常渲染，统计卡片、速率曲线和 Topic 表格可见。
- 进入 Kafka Admin 后，Topics 角标为 14。
- 在 Topic 搜索框输入 `test`，停止输入约 350ms 后自动发出：

```text
GET /api/jarboot/plugin-kafka/admin/clusters/hadoop02/topics
    ?keyword=test&onlyUnhealthy=false&includeInternal=false
    &page=1&pageSize=50
```

接口返回 200，表格筛选为 1 行。

截图：

- `docs/p14-screenshots/chromium85-final.png`
- `docs/p14-screenshots/chromium85-topic-search.png`

### 4.3 宿主侧最小修复与原生复测

Kafka 插件自身已经设置 `chrome80/edge80/firefox72` 构建目标，但页面运行在 Jarboot 宿主内，Vue、Vue Router、Pinia、Element Plus、ECharts 和业务宿主包均由 `jarboot-ui2` 提供。当前宿主 `vite.config.ts` 未设置 `build.target`，也未配置完整 legacy 构建，因此只改插件不能让 Chrome 80、Edge 80、Firefox 72 运行。

经确认后已实施 Chromium 85 档位的最小运行时修复：

- 新增 `jarboot-ui2/src/polyfills.ts`，提供 `Object.hasOwn` 兜底。
- 在 `jarboot-ui2/src/main.ts` 第一行业务 import 之前引入 `./polyfills`，确保 Vue/Pinia 等依赖执行前补丁已生效。
- 执行 `npm --prefix jarboot-ui2 run build-only`，构建成功。
- 将 `jarboot-ui2/dist` 复制到 `packaging/target/jarboot-bin/jarboot/fe/jarboot/`，新入口为 `assets/index-BwtRffHG.js`。

随后使用 Chromium `85.0.4182.0` 复测，自动化脚本通过 `INJECT_TEST_POLYFILL=0` 关闭临时注入，只验证宿主产物自带补丁：

- Kafka 监控页正常渲染，默认表格 7 行。
- `exceptionDetails=0`、页面错误为空、失败请求为 0。
- 进入 Kafka Admin → Topics，角标为 14。
- 输入 `test` 后自动请求 `keyword=test`，接口 200，表格 1 行。

截图：

- `docs/p14-screenshots/chromium85-native-final.png`
- `docs/p14-screenshots/chromium85-native-topic-search.png`

该补丁不能解决 Chrome 80、Edge 80、Firefox 72 无法解析 `||=` 等 ES2021 语法的问题。严格支持 2020 年初版本还需要评估宿主构建降级、依赖转译、core-js 与 `@vitejs/plugin-legacy`，属于全局宿主构建改造。Edge 80/85 未单独安装实测，其中 Edge 85 与 Chromium 85 同内核，Edge 80 与 Chromium 80 同内核。

### 4.4 最小补丁后的 Chrome 80 / Firefox 72 复测

部署 `Object.hasOwn` 补丁后的宿主入口为 `assets/index-BwtRffHG.js`。使用无额外测试 polyfill 的自动化脚本重新复测：

| 浏览器 | 页面结果 | 首个阻断错误 |
| --- | --- | --- |
| Chromium `80.0.3987.0` | `#app` 内容长度 0，无登录框、无 Kafka 页面、无表格 | `SyntaxError: Unexpected token '='`，`index-BwtRffHG.js:1:16499` |
| Firefox `72.0` | `#app` 内容长度 0，无登录框、无 Kafka 页面、无表格 | `SyntaxError: expected expression, got '='`，`index-BwtRffHG.js` 第 2 行 |

Chromium 80 压缩代码对应位置仍包含逻辑赋值语句：

```js
o ||= new ar;
```

这是语法解析阶段错误，发生在任何运行时 polyfill、登录请求或 Kafka 插件加载之前。因此当前无法在 Chrome/Edge 80、Firefox 72 上执行 Kafka Admin 控件、消费筛选、SFTP 或 MySQL 页面级功能验收；这些功能在现代 Chromium 和 Chromium 85 上的结果不能外推为 Chrome 80/Firefox 72 已通过。

复测截图：

- `docs/p14-screenshots/chromium80-retest-blank.png`
- `docs/p14-screenshots/firefox72-retest-blank.png`

本机当前 Edge 版本为 `146.0.3856.109`，未安装 Edge 80。Microsoft 官方企业下载页的公开旧版本列表未提供可直接下载的 Edge 80 离线包；Edge 80 与 Chromium 80 同属 Chromium 80 内核，语法支持边界一致，但本轮不把 Chromium 80 结果表述为真实 Edge 80 安装实测。

### 4.5 最小构建降级实验

为验证是否可以不引入完整 `@vitejs/plugin-legacy`，使用临时输出目录执行：

```bash
npm --prefix jarboot-ui2 run build-only -- \
  --target es2019 \
  --outDir dist-es2019-test \
  --emptyOutDir
```

实验包主入口为 `assets/index-C2mI3PSj.js`。静态扫描确认：

- `||=`、`&&=`、`??=` 等 ES2021 语法已降级，主包未再发现逻辑赋值运算符。
- 命名捕获组等正则特性未发现。
- Element Plus 按钮组件中仍有一个 Firefox 72 不支持的 Unicode 属性正则：

```js
/^\p{Unified_Ideograph}{2}$/u
```

该正则只用于判断两个中文字符之间是否自动插入空格。实验部署时将其定点替换为常用 CJK 区间：

```js
/^[一-鿿]{2}$/u
```

- 懒加载的 `addon-search-*.js` 中还存在 `/\p{Control}/u`，属于终端搜索插件；Kafka 监控页面不会加载该 chunk。若要求整个宿主所有懒加载页面都兼容 Firefox 72，需要在正式构建转换中一并处理。

运行时仍需 `Object.hasOwn` 补丁。实验中未修改正式源码入口，而是通过部署目录中的临时 `polyfill-old-browser.js` 或自动化初始化注入验证。

实测结果：

| 浏览器 | 结果 |
| --- | --- |
| Chromium 80 | 登录、Kafka 监控页、Kafka Admin、Topics 自动筛选均通过；默认监控表 7 行，Topics 角标 14，输入 `test` 后请求 200 且结果 1 行，无页面异常。 |
| Firefox 72 | 替换上述正则并加载 `Object.hasOwn` 补丁后，登录、Kafka 监控页、Kafka Admin、Topics 自动筛选均通过；默认监控表 7 行，Topics 角标 14，输入 `test` 后请求 URL 包含 `keyword=test`，结果 1 行，无应用 JS 错误。 |

截图：

- `docs/p14-screenshots/chromium80-es2019-topic-search.png`
- `docs/p14-screenshots/firefox72-es2019-kafka.png`
- `docs/p14-screenshots/firefox72-es2019-topic-search.png`

由此确认最小正式改造范围为：

1. 在 `jarboot-ui2/vite.config.ts` 显式设置保守构建目标（实验使用 `es2019`，正式可改为 `chrome80`、`edge80`、`firefox72` 目标集合）和 CSS 目标。
2. 恢复 `src/polyfills.ts`，并在 `src/main.ts` 第一条业务 import 前引入。
3. 增加一个很小的构建期字符串转换，处理 Element Plus 的 `\p{Unified_Ideograph}` 正则；若覆盖终端搜索懒加载 chunk，再处理 `\p{Control}`。
4. 重新构建部署，并对 Kafka Admin 的 Groups、消费情况、采集配置等剩余页签做旧内核回归。

该方案不生成 SystemJS legacy 双包，也不引入完整 core-js；优点是改动小、产物增量低，边界是只覆盖当前实际扫描到的语法/API，后续升级依赖可能引入新的旧内核不支持特性。

### 4.6 正式落地与无注入回归

已按确认方案修改正式源码：

- `jarboot-ui2/vite.config.ts`
  - 增加 `build.target = 'es2019'`。
  - 增加 `build.cssTarget = ['chrome80', 'edge80', 'firefox72']`。
  - 增加构建期正则兼容转换，处理 `\p{Unified_Ideograph}` 与懒加载终端搜索 chunk 中的 `\p{Control}`。
- `jarboot-ui2/src/polyfills.ts`：提供 `Object.hasOwn` 兜底。
- `jarboot-ui2/src/main.ts`：第一条业务 import 前引入 `./polyfills`。
- `CHANGELOG.md`：记录本次旧内核兼容优化。

正式构建入口：

```text
assets/index-DL-Lw3g3.js
assets/index-DrhrjNub.css
```

构建后静态校验：

- 主包逻辑赋值运算符数量为 0。
- 全量 JS chunk 未再扫描到本次识别的 Unicode 属性正则、命名组等新正则特性。
- `Object.hasOwn` polyfill 已内联到主包。
- 已复制到 `packaging/target/jarboot-bin/jarboot/fe/jarboot/`，临时 `polyfill-old-browser.js` 引用和文件已移除。

自动化测试均关闭测试脚本注入：

| 浏览器 | 结果 |
| --- | --- |
| Chromium `80.0.3987.0` | Kafka 监控页 7 行；Kafka Admin/Topics 角标 14；输入 `test` 后请求 200，筛选 1 行；异常 0、失败请求 0。 |
| Firefox `72.0` | 登录 200；Kafka 监控页 7 行；Kafka Admin/Topics 角标 14；输入 `test` 后请求包含 `keyword=test`，筛选 1 行；无应用 JS 错误。 |
| Chromium `85.0.4182.0` | 同样通过，异常 0、失败请求 0、筛选 1 行。 |

截图：

- `docs/p14-screenshots/chromium80-final-topic-search.png`
- `docs/p14-screenshots/firefox72-final-kafka.png`
- `docs/p14-screenshots/firefox72-final-topic-search.png`

Edge 80 未单独安装实测；它与 Chromium 80 同内核，语法和上述 Chromium 回归结论适用，但不等同于真实 Edge 安装包验收。本轮旧内核交互覆盖监控首页与 Kafka Admin Topics 即时筛选；Groups、消费情况和采集配置的业务逻辑已在现代 Chromium 中完成回归，未在旧内核逐项点击。

## 5. 关键问题记录

Element Plus 单选下拉清除时的实际值不是空字符串，而是 `undefined`。原逻辑直接执行：

```ts
lagTopic.value.trim()
lagGroup.value.trim()
```

会在清除后的自动查询中抛出：

```text
TypeError: Cannot read properties of undefined (reading 'trim')
```

最终修复同时使用：

- 模板属性 `:value-on-clear="''"`。
- 读取时 `String(value ?? '').trim()` 兜底。
- `change/clear` 微任务合并，避免一次清除触发重复查询。

## 6. 部署状态

- 本地服务：`http://127.0.0.1:9899`
- 集群：`hadoop02`
- 最新验证采集批次：`2026-12-26 18:35:00`
- 部署 JAR：`packaging/target/jarboot-bin/jarboot/plugins/server/kafka-monitor-plugin.jar`
- 插件外部静态资源：`packaging/target/jarboot-bin/jarboot/fe/kafka-monitor-plugin/`
- 宿主外部静态资源：`packaging/target/jarboot-bin/jarboot/fe/jarboot/`
- 宿主入口产物：`assets/index-DL-Lw3g3.js`
- Chromium 80、Firefox 72、Chromium 85 正式包复测结果：Kafka 首页与 Topics 即时筛选均通过。
