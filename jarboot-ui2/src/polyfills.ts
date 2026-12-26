/**
 * 旧版浏览器运行时补丁。
 *
 * ES Module 的 import 会先于当前模块体执行，因此本文件必须在 main.ts
 * 的第一条 import 中引入，且放在 Vue/Pinia/Element Plus 等依赖之前。
 *
 * 语法降级由 Vite build.target 处理；这里只补构建不会自动注入的运行时 API。
 * 当前 Kafka 监控主路径在 Chromium/Edge 80、Firefox 72 上仅发现 Object.hasOwn 缺口。
 */

if (typeof (Object as any).hasOwn !== 'function') {
  Object.defineProperty(Object, 'hasOwn', {
    value: function hasOwn(obj: unknown, prop: PropertyKey): boolean {
      return Object.prototype.hasOwnProperty.call(Object(obj), prop);
    },
    writable: true,
    configurable: true,
  });
}
