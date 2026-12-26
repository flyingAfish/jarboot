/**
 * kafka-monitor-plugin 前端入口。
 *
 * 两种注册通道（宿主 plugin-page.vue 任一命中即可）：
 *   1. 构建为 IIFE（name=JarbootPlugin）后，宿主读取 window.JarbootPlugin.default；
 *   2. 显式调用 Jarboot.registerPlugin('kafka-monitor-plugin', App)。
 */
import App from './App.vue';
import { registerSelf } from './sdk';

registerSelf(App);

export default App;
