/**
 * 控制台 SDK（window.Jarboot）的唯一取数口。
 *
 * 构建时 vue 被 external 到 Jarboot.vue；Element Plus 组件由宿主全局注册，模板直接用 <el-*>，
 * 命令式 API 与请求封装从这里取，保证与控制台同一份 Vue / 登录态 / 主题。
 * 详见 jarboot-ui2/src/common/plugin-sdk.ts。
 */
/* eslint-disable @typescript-eslint/no-explicit-any */

export const PLUGIN_ID = 'kafka-monitor-plugin';

const sdk: any = (typeof window !== 'undefined' ? (window as any).Jarboot : undefined) || {};

/** 同源请求封装：自动带登录态，按 code/msg/data 解包，code!==0 自动弹错并 reject */
export const Request: any = sdk.request;

export const ElMessage: any = sdk.elementPlus ? sdk.elementPlus.ElMessage : undefined;
export const ElMessageBox: any = sdk.elementPlus ? sdk.elementPlus.ElMessageBox : undefined;

/** 读取 page/i18n/<locale>.json；必须在 setup() 内调用 */
export const usePluginMessages: any = sdk.usePluginMessages;

/** 显式注册组件（与 Vite IIFE 的 window.JarbootPlugin.default 双通道，任一命中即可） */
export function registerSelf(component: unknown): void {
  try {
    if (typeof sdk.registerPlugin === 'function') {
      sdk.registerPlugin(PLUGIN_ID, component);
    }
  } catch (e) {
    // 宿主也支持读取默认导出，注册失败不阻断脚本执行
    console.warn(`[${PLUGIN_ID}] registerPlugin failed`, e);
  }
}
