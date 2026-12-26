/**
 * 插件运行在控制台宿主内：window.Jarboot 由 jarboot-ui2 的 plugin-sdk 注入。
 * 构建期不做类型检查阻断（vite 仅转译），这里保留最小全局声明供编辑器提示。
 */
export {};

declare global {
  interface Window {
    Jarboot?: {
      vue: typeof import('vue');
      request: any;
      elementPlus: any;
      icons: any;
      stores: any;
      usePluginMessages: any;
      registerPlugin: (name: string, component: unknown) => void;
    };
    JarbootPlugin?: { default: unknown } | unknown;
  }
}
