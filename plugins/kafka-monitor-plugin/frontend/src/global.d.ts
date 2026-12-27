/**
 * 插件运行在控制台宿主内：window.Jarboot 由 jarboot-ui2 的 plugin-sdk 注入。
 * 构建期不做类型检查阻断（vite 仅转译），这里保留最小全局声明供编辑器提示。
 */
export {};

declare global {
  interface Window {
    Jarboot?: {
      /** vue。 */
      vue: typeof import('vue');
      /** request。 */
      request: any;
      /** element Plus。 */
      elementPlus: any;
      /** icons。 */
      icons: any;
      /** stores。 */
      stores: any;
      /** use Plugin Messages。 */
      usePluginMessages: any;
      /** register Plugin。 */
      registerPlugin: (name: string, component: unknown) => void;
    };
    /** Jarboot Plugin。 */
    JarbootPlugin?: { default: unknown } | unknown;
  }
}
