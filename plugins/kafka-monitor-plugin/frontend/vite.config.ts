import { fileURLToPath, URL } from 'node:url';
import { defineConfig } from 'vite';
import vue from '@vitejs/plugin-vue';

/**
 * Kafka 监控插件前端构建配置。
 *
 * <p>本配置只服务于当前插件：源码位于 frontend/src，产物固定写入
 * src/main/resources/page，随插件 JAR 发布。Vue 不打进产物，运行时使用
 * Jarboot 宿主注入的 window.Jarboot.vue，保证插件与宿主共享同一份 Vue 实例。</p>
 */
const pluginSrc = fileURLToPath(new URL('./src', import.meta.url));
const pluginEntry = fileURLToPath(new URL('./src/index.ts', import.meta.url));
const pluginPageDir = fileURLToPath(new URL('../src/main/resources/page', import.meta.url));

export default defineConfig({
  plugins: [vue()],
  resolve: {
    alias: {
      // 插件内部的 @ 路径统一指向本插件 frontend/src。
      '@': pluginSrc,
    },
  },
  build: {
    // 兼容 2020 年前后的 Chrome、Edge 和 Firefox 版本。
    target: 'es2019',
    cssTarget: ['chrome80', 'edge80', 'firefox72'],
    outDir: pluginPageDir,
    // page 目录还包含 icon.svg、i18n 和历史静态资源，不能在构建时清空。
    emptyOutDir: false,
    copyPublicDir: false,
    cssCodeSplit: false,
    lib: {
      entry: pluginEntry,
      name: 'JarbootPlugin',
      formats: ['iife'],
      // 宿主按固定约定加载 page/index.js 与 page/index.css。
      fileName: 'index',
      cssFileName: 'index',
    },
    rollupOptions: {
      external: ['vue'],
      output: {
        globals: {
          vue: 'Jarboot.vue',
        },
        entryFileNames: 'index.js',
      },
    },
  },
});
