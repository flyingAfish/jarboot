import path from 'path';
import { fileURLToPath } from 'node:url';
/// <reference types="vitest/config" />
import { defineConfig } from 'vite';
import vue from '@vitejs/plugin-vue';
import vueJsx from '@vitejs/plugin-vue-jsx';

import Components from 'unplugin-vue-components/vite';
import { ElementPlusResolver } from 'unplugin-vue-components/resolvers';
import { createSvgIconsPlugin } from 'vite-plugin-svg-icons';

import Unocss from 'unocss/vite';
import { presetAttributify, presetIcons, presetUno, transformerDirectives, transformerVariantGroup } from 'unocss';

const host = 'http://localhost:9899';
const rootDir = path.dirname(fileURLToPath(import.meta.url));

/**
 * Firefox 72 不支持部分依赖中的 Unicode 属性正则；这类正则语法不会被
 * build.target 转译，需要在依赖进入打包前做定点等价替换。
 */
const oldBrowserRegexCompat = {
  name: 'jarboot-old-browser-regex-compat',
  enforce: 'pre' as const,
  transform(code: string, id: string) {
    if (!/\.[cm]?[jt]sx?($|\?)/.test(id)) {
      return null;
    }

    let next = code;
    const cjkPattern = String.raw`/^\p{Unified_Ideograph}{2}$/u`;
    const cjkReplacement = String.raw`/^[\u3400-\u4DBF\u4E00-\u9FFF\uF900-\uFAFF]{2}$/u`;
    if (next.includes(cjkPattern)) {
      next = next.split(cjkPattern).join(cjkReplacement);
    }

    const controlPattern = String.raw`\p{Control}`;
    const controlReplacement = String.raw`[\x00-\x1F\x7F-\x9F]`;
    if (next.includes(controlPattern)) {
      next = next.split(controlPattern).join(controlReplacement);
    }

    return next === code ? null : { code: next, map: null };
  },
};

// https://vitejs.dev/config/
export default defineConfig({
  base: '/jarboot/',
  build: {
    // Chrome/Edge 80、Firefox 72 均支持 ES Module；ES2019 可避免生成逻辑赋值、
    // 可选链等 Firefox 72 尚未支持的语法，同时不引入完整 legacy 双包。
    target: 'es2019',
    cssTarget: ['chrome80', 'edge80', 'firefox72'],
  },
  resolve: {
    alias: {
      '@': path.join(rootDir, './src'),
      // 完整构建（含运行时模板编译器）：插件页面以 template 字符串随 jar 发布，由控制台在运行期编译
      vue: 'vue/dist/vue.esm-bundler.js',
    },
  },
  server: {
    proxy: {
      '/api': host,
      '/jarboot/plugins': host,
      '/jarboot/preferences': host,
      // 桌面 / 移动端切换入口（后端下发 Cookie 后 302 到对应控制台）
      '/jarboot/ui': host,
    },
  },
  css: {
    preprocessorOptions: {
      scss: { api: 'modern-compiler', silenceDeprecations: ['legacy-js-api'] },
    },
  },
  optimizeDeps: {
    include: [
      'element-plus/es',
      '@vueuse/core',
      'echarts',
      'codemirror',
      // CodeMirror 6：按需加载的语言包（避免开发期首次打开文件时触发依赖预构建刷新）
      '@codemirror/language-data',
      '@codemirror/merge',
      '@xterm/xterm',
      '@xterm/addon-attach',
      '@xterm/addon-canvas',
      '@xterm/addon-fit',
      '@xterm/addon-search',
      '@xterm/addon-serialize',
      '@xterm/addon-unicode11',
      '@xterm/addon-web-links',
    ],
  },
  plugins: [
    oldBrowserRegexCompat,
    vue(),
    vueJsx(),
    Components({
      extensions: ['vue', 'md'],
      // allow auto import and register components used in markdown
      include: [/\.vue$/, /\.vue\?vue/, /\.ts$/, /\.md$/],
      resolvers: [
        ElementPlusResolver({
          importStyle: false,
        }),
      ],
      dts: 'src/components.d.ts',
    }),

    Unocss({
      presets: [
        presetUno(),
        presetAttributify(),
        presetIcons({
          scale: 1.2,
          warn: true,
        }),
      ],
      transformers: [transformerDirectives(), transformerVariantGroup()],
    }),
    createSvgIconsPlugin({
      iconDirs: [path.resolve(rootDir, 'src/assets')],
      symbolId: 'icon-[dir]-[name]',
      customDomId: '__svg__icons__dom__',
    }),
  ],
  test: {
    server: {
      deps: {
        inline: ['element-plus'],
      },
    },
  },
});
