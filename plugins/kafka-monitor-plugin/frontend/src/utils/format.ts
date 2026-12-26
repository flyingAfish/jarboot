/**
 * 数字/时间格式化。后端时间均为 epoch 毫秒；速率单位 条/秒。
 */

/** 千分位整数 */
export function fmtInt(v: unknown): string {
  const n = Number(v);
  if (!Number.isFinite(n)) return '0';
  return Math.round(n).toLocaleString('zh-CN');
}

/** 大数字压缩：1.2 万 / 3.4 亿 */
export function fmtCompact(v: unknown): string {
  const n = Number(v) || 0;
  const abs = Math.abs(n);
  if (abs >= 1e8) return `${trim1(n / 1e8)} 亿`;
  if (abs >= 1e4) return `${trim1(n / 1e4)} 万`;
  return fmtInt(n);
}

function trim1(v: number): string {
  return (Math.round(v * 10) / 10).toString();
}

/** 速率保留 1~2 位小数 */
export function fmtRate(v: unknown): string {
  const n = Number(v);
  if (!Number.isFinite(n)) return '0';
  return n.toLocaleString('zh-CN', { minimumFractionDigits: 0, maximumFractionDigits: 2 });
}

function pad(n: number): string {
  return n < 10 ? `0${n}` : String(n);
}

/** MM-dd HH:mm */
export function fmtMinute(ms: unknown): string {
  const n = Number(ms);
  if (!n) return '—';
  const d = new Date(n);
  return `${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}`;
}

/** HH:mm:ss */
export function fmtClock(ms: unknown): string {
  const n = Number(ms);
  if (!n) return '—';
  const d = new Date(n);
  return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}

/** yyyy-MM-dd HH:mm:ss */
export function fmtDateTime(ms: unknown): string {
  const n = Number(ms);
  if (!n) return '—';
  const d = new Date(n);
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(
    d.getMinutes(),
  )}:${pad(d.getSeconds())}`;
}

/** 环比百分比文案；无对比数据时返回空串 */
export function fmtDelta(cur: number, prev: number, hasPrev: boolean): { text: string; up: boolean; flat: boolean } | null {
  if (!hasPrev) return null;
  if (prev === 0) {
    return cur > 0 ? { text: '新增', up: true, flat: false } : { text: '持平', up: false, flat: true };
  }
  const pct = ((cur - prev) / prev) * 100;
  if (Math.abs(pct) < 0.1) return { text: '环比持平', up: false, flat: true };
  const sign = pct > 0 ? '+' : '';
  return { text: `环比 ${sign}${pct.toFixed(1)}%`, up: pct > 0, flat: false };
}
