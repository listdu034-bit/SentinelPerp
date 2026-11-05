import { format, isValid, parseISO } from "date-fns";
export const shortTime = (value?: string | null, seconds = false) => {
  if (!value) return '—';
  const date = parseISO(value);
  return isValid(date) ? format(date, seconds ? 'MM-dd HH:mm:ss' : 'MM-dd HH:mm') : '—';
};
export const bytes = (value?: number | null) => {
  if (value == null || !Number.isFinite(value)) return '—';
  if (value === 0) return '0 KB';
  const [unit, size] = value >= 1073741824 ? ['GB',1073741824] : value >= 1048576 ? ['MB',1048576] : ['KB',1024];
  return `${(value / Number(size)).toFixed(1)} ${unit}`;
};
export const decimal = (value?: number | null) =>
  value == null || !Number.isFinite(value) ? "—" : new Intl.NumberFormat("en-US", {
    maximumFractionDigits: 2,
  }).format(value);
export const fundingPercent = (rate?: number | null) =>
  rate == null || !Number.isFinite(rate) ? "—" : `${rate >= 0 ? "+" : ""}${(rate * 100).toFixed(4)}%`;
export const chartTime = (seconds: number, timeZone?: string) => {
  const date = new Date(seconds * 1000);
  if (!Number.isFinite(date.getTime())) return '—';
  const parts = new Intl.DateTimeFormat('en-GB', {timeZone, month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',hourCycle:'h23'}).formatToParts(date);
  const part = (name:string) => parts.find(item=>item.type===name)?.value;
  return `${part('month')}-${part('day')} ${part('hour')}:${part('minute')}`;
};
export const clockTime = (value:string) => {
  const date=parseISO(value);
  return isValid(date)?format(date,'HH:mm:ss'):'—';
};
export const price = (value?: number | null) => {
  if (value == null || !Number.isFinite(value)) return "—";
  const options: Intl.NumberFormatOptions = Math.abs(value) >= 1000
    ? { minimumFractionDigits: 1, maximumFractionDigits: 1 }
    : { minimumSignificantDigits: 4, maximumSignificantDigits: 4, useGrouping: false };
  return new Intl.NumberFormat("en-US", options).format(value);
};
export const percent = (value?: number | null) =>
  value == null || !Number.isFinite(value)
    ? "—" : `${value >= 0 ? "+" : ""}${value.toFixed(2)}%`;
export const compact = (value?: number | null) => {
  if (value == null || !Number.isFinite(value)) return "—";
  const unit = [[1e9, "B"], [1e6, "M"], [1e3, "K"]] as const;
  const [divisor, suffix] = unit.find(([n]) => Math.abs(value) >= n) ?? [1, ""];
  const formatted = new Intl.NumberFormat("en-US", {
    minimumFractionDigits: 1, maximumFractionDigits: 2,
  }).format(value / divisor);
  return `${formatted}${suffix}`;
};
export const number = (value?: number | null) =>
  value == null
    ? "—"
    : new Intl.NumberFormat("zh-CN", { maximumFractionDigits: 8 }).format(
        value,
      );
export const timestamp = (value?: string | null) => {
  if (!value) return "—";
  const date = parseISO(value);
  return isValid(date) ? format(date, "yyyy-MM-dd HH:mm:ss") : "—";
};
