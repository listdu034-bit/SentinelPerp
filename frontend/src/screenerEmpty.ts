export interface ScreenerEmptyLink { to: string; label: string }
export interface ScreenerEmptyGroup { base: string; links: ScreenerEmptyLink[] }
export interface ScreenerEmpty {
  kind: 'no-data' | 'reference' | 'no-match';
  title: string;
  detail: string;
  groups: ScreenerEmptyGroup[];
  clear: boolean;
}

const swapSuffix = /-usdt-swap$/i;

export function referenceBase(symbol: string): string {
  return symbol.replace(/-USDT-SWAP$/i, '');
}

/** Case-insensitive match of the full symbol or its base, with or without `-USDT-SWAP`. */
export function referenceMatches(symbol: string, term: string): boolean {
  const folded = term.trim().toLowerCase();
  const lower = symbol.trim().toLowerCase();
  if (!folded || !lower) return false;
  if (lower.includes(folded)) return true;
  const base = lower.replace(swapSuffix, '');
  const foldedBase = folded.replace(swapSuffix, '');
  return base === foldedBase || base.includes(foldedBase);
}

export function screenerEmpty(
  all: readonly unknown[],
  rows: readonly unknown[],
  term: string,
  referenceSymbols: readonly string[],
): ScreenerEmpty | null {
  if (rows.length > 0) return null;
  if (all.length === 0) return {
    kind: 'no-data',
    title: '该分钟没有特征数据',
    detail: '最终分钟可能尚未计算完成',
    groups: [{ base: '', links: [{ to: '/status', label: '系统状态' }] }],
    clear: false,
  };
  const trimmed = term.trim();
  if (!trimmed) return null;
  const matches = referenceSymbols.filter(symbol => referenceMatches(symbol, trimmed));
  if (matches.length > 0) {
    const names = matches.map(referenceBase);
    return {
      kind: 'reference',
      title: `${names.join('、')} 是参考币，不参与截面排名`,
      detail: '',
      groups: matches.map(symbol => ({
        base: referenceBase(symbol),
        links: [
          { to: `/markets/${encodeURIComponent(symbol)}`, label: '查看行情' },
          { to: `/feature-analysis?${new URLSearchParams({ symbol })}`, label: '特征分析' },
        ],
      })),
      clear: false,
    };
  }
  return {
    kind: 'no-match',
    title: `没有匹配「${trimmed}」的合约`,
    detail: '',
    groups: [],
    clear: true,
  };
}
