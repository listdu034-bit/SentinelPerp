import { expect, it } from 'vitest';
import { referenceMatches, screenerEmpty } from './screenerEmpty';

const references = ['BTC-USDT-SWAP', 'ETH-USDT-SWAP'];
const row = { symbol: 'SOL-USDT-SWAP' };

it('explains an empty minute and links to system status', () => {
  expect(screenerEmpty([], [], '', references)).toEqual({
    kind: 'no-data',
    title: '该分钟没有特征数据',
    detail: '最终分钟可能尚未计算完成',
    groups: [{ base: '', links: [{ to: '/status', label: '系统状态' }] }],
    clear: false,
  });
  expect(screenerEmpty([], [], 'btc', references)?.kind).toBe('no-data');
});

it('names every reference symbol the term matches, with or without the swap suffix', () => {
  expect(referenceMatches('BTC-USDT-SWAP', 'btc')).toBe(true);
  expect(referenceMatches('BTC-USDT-SWAP', 'BTC-USDT-SWAP')).toBe(true);
  expect(referenceMatches('BTC', 'btc-usdt-swap')).toBe(true);
  expect(referenceMatches('ETH-USDT-SWAP', 'btc')).toBe(false);
  const one = screenerEmpty([row], [], '  btc ', references);
  expect(one).toMatchObject({
    kind: 'reference',
    title: 'BTC 是参考币，不参与截面排名',
    clear: false,
  });
  expect(one?.groups[0].links).toEqual([
    { to: '/markets/BTC-USDT-SWAP', label: '查看行情' },
    { to: '/feature-analysis?symbol=BTC-USDT-SWAP', label: '特征分析' },
  ]);
  const both = screenerEmpty([row], [], 't', ['BTC-USDT-SWAP', 'ETH-USDT-SWAP', 'SOL-USDT-SWAP']);
  expect(both?.title).toBe('BTC、ETH、SOL 是参考币，不参与截面排名');
  expect(both?.groups.map(group => group.base)).toEqual(['BTC', 'ETH', 'SOL']);
});

it('offers to clear a search that matches neither ranked nor reference symbols', () => {
  expect(screenerEmpty([row], [], 'pepe', references)).toEqual({
    kind: 'no-match',
    title: '没有匹配「pepe」的合约',
    detail: '',
    groups: [],
    clear: true,
  });
});

it('stays quiet while rows are visible or the term is blank', () => {
  expect(screenerEmpty([row], [row], 'sol', references)).toBeNull();
  expect(screenerEmpty([row], [], '   ', references)).toBeNull();
});
