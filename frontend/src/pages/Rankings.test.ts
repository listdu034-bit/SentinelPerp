import { expect, it } from 'vitest';
import { filterRanking } from './Rankings';
it('separates overlapping snapshot tails by sign, including zero only in gainers', () => {
  const rows = [5,0,-3,null,NaN].map((change_percent,i) => ({symbol:String(i),change_percent}));
  expect(filterRanking(rows,'gainers').map(row => row.change_percent)).toEqual([5,0]);
  expect(filterRanking(rows,'losers').map(row => row.change_percent)).toEqual([-3]);
  expect(filterRanking([], 'gainers')).toEqual([]);
});
