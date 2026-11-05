// @vitest-environment jsdom
import {cleanup,render,screen,within} from '@testing-library/react';
import {afterEach,expect,it} from 'vitest';
import FeatureGroups from './FeatureGroups';
afterEach(cleanup);
it('renders curated shared financial groups and compact values without internal or price fields',()=>{
 render(<FeatureGroups feature={{symbol:'BTC-USDT-SWAP',time:'2026-11-04T00:00:00Z',oi:425041.63390181,delta_usd:759002.9176818,buy_sell_ratio:1.27,obi:.098,spread_bps:1.4,price_open:70000,source_flags:63,revision_count:2}}/>);
 for(const name of ['资金流','持仓','盘口','清算']) expect(screen.getByRole('region',{name})).toBeTruthy();
 expect(within(screen.getByRole('region',{name:'持仓'})).getByText('425.04K')).toBeTruthy();
 expect(screen.getByText('+$759.0K')).toBeTruthy();
 expect(screen.getByText('1.27')).toBeTruthy();
 expect(screen.getByText('1.4 bps')).toBeTruthy();
 expect(screen.queryByText(/source_flags|revision_count|开盘价|70000/)).toBeNull();
 expect(screen.queryByText('425,041.63390181')).toBeNull();
});
