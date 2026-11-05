// @vitest-environment jsdom
import {cleanup,fireEvent,render,screen} from '@testing-library/react';
import {afterEach,beforeAll,expect,it,vi} from 'vitest';
const state=vi.hoisted(()=>({ latest:null as string|null, bars:[] as {data:{name:string;count:number}[]}[] }));
let viewportWidth=1440;
vi.mock('../api',()=>({errorMessage:()=>'',useStatus:()=>({data:{collection:{candles:{count:12000,latest_time:state.latest}},database:{table_bytes:{candles:24576}},redis:{},quality_score:null},isPending:false,isError:false}),useQualitySummary:()=>({data:{by_symbol:{'BTC-USDT-SWAP':2},by_issue_type:{gap:1,validation:4}},isPending:false,isError:false}),useQualityLogs:()=>({data:{items:[{event_id:'q1',time:'2026-11-04T11:23:45Z',symbol:'BTC-USDT-SWAP',data_type:'trade',issue_type:'gap',severity:'error',details:{}}],total:1},isPending:false,isError:false})}));
vi.mock('@ant-design/charts',()=>({Bar:(props:{data:{name:string;count:number}[]})=>{state.bars.push(props);return <div>横向统计图</div>;}}));
import Status from './Status';
import Quality from './Quality';
beforeAll(()=>{window.matchMedia=vi.fn().mockImplementation((query:string)=>({matches:query.includes('min-width')?viewportWidth>=Number(query.match(/min-width:\s*(\d+)/)?.[1]):query.includes('max-width')?viewportWidth<=Number(query.match(/max-width:\s*(\d+)/)?.[1]):false,addListener(){},removeListener(){},addEventListener(){},removeEventListener(){}}));global.ResizeObserver=class {observe(){}unobserve(){}disconnect(){}};const original=window.getComputedStyle;window.getComputedStyle=element=>original(element);});
afterEach(()=>{cleanup();state.latest=null;state.bars=[];viewportWidth=1440;});
it('shows missing score, translated streams and human storage, hides an empty time column',()=>{
 const view=render(<Status/>);
 expect(screen.getByText('暂无数据')).toBeTruthy();
 expect(screen.getByText('K 线')).toBeTruthy();
 expect(screen.getByText('12,000')).toBeTruthy();
 expect(screen.getByText('24.0 KB')).toBeTruthy();
 expect(screen.queryByRole('columnheader',{name:'最近采集时间'})).toBeNull();
 state.latest='2026-11-04T11:23:45Z';view.rerender(<Status/>);
 expect(screen.getByRole('columnheader',{name:'最近采集时间'})).toBeTruthy();
});
it('translates quality logs, uses amber error tags and sorts issue counts descending',()=>{
 viewportWidth=390;
 render(<Quality/>);
 fireEvent.click(screen.getByRole('button',{name:/Expand|展开/}));
 expect(screen.queryByRole('columnheader',{name:'数据类型'})).toBeNull();
 expect(screen.getByText(/数据类型：成交/)).toBeTruthy();
 expect(screen.getByText('成交 ID 断档')).toBeTruthy();
 expect(screen.getByText('错误').className).toContain('status-error');
 expect(state.bars.find(bar=>bar.data.some(row=>row.name==='数据校验失败'))?.data).toEqual([{name:'数据校验失败',count:4},{name:'成交 ID 断档',count:1}]);
});
it('keeps all three status columns in the mobile table without a forced scroll width',()=>{
 viewportWidth=390;
 const view=render(<Status/>);
 expect(screen.getAllByRole('columnheader')).toHaveLength(3);
 expect(screen.getByRole('columnheader',{name:'存储量'})).toBeTruthy();
 expect(screen.getByText('24.0 KB')).toBeTruthy();
 expect(view.container.querySelector<HTMLDivElement>('.ant-table-content')?.style.overflowX).not.toBe('auto');
 expect(screen.getByText('12,000').closest('td')?.style.textAlign).toBe('right');
});
