// @vitest-environment jsdom
import {cleanup,fireEvent,render,screen} from '@testing-library/react';
import {afterEach,beforeAll,expect,it,vi} from 'vitest';
const state=vi.hoisted(()=>({ bars:[] as {data:{name:string;count:number}[]}[] }));
let viewportWidth=1440;
vi.mock('../api',()=>({errorMessage:()=>'',useQualitySummary:()=>({data:{by_symbol:{'BTC-USDT-SWAP':2},by_issue_type:{gap:1,validation:4}},isPending:false,isError:false}),useQualityLogs:()=>({data:{items:[{event_id:'q1',time:'2026-11-04T11:23:45Z',symbol:'BTC-USDT-SWAP',data_type:'trade',issue_type:'gap',severity:'error',details:{}}],total:1},isPending:false,isError:false})}));
vi.mock('@ant-design/charts',()=>({Bar:(props:{data:{name:string;count:number}[]})=>{state.bars.push(props);return <div>横向统计图</div>;}}));
import Quality from './Quality';
beforeAll(()=>{window.matchMedia=vi.fn().mockImplementation((query:string)=>({matches:query.includes('min-width')?viewportWidth>=Number(query.match(/min-width:\s*(\d+)/)?.[1]):query.includes('max-width')?viewportWidth<=Number(query.match(/max-width:\s*(\d+)/)?.[1]):false,addListener(){},removeListener(){},addEventListener(){},removeEventListener(){}}));global.ResizeObserver=class {observe(){}unobserve(){}disconnect(){}};const original=window.getComputedStyle;window.getComputedStyle=element=>original(element);});
afterEach(()=>{cleanup();state.bars=[];viewportWidth=1440;});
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
