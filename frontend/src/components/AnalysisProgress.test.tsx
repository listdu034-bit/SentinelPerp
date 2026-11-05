// @vitest-environment jsdom
import {render,screen,cleanup} from '@testing-library/react';
import {afterEach,expect,it} from 'vitest';
import AnalysisProgress from './AnalysisProgress';
import type {Analysis} from '../m2';
afterEach(cleanup);
it('only indicates indeterminate progress for active tasks, never a fake percentage',()=>{
  const task={status:'completed'} as Analysis;
  const view=render(<AnalysisProgress task={task}/>);
  expect(screen.getByText('已完成')).toBeTruthy();
  expect(screen.queryByRole('progressbar')).toBeNull();
  view.rerender(<AnalysisProgress task={{...task,status:'failed'}}/>);
  expect(screen.getByText('失败').className).toContain('status-error');
  expect(screen.queryByRole('progressbar')).toBeNull();
  for(const status of ['pending','running'] as const){
    view.rerender(<AnalysisProgress task={{...task,status}}/>);
    expect(screen.getByRole('progressbar').getAttribute('aria-valuenow')).toBeNull();
  }
});
it('renders phase tags without task clock icons',async()=>{
 const {default:StatusTag}=await import('./StatusTag');
 const view=render(<StatusTag value="markup"/>);
 expect(screen.getByText('拉升')).toBeTruthy();
 expect(view.container.querySelector('svg')).toBeNull();
});
