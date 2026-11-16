import * as ToggleGroup from '@radix-ui/react-toggle-group';
import * as Popover from '@radix-ui/react-popover';
import * as Select from '@radix-ui/react-select';
import { useState } from 'react';
import { focusWindows, metrics, minuteIso, type FocusWindow } from '../screener';
import { Icon } from './Value';
import { inputMinute, localMinute } from './data';
import type { Sort } from './Table';

export function Windows({ value, onChange, label = '截面窗口' }: { value: FocusWindow; onChange: (value: FocusWindow) => void; label?: string }) {
  return <ToggleGroup.Root type="single" className="sg-windows" aria-label={label} value={value} onValueChange={next => { if (next) onChange(next as FocusWindow); }}>{focusWindows.map(window => <ToggleGroup.Item key={window} value={window}>{window}</ToggleGroup.Item>)}</ToggleGroup.Root>;
}
export function TimeControl({ time, onChange }: { time?: string; onChange: (value?: string) => void }) {
  const [open, setOpen] = useState(false), [now, setNow] = useState(() => new Date().toISOString());
  return <div className="sg-time-control"><Popover.Root open={open} onOpenChange={value => { setOpen(value); if (value) setNow(new Date().toISOString()); }}><Popover.Trigger asChild><button className="sg-button" aria-label={time ? `历史分钟 ${localMinute(time)}` : '跟随最新'}><Icon kind="clock" />{time ? <span className="sg-number">{localMinute(time)}</span> : '跟随最新'}</button></Popover.Trigger><Popover.Portal><Popover.Content className="sg sg-popover" sideOffset={8} align="end"><label>历史分钟<input aria-label="历史分钟" type="datetime-local" step="60" max={inputMinute(now)} value={time ? inputMinute(time) : ''} onChange={event => {
    const date = new Date(event.target.value);
    if (Number.isFinite(date.getTime()) && date.getTime() <= Date.now()) { onChange(minuteIso(date)); setOpen(false); }
  }} /></label><p>本地时间，精确到分钟</p></Popover.Content></Popover.Portal></Popover.Root>{time && <button className="sg-button" onClick={() => onChange()}>回到最新</button>}</div>;
}
export function SortControl({ sort, onChange, window }: { sort: Sort; onChange: (value: Sort) => void; window: FocusWindow }) {
  return <><Select.Root value={sort.id} onValueChange={id => onChange({ ...sort, id })}><Select.Trigger className="sg-button sg-sort-trigger" aria-label="排序">排序 <Select.Value /><span aria-hidden="true">▾</span></Select.Trigger><Select.Portal><Select.Content className="sg sg-select" position="popper" sideOffset={6}><Select.Viewport>{metrics(window).map(metric => <Select.Item className="sg-select-item" key={metric.id} value={metric.id}><Select.ItemText>{metric.title}</Select.ItemText></Select.Item>)}</Select.Viewport></Select.Content></Select.Portal></Select.Root><button className="sg-button sg-order" aria-label={sort.order === 'descend' ? '切换为升序' : '切换为降序'} onClick={() => onChange({ ...sort, order: sort.order === 'descend' ? 'ascend' : 'descend' })}>{sort.order === 'descend' ? '降序 ↓' : '升序 ↑'}</button></>;
}
