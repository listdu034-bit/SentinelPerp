import * as ToggleGroup from '@radix-ui/react-toggle-group';
import { focusWindows, type FocusWindow } from '../screener';

export function Windows({ value, onChange, label = '截面窗口' }: { value: FocusWindow; onChange: (value: FocusWindow) => void; label?: string }) {
  return <ToggleGroup.Root type="single" className="sg-windows" aria-label={label} value={value} onValueChange={next => { if (next) onChange(next as FocusWindow); }}>{focusWindows.map(window => <ToggleGroup.Item key={window} value={window}>{window}</ToggleGroup.Item>)}</ToggleGroup.Root>;
}
