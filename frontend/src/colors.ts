// CSS variables are the single color source for Ant Design and charts.
export const color = (name: string) =>
  getComputedStyle(document.documentElement).getPropertyValue(`--${name}`).trim();

export const chartColors = () => ({
  background: color("ink-1"),
  text: color("tx-2"),
  line: color("line"),
  grid: color("chart-grid"),
  up: color("up"),
  down: color("down"),
  volumeUp: color("up-volume"),
  volumeDown: color("down-volume"),
  accent: color("accent"),
  transparent: "transparent",
});
