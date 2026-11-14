// @vitest-environment jsdom
import { readFileSync } from 'node:fs';
import { expect, it } from 'vitest';
import { theme } from 'antd';
import { chartColors, color } from './colors';

it('shares the palette with chart colors and keeps old page text readable on dark surfaces', () => {
  const css = readFileSync('src/style.css', 'utf8');
  for (const [,name,value] of css.matchAll(/--([\w-]+):([^;{}]+)[;]/g)) document.documentElement.style.setProperty('--'+name,value.trim());
  expect(chartColors()).toMatchObject({background:'#10131A',text:'#A3ABB7',up:'#45D483',down:'#FF6B6B',grid:'rgba(31,36,45,.6)'});
  const tokens = theme.getDesignToken({
    algorithm:[theme.darkAlgorithm,theme.compactAlgorithm],
    token:{
      colorPrimary:color('accent'),colorInfo:color('accent'),colorBgBase:color('ink-0'),
      colorBgContainer:color('ink-1'),colorBgElevated:color('ink-2'),
      colorText:color('tx-1'),colorTextSecondary:color('tx-2'),
      colorSuccess:color('up'),colorWarning:color('warn'),
    },
  });
  const rgb = (s:string) => s.startsWith('#') ? s.slice(1).match(/../g)!.map(x=>parseInt(x,16)) : s.match(/[\d.]+/g)!.slice(0,3).map(Number);
  const luminance = (s:string) => rgb(s).map(x=>x/255).map(x=>x<=.04045 ? x/12.92 : ((x+.055)/1.055)**2.4).reduce((sum,x,i)=>sum+x*[.2126,.7152,.0722][i],0);
  const contrast = (a:string,b:string) => (Math.max(luminance(a),luminance(b))+.05)/(Math.min(luminance(a),luminance(b))+.05);
  // Select elevated options, and the text/background pairs used by status Tags and Alerts.
  for (const [fg,bg] of [
    [tokens.colorText,tokens.colorBgElevated],
    [tokens.colorTextSecondary,tokens.colorBgContainer],
    [tokens.colorSuccessText,tokens.colorSuccessBg],
    [tokens.colorWarningText,tokens.colorWarningBg],
    [tokens.colorInfoText,tokens.colorInfoBg],
  ]) expect(contrast(fg,bg)).toBeGreaterThanOrEqual(4.5);
});
