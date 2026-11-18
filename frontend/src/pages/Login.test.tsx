// @vitest-environment jsdom
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router-dom';
import Login from './Login';

const auth=vi.hoisted(()=>({
  user:null as {username:string;expires_at:number}|null,
  login:vi.fn<(username:string,password:string)=>Promise<void>>(),
}));
vi.mock('../auth',()=>({useAuth:()=>auth}));
beforeEach(()=>{auth.user=null;auth.login.mockReset();auth.login.mockResolvedValue(undefined);});
afterEach(()=>{cleanup();vi.restoreAllMocks();});
function Destination(){const location=useLocation();return <output data-testid="destination">{location.pathname+location.search+location.hash}</output>;}
function show(from?:unknown){
  return render(<MemoryRouter initialEntries={[{pathname:'/login',state:{from}}]}><Routes><Route path="/login" element={<Login/>}/><Route path="*" element={<Destination/>}/></Routes></MemoryRouter>);
}
function credentials(){
  fireEvent.change(screen.getByLabelText('用户名'),{target:{value:'admin'}});
  fireEvent.change(screen.getByLabelText('密码'),{target:{value:'test-password'}});
}
it('uses a plain Signal form, wordmark, h1, labels and autocomplete without antd',()=>{
  const view=show();
  expect(view.container.querySelector('[class^="ant-"],[class*=" ant-"]')).toBeNull();
  expect(screen.getByLabelText('SENTINEL/PERP').textContent).toBe('SENTINEL/PERP');
  expect(screen.getAllByRole('heading',{level:1})).toHaveLength(1);
  expect(screen.getByRole('heading',{name:'登录',level:1})).toBeTruthy();
  expect(screen.getByText('永续合约市场分析工作台')).toBeTruthy();
  expect(screen.getByText('仅限授权用户访问')).toBeTruthy();
  const username=screen.getByLabelText('用户名'),password=screen.getByLabelText('密码');
  expect(username.getAttribute('autocomplete')).toBe('username');
  expect(password.getAttribute('autocomplete')).toBe('current-password');
  expect(username.getAttribute('placeholder')).toBe('请输入用户名');
  expect(password.getAttribute('placeholder')).toBe('请输入密码');
  expect(screen.getByRole('button',{name:'登录'}).getAttribute('type')).toBe('submit');
  expect(screen.getByRole('form',{name:'登录表单'}).hasAttribute('novalidate')).toBe(true);
});
it('shows both empty hints, focuses the first invalid input and never calls login',()=>{
  show();fireEvent.click(screen.getByRole('button',{name:'登录'}));
  const username=screen.getByLabelText('用户名'),password=screen.getByLabelText('密码');
  expect(screen.getByText('请输入用户名')).toBeTruthy();expect(screen.getByText('请输入密码')).toBeTruthy();
  expect(username.getAttribute('aria-invalid')).toBe('true');expect(password.getAttribute('aria-invalid')).toBe('true');
  expect(username.getAttribute('aria-describedby')).toBe('login-username-hint');
  expect(document.activeElement).toBe(username);expect(auth.login).not.toHaveBeenCalled();
  fireEvent.change(username,{target:{value:'admin'}});
  expect(screen.queryByText('请输入用户名')).toBeNull();expect(username.hasAttribute('aria-invalid')).toBe(false);
  expect(screen.getByText('请输入密码')).toBeTruthy();
  fireEvent.click(screen.getByRole('button',{name:'登录'}));
  expect(document.activeElement).toBe(password);expect(auth.login).not.toHaveBeenCalled();
  fireEvent.change(password,{target:{value:'secret'}});
  expect(screen.queryByText('请输入密码')).toBeNull();expect(password.hasAttribute('aria-invalid')).toBe(false);
});
it('shows the errorMessage result in an alert and clears it on the next submit',async()=>{
  auth.login.mockRejectedValueOnce(new Error('认证服务暂不可用'));
  show();credentials();fireEvent.click(screen.getByRole('button',{name:'登录'}));
  expect((await screen.findByRole('alert')).textContent).toContain('认证服务暂不可用');
  let finish!:()=>void;auth.login.mockImplementationOnce(()=>new Promise<void>(resolve=>{finish=resolve;}));
  fireEvent.click(screen.getByRole('button',{name:'登录'}));expect(screen.queryByRole('alert')).toBeNull();
  await act(async()=>finish());
});
it('disables the busy submit with a spinner and guards repeated clicks and form submits',async()=>{
  let finish!:()=>void;auth.login.mockImplementationOnce(()=>new Promise<void>(resolve=>{finish=resolve;}));
  const view=show();credentials();const button=screen.getByRole('button',{name:'登录'}) as HTMLButtonElement;
  fireEvent.click(button);expect(button.disabled).toBe(true);expect(button.textContent).toBe('登录中…');expect(button.getAttribute('aria-busy')).toBe('true');
  expect(view.container.querySelector('.sl-spinner')).not.toBeNull();
  fireEvent.click(button);fireEvent.submit(screen.getByRole('form',{name:'登录表单'}));
  expect(auth.login).toHaveBeenCalledTimes(1);expect(auth.login).toHaveBeenCalledWith('admin','test-password');
  await act(async()=>finish());expect(button.disabled).toBe(false);expect(button.getAttribute('aria-busy')).toBe('false');
});
it('toggles password visibility using a non-submit button and aria-pressed',()=>{
  show();const password=screen.getByLabelText('密码');
  expect(password.getAttribute('type')).toBe('password');
  const toggle=screen.getByRole('button',{name:'显示密码'});expect(toggle.getAttribute('type')).toBe('button');expect(toggle.getAttribute('aria-pressed')).toBe('false');
  fireEvent.click(toggle);expect(password.getAttribute('type')).toBe('text');expect(screen.getByRole('button',{name:'隐藏密码'}).getAttribute('aria-pressed')).toBe('true');
  fireEvent.click(toggle);expect(password.getAttribute('type')).toBe('password');expect(toggle.getAttribute('aria-pressed')).toBe('false');expect(auth.login).not.toHaveBeenCalled();
});
it.each([
  ['/quality?window=24h','/quality?window=24h'],
  ['/markets/BTC-USDT-SWAP#chart','/markets/BTC-USDT-SWAP#chart'],
  ['//evil','/status'],['/login','/status'],['/login?next=/quality','/status'],
  ['\\','/status'],['/markets\\evil','/status'],[undefined,'/status'],
  [123,'/status'],[{pathname:'/quality'},'/status'],
])('keeps the existing logged-in redirect whitelist for %j',async(from,target)=>{
  auth.user={username:'operator',expires_at:2000000000};show(from);
  expect((await screen.findByTestId('destination')).textContent).toBe(target);
  expect(auth.login).not.toHaveBeenCalled();
});
it('honors the safe destination after login through the form submit path',async()=>{
  auth.login.mockImplementationOnce(async()=>{auth.user={username:'admin',expires_at:2000000000};});
  show('/quality?window=24h');credentials();fireEvent.submit(screen.getByRole('form',{name:'登录表单'}));
  expect((await screen.findByTestId('destination')).textContent).toBe('/quality?window=24h');
});
