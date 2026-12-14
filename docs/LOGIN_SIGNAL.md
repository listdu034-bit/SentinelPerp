# Signal Terminal 登录页（2026-11-18，代码待 CI 验证）

> 以下为登录页的原交付记录。文中 CI 和部署状态对应当时的记录。

按已确认的 design-login/gen.py 与 login-1440.png 实现原生表单：360px 居中
面板、Signal token、SENTINEL/PERP 字标、字段标签、密码显示切换、错误条和
提交中转圈。≤480px 面板距左右各 16px，内边距 24/20/20，控件高 44px；
桌面控件高 38px。全局旧 login-* 样式只有旧登录页使用，已移除。

useAuth().login、原 from 白名单、已有会话 Navigate 和原 console.log 原样保留。
空字段使用表单校验提示，关联 aria-invalid/aria-describedby 并聚焦第一项，
输入时只清除该项提示。错误仍来自 errorMessage，下次提交清除。提交按钮禁用
并带 aria-busy，另用同步 ref 防止重复 form submit；Enter 走原生 submit。

现有截图脚本实际通过 sessionStorage 注入会话，并非任务书所述的界面登录。
本次新增三个宽度 1440/1024/390 的匿名默认、错误截图，然后通过真实界面
提交到受控 mock 的 login/profile 接口，再继续原有已登录页面截图。匿名页
不会注入会话，凭据是公开 CI 假夹具，不使用真实账号；不连接真实后端。
脚本还检查无 ant-*、控件高度和横向溢出，失败证据沿原 screenshot finally 保存。

新增 Login 单测代码覆盖校验/聚焦、错误、pending 防重入、密码切换及 redirect；
现有 App 测试文案与按钮选择器已同步。测试及截图均交给 CI：本机未运行测试、
构建、npm 或 Docker，未访问生产。部署仅前端容器；本次没有部署或推送。
