# DeepSeek 第三提供商（代码待 CI 验证）

> 以下为提供商接入的原交付记录。文中 CI 和部署状态对应当时的记录。

本任务依据任务书中的 2026-11-19 生产探测结果实现，没有另行访问生产、
模型目录、聊天接口或 Embedding 接口，也没有使用真实 Key。

## 行为与分支核对

- AIConfig.provider 增加 deepseek，默认地址 https://api.deepseek.com/v1，
  常用模型为 deepseek-v4-pro、deepseek-flash；加密存储和原有校验不变。
- deepseek_analysis 使用同一个 PROMPT、httpx 生命周期和超时，ChatOpenAI
  设置 temperature=0、max_retries=2、thinking.type=disabled，结构化输出
  显式使用 function_calling。没有使用不支持的 json_schema 或 json_mode。
- 分派显式区分 deepseek/openai/claude；OpenAI 和 Claude 分析实现不变。
- 模型列表按 OpenAI 兼容 GET /models 获取，错误或超时回退 DeepSeek 自己的
  常用列表。测试连接走 /chat/completions，仅 DeepSeek 添加 thinking disabled。
- EmbeddingService.configured 和兼容 load_openai_key 的 OpenAI-only 条件不变。
  DeepSeek 不是 OpenAI 提供商，机会 tick 直接跳过，案例保存/相似查询仍返回
  既有 Embeddings unavailable 503，不向 DeepSeek 发送 Embedding 请求。
- settings.config_status 的 embeddings_enabled 仍仅对 openai 为 true。
- 前端设置页仅扩展单选项、类型、默认地址/模型、Key 提示、保存状态标签及
  已保存 DeepSeek 配置的 info Alert；没有重排页面样式。其他 provider 分支
  核对发现 aiConfigStatus 的联合类型也需扩展，机会空态增加 DeepSeek 明确说明。
  演示配置仍是 OpenAI，不改变演示数据或其他页面布局。

## 测试项对应（只写代码，本机未执行）

| 任务测试项 | 覆盖位置 |
|---|---|
| DeepSeek 默认 URL、规范化与原有校验 | tests/test_deepseek_provider.py 的 defaults/normalization、validation 参数测试；test_key_settings.py 加密往返增加 deepseek |
| 两个模型的 temperature=0 / extra_body / function_calling / 重试 / httpx 生命周期及共用提示 | test_deepseek_model_uses_disabled_thinking_and_function_calling；ChatOpenAI 模拟，所有 HTTP 配置 MockTransport 禁止真实请求 |
| 三家显式分析分派 | test_analysis_dispatch_is_explicit_and_completes_valid_output 按三提供商参数化，断言只调用对应模拟函数且任务正常完成 |
| DeepSeek 无 Embedding、机会扫描不调用、案例路由不可用 | test_deepseek_disables_embeddings_and_skips_opportunity_work；test_deepseek_case_routes_report_embeddings_unavailable，构造向量客户端即触发禁调用保护 |
| 设置状态 embeddings_enabled=false | test_save_status_switch_delete 增加 DeepSeek 并核对布尔字段；DeepSeek models 测试再次核对 |
| DeepSeek 模型 API/错误回退/超时回退 | test_deepseek_models_api_and_provider_specific_fallbacks：保存后 GET 与草稿 POST 均覆盖，httpx.MockTransport，无网络 |
| 连接测试 thinking disabled 且旧协议不新增该字段 | test_connection 增加 DeepSeek 参数并断言请求路径、header、model 和 thinking；保留 OpenAI/Claude 两项 |
| 原 OpenAI/Claude 回归 | 既有配置、Claude 分析、连接与其他测试保留；没有宣称未经运行的测试已通过 |
| Vitest：选项设置默认 URL 和两种常用模型 | Settings.test.tsx 新的 offers DeepSeek 用例检查单选项、URL、Key 提示、两项模型 |
| Vitest：保存 provider=deepseek | 同一用例精确核对保存 JSON 的四个字段，并检查 Key 输入清空和 DeepSeek 状态标签 |
| Vitest：DeepSeek Alert | 同一保存用例及 restores saved DeepSeek 用例均检查完整提示文案，后者也覆盖重新加载常用模型 |
| 附加：机会页明确 DeepSeek 无向量接口 | opportunityEmpty.test.ts 对 deepseek/embeddings_enabled=false 检查说明和设置链接 |

本机未运行 pytest、vitest、构建、npm、Docker 或提供商调用。新增测试仅用
假 Key、模拟模型、内存/临时存储、ASGITransport 和 MockTransport，交给 CI。

部署范围为 API 与前端，无数据库迁移，无 collector 重启。本次只本地提交，
不部署、不推送；真实 Key 由用户在部署后通过设置 API 保存。
