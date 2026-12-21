# 当前补丁

基线：`upstream/main` @ `821925f70`（v0.10.8，2026-12-09；2026-12-10 merge 合入）
版本：基线 `0.10.8`；部署构建带自动 build metadata（`0.10.8+m.g<短 SHA>.<YYYYMMDD>.<HHMMSS>`，UTC）
补丁数：**48**

只列当前实际保留的补丁。每条的原理、改动文件和验证记录在对应提交里；删除/合并历史查 `git log`。

| # | 类型 | 摘要 | 当前提交 |
| --- | --- | --- | --- |
| 2 | fix | 内核忙时等待更久（5s → 30s） | `20fcdacfd` |
| 4 | fix | 分离进程不再弹出控制台窗口 | `895ac8865` |
| 5 | feat | 每个被接纳的 turn 前运行 turnHook | `545fd6ed8` |
| 6 | feat | 运行结束后通过 stopHook 写回（含原 #7 的 spawn 时序修复） | `ae3f2476c` |
| 8 | feat | 用 updateGuard 拦截自更新 | `256da9e21` |
| 11 | feat | 新增 clean-kernel-state 命令 | `f3587f0a1` |
| 12 | fix | 流空闲超时：chunk 120s 无数据记为超时连接的失败（空回复自动重试已交还上游 #3968） | `589c0ee8a` |
| 13 | fix | 子代理对被注入的消息沉默时通知父代理重新派活 | `d2679e6ba` |
| 14 | fix | 停滞通知只发给父代理一次 | `12473f402` |
| 15 | fix | 收养无 bootstrap 记录的 kernel venv | `b8911278c` |
| 17 | fix | 推理档位一路带到线上 | `34e4705e4` |
| 19 | feat | 新增 session clean 清理空会话 | `941017e7a` |
| 20 | fix | refine 的 passthrough 头改为合并而非整表覆盖 | `b47c3eca7` |
| 26 | fix | RPC 的 lease 探测移出 tokio 运行时（含原 #27 的心跳与阈值压缩） | `147d9e5df` |
| 28 | fix | daemon 把 provider 头贴到 `Model` 上给直连接缝用 | `04f7944a2` |
| 29 | fix | refine 请求保持机器可解析，失败时透出 provider 原话 | `ca8c05082` |
| 30 | fix | refine 的空回复在解析错误里点名 | `0c922667c` |
| 31 | fix | provider 报错不再被当成空回复重试；refine 不再压低输出预算 | `4b82f8baa` |
| 33 | feat | ACP：Python cell 按代码首行命名，并上报上下文用量 | `9cb75ff69` |
| 37 | feat | MCP 调用默认超时：全局设置 `mcpCallTimeoutMs`，server 自带的 `callTimeoutMs` 优先 | `5f3ec6333` |
| 38 | feat | MCP stdio 的 `env` 支持字面值（`{"value": ...}` 与 `--env-value CHILD=VALUE`） | `dca5fac86` |
| 39 | fix | `python_repl` 的 per-call 超时上限跟随会话的 `pythonCellTimeoutMs` | `97638c777` |
| 40 | feat | 恢复 Hindsight 记忆（隐藏 hook，见 `docs/hindsight-hook.md`） | `5a795d52a` |
| 43 | feat | Hindsight 冷启动：后台 bank/页面/Git seed 与结构 survey | `7314c1529` |
| 44 | fix | Hindsight 冷启动：既有会话按 trigger version 补跑一次 | `d0fb058f6` |
| 45 | fix | Windows 启用会话窗口化尾部加载（原上游仅限 Unix） | `34de55ed2` |
| 46 | perf | Windows 会话窗口缓存用 `FILE_ID_INFO` 认证复用 | `db2e863c3` |
| 47 | perf | 默认 list 与 heartbeats_list 对忙 worker 用缓存/快照快速返回 | `d241f3943` |
| 48 | perf | Windows 会话信息 sidecar 用 `FILE_ID_INFO` 认证复用 | `c56ccd660` |
| 49 | perf | 完整 list 为 passive children/usage family 复用信息 sidecar，并一次性解析迁移路径 | `dccdadbcb` |
| 50 | feat | 会话摘要暴露运行中的普通 kernel bash 数（不含 persistent shell） | `f464bf8f0` |
| 51 | feat | 内核重启支持 restore / reset 两种模式 | `42cf64c3f` |
| 52 | fix | 内核重启的状态与快照生命周期确定化 | `4780816df` |
| 53 | fix | 重启模式与快照状态如实上报（含审计记录） | `068d3dc1c` |
| 54 | fix | 在 cell 的 `rlm` 命名空间暴露 `restart_kernel` | `939cc9b60` |
| 55 | feat | 无损 fork：只分支会话文件，源 worker 与 kernel 保持运行 | `2b06018f2` |
| 56 | feat | OpenCode Go 账号目录、配额状态与账号切换（daemon 三命令） | `7d252dd88` |
| 57 | feat | `get_opencode_go_state` 支持 `includeAllQuotas`，按上限 8 并发批量拉取各账号配额 | `5ea5d7f9d` |
| 58 | feat | refine 增加项目级 harness store（refine 提示、slash 命令与 runtime/skills 同步调整） | `4e513b7e0` |
| 59 | feat | daemon 暴露只读的 swarm board 快照（`get_swarm_board`，缺席时不建锁/目录） | `be79860b3` |
| 60 | feat | 前置 system prompt：`PREPEND_SYSTEM.md` 发现与可重复的 `--prepend-system-prompt` | `a9e5bf70a` |
| 61 | fix | review 请求显式带上会话身份 | `af18d6172` |
| 62 | feat | review 支持删除失败与未完成的运行 | `80ad5c3a3` |
| 63 | feat | review 输出 token 预算可配置 | `ea9c7a1ca` |
| 64 | feat | review 在继续轮次上快照 findings | `b15fc9ba3` |
| 65 | feat | review 失败重试与活动尝试取消（含 `format_retries` 设置、失败类型与尝试链） | `7449dff56` |
| 66 | feat | review 运行绑定到对应 transcript turn（`turnId` / `source_turn_id`） | `bc226b275` |
| 67 | feat | 会话摘要暴露实时 `reviewing` 标志（侧栏扫描行） | `584d86981` |
