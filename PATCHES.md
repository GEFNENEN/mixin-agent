# 当前补丁

基线：`upstream/main` @ `f6c49cf454`（`v0.10.10-25-gf6c49cf454`，2026-12-31；2026-12-31 merge `2ba749ecfd` 合入）
版本：`0.1.2`（与 `Cargo.toml` 一致）；部署构建经 `PRIME_BUILD_VERSION` 注入 `0.1.2+m.g<短 SHA>.<YYYYMMDD>.<HHMMSS>`（UTC），本地构建为 `0.1.2+m.dev`
补丁数：**61**

只列当前实际保留的补丁。每条的原理、改动文件和验证记录在对应提交里；删除/合并历史查 `git log`。`当前提交` 为引入该补丁的提交，本次合并中的适配以 merge commit 标注。

| # | 类型 | 摘要 | 当前提交 |
| --- | --- | --- | --- |
| 2 | fix | 内核忙时等待更久（5s → 30s） | `20fcdacfd` |
| 4 | fix | 分离进程不再弹出控制台窗口 | `895ac8865` |
| 5 | feat | 每个被接纳的 turn 前运行 turnHook（与上游 #4658 的 refresh-context hook 并存） | `545fd6ed8`（适配 `6105c0adc8`） |
| 6 | feat | 运行结束后通过 stopHook 写回（含原 #7 的 spawn 时序修复） | `ae3f2476c` |
| 8 | feat | 用 updateGuard 拦截自更新（适配上游 manager 缓存重构，经 `with_manager` 读取 guard） | `256da9e21`（适配 `6105c0adc8`） |
| 11 | feat | 新增 clean-kernel-state 命令 | `f3587f0a1` |
| 12 | fix | 流空闲超时：chunk 120s 无数据记为超时连接的失败（空回复自动重试已交还上游 #3968） | `589c0ee8a` |
| 13 | fix | 子代理对被注入的消息沉默时通知父代理重新派活 | `d2679e6ba` |
| 14 | fix | 停滞通知只发给父代理一次 | `12473f402` |
| 15 | fix | 收养无 bootstrap 记录的 kernel venv | `b8911278c` |
| 17 | fix | 推理档位一路带到线上 | `34e4705e4` |
| 19 | feat | 新增 session clean 清理空会话 | `941017e7a` |
| 20 | fix | refine 的 passthrough 头改为合并而非整表覆盖 | `b47c3eca7` |
| 26 | fix | RPC 的 lease 探测移出 tokio 运行时（含原 #27 的心跳与阈值压缩）；队列 pump 的 idle 阈值压缩保留，运行中/provider boundary 自动压缩交给上游 #4658 `arm_auto_compaction`（prompt admission 不再重复触发） | `147d9e5df`（适配 `6105c0adc8`） |
| 28 | fix | daemon 把 provider 头贴到 `Model` 上给直连接缝用（slash command 在持有 handle guard 时用 `model_with_headers` 填入 `SessionCommandParams`） | `04f7944a2`（适配 `6105c0adc8`） |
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
| 46 | perf | Windows 会话窗口缓存用 `FILE_ID_INFO` 认证复用（合并上游 `shed` 淘汰状态校验） | `db2e863c3`（适配 `6105c0adc8`） |
| 47 | perf | 默认 list 与 heartbeats_list 对忙 worker 用缓存/快照快速返回（含 `0051abc3b2` 恢复 TS stale-snapshot 契约；列表读取改用 `session_scan::read_session_info_backfilled`） | `d241f3943`（适配 `6105c0adc8`） |
| 48 | perf | Windows 会话信息 sidecar 用 `FILE_ID_INFO` 认证复用（与上游 `shed` 条件合并为 `certifies && !shed && same_file_identity`） | `c56ccd660`（适配 `6105c0adc8`） |
| 49 | perf | 完整 list 为 passive children/usage family 复用信息 sidecar，并一次性解析迁移路径（合并上游 `read_session_info_backfilled`/`read_rows` 与 sidecar 注释，删除重复 `read_session_info_persisting`） | `dccdadbcb`（适配 `6105c0adc8`） |
| 50 | feat | 会话摘要暴露运行中的普通 kernel bash 数（不含 persistent shell） | `f464bf8f0` |
| 51 | feat | 内核重启支持 restore / reset 两种模式（合入上游 #4529 快照 MAC 与 `load_error` 上报） | `42cf64c3f`（适配 `6105c0adc8`、`2ba749ecfd`） |
| 52 | fix | 内核重启的状态与快照生命周期确定化（临时目录前缀统一为 `mixin-agent-kernel-restore-`） | `4780816df`（适配 `6105c0adc8`） |
| 53 | fix | 重启模式与快照状态如实上报（含审计记录，合并 manager `restore_failure` 上报） | `068d3dc1c`（适配 `6105c0adc8`） |
| 54 | fix | 在 cell 的 `rlm` 命名空间暴露 `restart_kernel` | `939cc9b60` |
| 55 | feat | 无损 fork：只分支会话文件，源 worker 与 kernel 保持运行 | `2b06018f2`（适配 `2ba749ecfd`） |
| 56 | feat | OpenCode Go 账号目录、配额状态与账号切换（daemon 三命令） | `7d252dd88`（适配 `2ba749ecfd`） |
| 57 | feat | `get_opencode_go_state` 支持 `includeAllQuotas`，按上限 8 并发批量拉取各账号配额 | `5ea5d7f9d` |
| 58 | feat | refine 增加项目级 harness store（refine 提示、slash 命令与 runtime/skills 同步调整） | `4e513b7e0`（适配 `2ba749ecfd`） |
| 59 | feat | daemon 暴露只读的 swarm board 快照（`get_swarm_board`，缺席时不建锁/目录） | `be79860b3`（适配 `2ba749ecfd`） |
| 60 | feat | 前置 system prompt：`PREPEND_SYSTEM.md` 发现与可重复的 `--prepend-system-prompt` | `a9e5bf70a` |
| 61 | fix | review 请求显式带上会话身份 | `af18d6172` |
| 62 | feat | review 支持删除失败与未完成的运行 | `80ad5c3a3` |
| 63 | feat | review 输出 token 预算可配置 | `ea9c7a1ca` |
| 64 | feat | review 在继续轮次上快照 findings | `b15fc9ba3` |
| 65 | feat | review 失败重试与活动尝试取消（含 `format_retries` 设置、失败类型与尝试链） | `7449dff56` |
| 66 | feat | review 运行绑定到对应 transcript turn（`turnId` / `source_turn_id`） | `bc226b275` |
| 67 | feat | 会话摘要暴露实时 `reviewing` 标志（侧栏扫描行） | `584d86981` |
| 68 | feat | provider 响应头白名单与 `responseModel` 透传（Codex HTTP/WS 与 Responses） | `720b14423e`（适配 `2ba749ecfd`） |
| 69 | fix | 创建会话固定模型与思考档位，不随后续全局默认切换漂移 | `c093939ec7` |
| 70 | feat | 原生 review 会话账本 v2 与手动 audit（隐藏 review child runner、manual review 解耦与 prose 语言、Fix 生命周期、分块 audit、status-free findings） | `7473ed316e`（适配 `2ba749ecfd`） |
| 71 | feat | 自动 last-turn review、Fix 目标验证与 per-session 覆盖（含输出预算/重试/语言、audit 时长/重试状态） | `35ce2ea9a6` |
| 72 | feat | refine harness 条目计数/历史与项目级 store 补充 | `5395c75850`（适配 `2ba749ecfd`） |
| 73 | feat | RLM 子代理当前展示状态暴露 | `0702add790`（适配 `2ba749ecfd`） |
| 74 | feat | 会话存储扫描/清理与子代理清理（含 cleanup-hours 覆盖） | `88f75f2598`（适配 `2ba749ecfd`） |
| 75 | fix | 技能引用忽略 blockquote | `27a2e3c43e` |
| 76 | feat | ChatGPT 订阅登录、provider sign-in 尝试/状态/登出 RPC 与连接级 provider 用量 | `1e17e975f1`（适配 `2ba749ecfd`） |
| 77 | feat | 构建版本戳改为 `PRIME_BUILD_VERSION` 注入（`<version>+m.g<短 SHA>.<UTC>`） | `d2eb5ba844` |
| 78 | feat | release channel 切到本仓库 GitHub Releases（稳定通道），移除 nightly/beta 与 `updateChannel` | `c632442855` |
| 79 | chore | 移除旧 TypeScript 升级兼容打包 | `d4c761806a` |
| 80 | chore | 产品身份统一为 Mixin Agent（二进制、目录、文案；保留 wire 例外） | `8e0327f5a9`（适配 `2ba749ecfd`） |

## 合并记录

- 2026-12-27：合入 `upstream/main` @ `1e2bfc6b20`（12 个提交，`6da6223c12..1e2bfc6b20`，merge commit `6105c0adc8`）；补记此前漏记的 `61de637450`（合入 `883cedda5`，2026-12-18）与 `ba378265e7`（合入 `6da6223c12`，2026-12-19）。
- 冲突处理保留 Mixin 身份与 fork 补丁，同时接纳上游新行为：#5 turnHook 与 #4658 refresh-context hook 并存；#8 updateGuard 适配 `with_manager`；#26/#27 的运行中/provider boundary 自动压缩交给 #4658 `arm_auto_compaction`，fork 保留队列 pump 的 idle 阈值压缩并移除 prompt admission 前的重复调用；#28 provider headers 移入 `run_session_command` 的 handle guard 内；#46-#49 合并上游 `shed`/`read_session_info_backfilled`/`read_rows`；#51-#53 合入上游 #4529 快照 MAC 与 `restore_failure`。
- 改名债清理：`install.rs` build-id 测试路径恢复 `mixin-agent`；`snapshot.rs` 临时目录前缀、`snapshot_mac.rs` `DOMAIN_TAG`、`npm.rs` 夹具名统一为 Mixin Agent；`resources/mod.rs` 新增 prompt 冲突测试改用 `CONFIG_DIR_NAME` 扁平目录；`pa-tui` 文案/README/share 临时目录及 `rpc/session/tests.rs` 合并后字段同步。
- 行尾：先以 `d6b50f067d` 只做 5 个冲突文件的 CRLF→LF 归一；其余 62 个 CRLF 文件（含 `vendor/crossterm` 等）未扩大范围，留待单独治理。
- 未列入补丁表的 fork 提交：`6fba5d527e`（unix 测试构建/契约修复）、`e87508fe5c`（unix cfg/clippy）、`c704935b5e`（CI 契约修复）等属测试/CI/发布工程修复，release 提交（`d7d7dbabfe` 等）也不计入产品补丁。
- 2026-12-31：合入 `upstream/main` @ `f6c49cf454`（`v0.10.10-25-gf6c49cf454`，12 个提交，`1e2bfc6b20..f6c49cf454`，merge commit `2ba749ecfd`）。
- 本次冲突处理：`protocol.rs` 按上游 `command_type_names!` 宏重构并保留全部 fork 命令（含 #51/#55/#56/#59/#70/#72/#74/#76 等）；`refinement/mod.rs` 与 `harness_digest.rs` 将 #58 的项目级 harness 层接入上游 `FileReadCache` 缓存与代数指纹（Project 独立缓存、save 时同步失效）；`settings/storage.rs` 保留 `pa_types::platform::dirs::CONFIG_DIR_NAME` 并接入上游 `FileReadCache`；`saved_session_commands.rs` 保留 #73 的 `activity` / `isSessionActive` 并改用上游 summary 辅助函数；`rlm_children.rs` 将 #73 的实时活动时间适配为上游新字段名 `last_activity_at_ms`；Python `harness.py` / `mcp_base.py` 的 `_agent_dir` 并入上游新 `paths.py` 且保持 `~/.mixin-agent`；`refinement/executor.rs` 为上游新测试夹具补 `response_headers: None`。
- 行尾与品牌：未新增 CRLF（`vendor/crossterm` 保持 CRLF，其余改动文件保持 LF）；上游新增改动未引入新的用户可见 Prime Agent 文案。
