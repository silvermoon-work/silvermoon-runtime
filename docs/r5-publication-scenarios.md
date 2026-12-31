# R5：真实边界门禁与场景台账

基线：`a759acf2f6ab166d526a031641be2413a5b6c8f9`。历史锚点和子断言见 [R3 台账](r3-publication-scenarios.md)，已下沉的具体切片见 [R4 台账](r4-publication-contracts.md)。本次不删除整套旧 H/G/C 断言；P 只复用部分真实观察，不能替代 N 或给同一断言重复计数。

| 入口                            | 平台与触发                                                                           | 实际运行及审计                                                                                                                                            |
| ------------------------------- | ------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------- |
| L：`ci.yml`                     | Windows、Ubuntu；每个 PR、主线 push                                                  | `npm run check`（含 Vitest 原 V01–V24、D01–D15），以及 `light.test.mjs`、`r4.test.mjs` 和 R5 CI 单元反例                                                  |
| P：`publication-host.yml`       | Windows、Ubuntu；每个 PR（无路径过滤）、敏感 push、手动                              | `test/publication-smoke.test.mjs`；`publication-coverage.mjs smoke` 校验实际 TAP，含清理记录                                                              |
| N：`publication-regression.yml` | Windows、Ubuntu；完整 diff 判定后的敏感 PR/push、每日 UTC 02:17、明确 SHA 的发布检查 | `host-app`、`host-crash`、`host-runner`、`boundaries` 四组互斥注册；`publication-coverage.mjs` 按完整的旧测试名校验 TAP；终态 gate 要求两平台全部矩阵成功 |

## 按断言归属

下表中，序号与 R3 不变。`publication-coverage.mjs` 中 H、G、C 清单的位置就是锚点编号，保留原标题、参数展开及 H37/H38 的 `ack`/`cas` 子例。报告未观察到的断言不得签为通过。

| 原锚点 / 子断言  | 当前归属与观察                                                                                                                                                                                |
| ---------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| H01b、H02b、H03b | P-02：真实 Core 手续完成后可按 CID 读取；IPC 订阅收到发布；列表不加载另一 Squad；移动前后的两个根可读。完整业务、授权、分页、订阅故障组合留 N。                                               |
| H04–H05、H07–H32 | 原完整参数在 N 的 `test/publication-host.mjs`。轻层仅认 R4 台账所列的业务/故障切片，不抵扣真实执行。                                                                                          |
| H06b             | P-06：`Runner recovers an abnormal daemon exit at claim`，杀本例 daemon，再打开同一隔离 Home 的 SQLite 与受管连接；N 完整参数照跑。                                                           |
| H33b             | P-06：`guarded execution persists its native identity before releasing business code`，子进程读取已持久化的自身身份；证据错配后重开仍隔离。进一步恢复组合留 N。                               |
| H34b             | P-06：`application denies Worker MCP resolveAndon and waits for verified isolation`，真实 MCP 拒绝 Worker；未证实隔离时，Assistant 也不能进入 Core。后续业务竞争、恢复和重启留 N。            |
| H35b             | P-05：真实 CLI IPC 与私源 FD，上传及读取 Wiki，检查内容和源租约回收；H35c 全部进口、出口、附件、回滚、junction/symlink 留 N。                                                                 |
| H36–H38、H42     | H36 仅 N 注册父例，H37/H42 的真实恢复交 P-04，H38 的真实 P/F 竞争交 P-03；旧故障注入、端点切换与重放子例仍全部执行 N。                                                                        |
| H39–H41          | P-01 核验独占与双私根隔离、共享 main 不变；P-02 观察草稿 pin 后交接；P-03 校验真实原子竞争、远端拒绝、错误端点拒绝重开与在途写入撤销。完整分页、回滚、端点切换组合留 N。                      |
| H43              | N 保留真实根分歧与跨重启隔离；不以 P-04 的无分歧正常恢复抵扣。                                                                                                                                |
| G01–G03          | P-06 重用 `guarded-execution.mjs` 的原术语及步骤：回收与自然退出、WASM verdict/trap、ACP 缺 append 无权限且不发 prompt。                                                                      |
| G04              | 原 guarded ACP 无业务回执用例留 N；L 仅保留应用契约。                                                                                                                                         |
| C15              | P-06 重用 `AC-08: kill writer at switch-after`：真 fork/kill 和 SQLite，检查请求、事实、pin、发送次数及不重放；假 Host 不代替 H42。                                                           |
| C01–C14、C16–C38 | 原样留 N `test/publication-crash.mjs`，逐参数检查终态与回收；C15 在 N 仍执行，但不重复计覆盖。                                                                                                |
| R1/R2/R3 增量    | 双 Home 和真实 pin 交接在 P；交换事实库、Host 重启/旧写者、迁移拒绝、续租失败、真实/内存合同向量及 transcript 漂移留 N 的 `publication-managed.mjs` 和 `publication-contract/real.test.mjs`。 |

P 的 TAP 门禁按父例/子观察精确匹配；保留父标题、删除观察或把同名观察移到别例都不通过。

| 门禁      | 必需子观察                                                                                                                                                                                                                                                                                                                                                                                                             |
| --------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| P-01      | `exclusive Home and cross-root isolation`：排他、双根及 main 隔离。                                                                                                                                                                                                                                                                                                                                                    |
| P-02/P-05 | `IPC subscription and unloaded Squad`；`durable pin and publication survive Core draft release`；`CLI IPC round trip creates and releases the private source lease`（记录实际创建、授权和释放）；`both Wiki roots remain readable after move`。                                                                                                                                                                        |
| P-03      | `overlapping P/F submissions and journal outcome`：journal 经受管 Home 提交，直接竞争路径使用同一原生 Kernel 和私根；两条路径持相同 expected head/pair，并在首个结果返回前分别发起原生提交。恰好一胜、另一条只接受原生 CAS 冲突。核对获胜根/fence、请求结果、SQLite 事实及无剩余 pin；journal 若输必须留下清理完成的 `STALE` 回执，不可写入业务事实。`reject remote and revoked routes` 单独核对远程、端点和在途撤销。 |
| P-04      | `lost ACK has a persisted switch and pin`；`resume restores the receipt without replay`。                                                                                                                                                                                                                                                                                                                              |
| N 增量    | R2 的两个租约参数分别校验：`content survives lease release`、`renewal fails during pin confirmation`。真实与内存同向量按 `root`、`immutable-node`、`host`、`lease`、`recovery` 的完整 `case/step` 名校验；逐项比较两侧结果后才通过 TAP 子例。H37/H38 同样必须位于 H36 下。                                                                                                                                             |

## 缓存与发布资格

依赖标识由 `scripts/publication-deps.json`、Runtime 锁和构建输入确定。工件只缓存固定上游的运行闭包；每次重建候选 Runtime，不缓存测试输出、认证或 Home。缓存内无链接，验证后在新根用相对目录链接或 Windows junction 恢复。缓存命中后损坏立即失败，不回退重建。PR 冒烟使用独立命名空间，避免 branch push 或 N 预热 PR 样本。

当前仓库不执行发布。发布方只能依赖显式发布入口同一候选 SHA 上成功的 `publication-regression-gate`：触发 ref 的运行 SHA、候选输入、选择与终态的实际 checkout、矩阵检出的 SHA 必须一致；路径门禁不能代替显式发布资格。取消、缺失、跳过、非目标 SHA 或任一平台失败均不合格。夜间须在默认分支观察到真实 `schedule` 事件，手动强制运行不能替代。跑次与分步取证不写成代码常量，记录在实施阶段证据中。
