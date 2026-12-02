# 版本化可见平面的安全重校模拟（split 40 → 35）

三个本地进程，各有独立代码目录与独立运行时数据目录，**不共享文件**；
节点与控制端之间唯一的共享物是 `PROTOCOL.md` 预先约定的数据格式
（NDJSON over TCP）。

| 角色 | 进程 | 数据目录（运行时生成，互不可见） |
| --- | --- | --- |
| 校准控制端：权威逻辑时钟、版本化可见平面、显示资格租约、只追加事件日志 | `controller/controller.py` | `run/<场景>/ctrl-state/` |
| 左屏分屏节点：预取缓存、断网本地渲染、到期抑制、归属/epoch 栅栏 | `node/node.py left` | `run/<场景>/left-node/` |
| 右屏分屏节点：同上 | `node/node.py right` | `run/<场景>/right-node/` |

编排器 `orchestrator/orchestrator.py` 是管理员/时钟驱动者，拉起三个进程、
按控制端 tick 推进时间线、发起重校与确认、落查询台账。

## 运行

```bash
python3 -I orchestrator/orchestrator.py all   # 两个场景
python3 -I orchestrator/orchestrator.py a     # 仅场景 A：等旧资格到期
python3 -I orchestrator/orchestrator.py b     # 仅场景 B：可核实结束显示证据
```

产物：

- `run/<场景>/transcript.log`：三进程合并全量流水（与终端同内容）；
- `run/<场景>/queries.json`：每次 QUERY 的区间、看到的版本、阻塞租约台账；
- `run/<场景>/ctrl-state/events.log`：控制端持久化事件（重启即回放）。

## 模型

- 可见平面用小整数列坐标，`split` 为两屏交界。V1 split=40，V2 split=35，
  被重新划分的带 = `[35,40)`。
- 每次 PREFETCH 对每个区间授予一束画面 `wall-frame-bundle/v1` 与一份
  显示资格（租约）`[grant_tick, expire_tick)`。一次请求可携带多个
  相交/不相交区间，各带各的 TTL。
- RECALIBRATE 只产生 PENDING 的新版本，**不改变当前服务版本**。
- CONFIRM_CUTOVER 是唯一的切入点：重划分带上只要还有一份未到期、
  未被证据释放的**旧版**租约，就返回 `ok=false` 并附阻塞清单；
  条件满足才原子写入新版本（持久化事件 `cutover`）。
- 节点规则：租约到期本地自行抑制；重连以 GET_STATE 对账，只栅栏
  严格落入带内且过期/失归属/epoch 落后的缓存，带外旧画面保留；
  收到 `granted=false` 或 owner 不是自己的束直接拒收。
- 归属规则双方同公式：区间完全在 split 左侧归 left，跨越或位于右侧归 right。
  所以 split=35 后左屏拿旧坐标 `[20,40)` 请求会被判给 right 并被拒收。

## 场景 A：旧节点断网，等旧资格**到期**才切入（`orchestrator.py: scenario_a`）

时间线（tick 取自控制端权威时钟）：

1. t=2 左屏一次预取两区间：`[0,20)`（带外，长租约到期 26）与
   `[20,40)`（与带相交，短租约到期 12）；t=4 右屏取 `[40,60)`。
2. t=5 重校 40→35，带 `[35,40)`，V2 进入 PENDING；左屏随即主动断网，
   之后完全不与控制端通信，按本地时钟继续渲染缓存。
3. t=8 确认切入 → **被拒**，阻塞租约 L2（覆盖带的旧资格）。
4. 断网期间左屏重复请求旧坐标 → 离线只吃缓存，结论不变。
5. t=9 控制端重启 → 事件日志回放，PENDING、租约、时钟全部恢复、不倒流；
   再次确认仍被 L2 拒绝。
6. t=12 L2 到期：节点本地把 `[20,40)` 移入 SUPPRESSED，而 `[0,20)` 的 L1
   租约更长，**继续播 V1 画面——未受影响的 0..20 列与整场都没有停播**。
7. t=14 带内再无有效旧资格，CONFIRM 成功，V2 原子切入（绝不早于 L2 终止）。
8. 左屏恢复网络：对账栅栏 L2（已过期/失归属），保留 L1；左屏用旧坐标
   `[20,40)` 再请求 → 控制端与节点双侧都判 owner=right 而拒收。
9. 控制端再次重启 → V2 稳定态持久化；右屏恢复后取到 V2 的 `[35,60)` 束。

## 场景 B：凭“结束显示的可核实证据”提前安全切入（`scenario_b`）

1. 同样的预取与重校；t=7 无证据确认 → 被 L2 拒绝。
2. 伪造令牌的 RELEASE → `bad release token` 被拒。
3. 左屏用束里预生成的 `release_token`（格式约定 `tok-<lease_id>`，
   双方各自计算）+ 末帧序号上报 L2 结束显示 → 证据登记，可核实。
4. t=9 确认成功，V2 在租约自然到期之前切入；重复提交同一证据幂等；
   带外 L1 继续播，整场不停播。

## 查询台账（queries.json 字段）

每条含：查询时刻 `at_tick`、区间 `interval`、看到的版本 `served_version`、
PENDING/STABLE、是否落在重划分带、阻塞切入的租约 id、区间上有效租约
`(租约id, 节点, 版本, 起点, 终点, 到期tick, 是否已释放)` 与查询原因。
