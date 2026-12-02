# 线格式协议（控制端与节点之间唯一的共享物）

控制端、左屏节点、右屏节点是三个独立进程，各自有独立代码目录和独立运行时
数据目录，**不共享任何文件**。它们共享的只是本文件预先约定的数据格式。

## 传输

- 127.0.0.1 上的 TCP，短连接或长连接均可；
- 一帧 = 一行 UTF-8 JSON，以 `\n` 结束（NDJSON）；
- 控制端严格按请求顺序应答，应答回带相同 `rid`。

## 消息

### PREFETCH（一次可覆盖多个区间，相交/不相交均可）

请求：

```json
{"method":"PREFETCH","node":"left","rid":1,"ttl":12,
 "intervals":[[0,20],[20,40]]}
```

应答：每个区间一束画面 `wall-frame-bundle/v1`，附带独立显示资格（租约）。
同一节点对同一区间、同一当前版本重复请求时返回同一份租约（幂等，不延期）。
区间项支持 `[lo,hi]` 或 `{"interval":[lo,hi],"ttl":n}`（同一次预取里
不同区间可给不同 TTL，分别模拟带外长租约与带内短租约）。
若区间在当前版本下不属于请求节点，控制端返回
`{"granted":false,"owner_node":...}`，不授予任何资格。

```json
{"ok":true,"tick":3,"reused":false,
 "bundles":[{"format":"wall-frame-bundle/v1","version":"V1",
   "interval":[20,40],"owner_node":"left","lease_id":"L2",
   "grant_tick":3,"expire_tick":15,
   "frames":["F_v1_[20,40)_#0","F_v1_[20,40)_#1","F_v1_[20,40)_#2"],
   "release_token":"tok-L2"}]}
```

### GET_STATE / PING

返回权威逻辑时钟 `tick`、当前生效版本 `active{version,split}`、
待确认重校 `pending{new_version,split,band}`、最近重划分带 `last_band`。

### RECALIBRATE

`{"method":"RECALIBRATE","new_split":35}` → 生成新版本与重划分带
（40→35 时带为 `[35,40)`），状态置 `PENDING`，不改变当前服务版本。

### RELEASE（结束显示的可核实证据）

`{"method":"RELEASE","lease_id":"L2","token":"tok-L2",
  "last_render_seq":9}`

令牌公式 `tok-<lease_id>` 由格式预先约定，双方各自计算，控制端据此核实；
伪造令牌被拒，重复提交幂等。

### CONFIRM_CUTOVER

仅当重划分带上不存在仍有效（未到期且未获证据释放）的**旧版**租约时，
才原子切入新版本；否则返回 `ok=false` 与阻塞租约清单。

### QUERY

`{"method":"QUERY","lo":35,"hi":40}` → 返回该区间当前服务版本、
PENDING/STABLE 状态、是否落在重划分带、阻塞租约与区间上有效租约清单。

## 节点本地规则

1. 租约到期即本地抑制对应区间，无需控制端通知；
2. 重连后以 `GET_STATE` 对账：过期、重划分带内失去归属、或带内 epoch
   落后的缓存一律栅栏丢弃；带外旧画面保留继续播；
3. 预取到 `owner_node` 不是自己的画面束（或 `granted=false`）直接拒收；
4. 归属规则（双方各自实现，同一公式）：区间完全在 split 左侧归 left，
   跨越或位于 split 右侧归 right。因此 split 40→35 后，左屏拿旧坐标
   `[20,40)` 请求会被判给 right 而拒收，杜绝不相容归属上屏；
5. 主动断网（offline）不自动重连；控制端重启导致的掉链会自动重连并对账。
