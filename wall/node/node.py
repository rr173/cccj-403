# -*- coding: utf-8 -*-
"""
分屏渲染节点（左屏 / 右屏）。

独立进程，独立数据目录；与控制端不共享文件，只通过 JSON 线格式通信。

行为要点：
  * 一次 PREFETCH 可携带多个区间（相交 / 不相交均可），返回各自的画面与租约；
  * 取到画面后可以断开网络，按自己的本地时钟继续按期限渲染；
  * 租约（显示资格）到期即自行抑制对应区间，不靠控制端通知；
  * 重连后用控制端时钟对账：epoch 落后、或区间归属已不属于本节点，则栅栏丢弃；
  * 控制端重启后重连，结论不变（节点只信线格式里的版本/租约/时钟）。

命令（每行一个 JSON，从 stdin 读）：
  {"cmd":"prefetch","intervals":[[lo,hi],...],"ttl":n}
  {"cmd":"offline"}
  {"cmd":"online"}
  {"cmd":"release","lease_id":"L..","last_render_seq":n}
  {"cmd":"status"}        -> 向 stdout 打一行 STATUS ...
"""
import json
import os
import socket
import sys
import threading
import time

# -I 隔离模式下 sys.path 不含脚本目录，显式加入*本节点自己的目录*
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import wire as commons


class Node:
    def __init__(self, name, port, tick_seconds):
        self.name = name
        self.port = port
        self.tick_seconds = tick_seconds
        self.lock = threading.RLock()
        self.sock = None
        self.rid = 0
        self.online = True
        self.offline_intent = False   # 主动断网为 True，不允许自动重连
        # 本地估算的控制端时钟：最近一次应答 tick + 本地流逝
        self.ctrl_tick = 0
        self.last_anchor_mono = time.monotonic()
        self.known_epoch = "V1"
        self.known_split = 40
        self.pending = None
        self.last_band = None
        self.bundles = {}          # lease_id -> bundle
        self.render_seq = 0        # 本节点已渲染的帧序号
        self.stop = False
        self._buf = b""

    # ------------------------------------------------------------ 网络
    def _connect(self):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.connect(("127.0.0.1", self.port))
        self.sock = s
        self._buf = b""
        self.online = True

    def _rpc(self, method, **params):
        """调用方须持有锁或容忍串行化；断网时抛 ConnectionError。"""
        if not self.online or self.sock is None:
            raise ConnectionError("node %s is offline" % self.name)
        self.rid += 1
        req = dict(params)
        req.update({"method": method, "node": self.name, "rid": self.rid})
        commons.send_msg(self.sock, req)
        # 一行就是对应应答（控制端按请求顺序应答）
        while b"\n" not in self._buf:
            chunk = self.sock.recv(65536)
            if not chunk:
                self.online = False
                self.sock = None
                raise ConnectionError("connection closed by controller")
            self._buf += chunk
        line, self._buf = self._buf.split(b"\n", 1)
        resp = json.loads(line.decode("utf-8"))
        self.ctrl_tick = resp.get("tick", self.ctrl_tick)
        self.last_anchor_mono = time.monotonic()
        if "active" in resp and resp["active"]:
            self.known_epoch = resp["active"]["version"]
            self.known_split = resp["active"]["split"]
        if "pending" in resp:
            self.pending = resp["pending"]
        if resp.get("last_band") is not None:
            self.last_band = resp["last_band"]
        return resp

    def estimated_tick(self):
        with self.lock:
            elapsed = (time.monotonic() - self.last_anchor_mono) / self.tick_seconds
            return int(self.ctrl_tick + elapsed)

    # ------------------------------------------------------------ 命令
    def cmd_prefetch(self, intervals, ttl):
        with self.lock:
            if not self.online:
                return {"ok": False, "error": "offline: serve from cache only"}
            try:
                resp = self._rpc("PREFETCH", intervals=intervals, ttl=ttl)
            except (ConnectionError, OSError) as exc:
                self.online = False
                self.sock = None
                return {"ok": False, "error": "link down: %s" % exc}
            if not resp.get("ok"):
                return resp
            results = []
            for b in resp["bundles"]:
                # 归属栅栏：不属于本节点的画面（含控制端直接拒授的束）不进缓存
                if b.get("owner_node") != self.name or b.get("granted") is False:
                    results.append({"interval": b["interval"], "accepted": False,
                                    "reason": b.get("reason",
                                                    "owner is %s, fenced"
                                                    % b.get("owner_node"))})
                    continue
                # 同节点一旦合法持有更新版本且区间相交的画面束，
                # 旧版缓存覆盖的那些列让位给新版（避免同节点重叠双显）；
                # 不相交的旧缓存（如带外 [0,20)）原样保留继续播。
                def ver_of(v):
                    return int(v[1:])
                for old_id in [lid for lid, old in self.bundles.items()
                               if ver_of(b["version"]) > ver_of(old["version"])
                               and self._overlap(b["interval"],
                                                 old["interval"]) > 0]:
                    self.bundles.pop(old_id, None)
                self.bundles[b["lease_id"]] = b
                results.append({"interval": b["interval"], "accepted": True,
                                "lease_id": b["lease_id"],
                                "version": b["version"],
                                "expire_tick": b["expire_tick"],
                                "reused": resp.get("reused", False)})
            return {"ok": True, "tick": resp["tick"], "results": results}

    def cmd_offline(self):
        with self.lock:
            self.offline_intent = True
            self.online = False
            if self.sock is not None:
                try:
                    self.sock.close()
                except OSError:
                    pass
                self.sock = None
            return {"ok": True, "offline": True,
                    "estimated_tick": self.estimated_tick()}

    def cmd_online(self):
        with self.lock:
            self.offline_intent = False
            try:
                self._connect()
            except OSError as exc:
                return {"ok": False, "error": "controller unreachable: %s" % exc}
            self.online = True
            # 重连先对账：拿权威时钟、当前版本、待确认状态
            state = self._rpc("GET_STATE")
            fenced = self._reconcile()
            return {"ok": True, "tick": state["tick"],
                    "active": state["active"], "pending": state.get("pending"),
                    "fenced_bundles": fenced}

    def cmd_release(self, lease_id, last_render_seq):
        with self.lock:
            if not self.online:
                return {"ok": False, "error": "offline: cannot deliver evidence"}
            b = self.bundles.get(lease_id)
            if b is None:
                return {"ok": False, "error": "no such bundle"}
            token = b["release_token"]  # 按预生成格式各自算出的核实令牌
            try:
                resp = self._rpc("RELEASE", lease_id=lease_id, token=token,
                                 last_render_seq=last_render_seq)
            except (ConnectionError, OSError) as exc:
                self.online = False
                self.sock = None
                return {"ok": False, "error": "link down: %s" % exc}
            if resp.get("ok"):
                self.bundles.pop(lease_id, None)
            return resp

    @staticmethod
    def _overlap(a, b):
        lo = max(a[0], b[0])
        hi = min(a[1], b[1])
        return max(0, hi - lo)

    @staticmethod
    def _owner_of(lo, hi, split):
        return "left" if hi <= split else "right"

    def _reconnect_if_needed(self):
        """控制端重启会顶掉旧 socket；非主动断网时自动重连并对账。"""
        if self.offline_intent or (self.online and self.sock is not None):
            return
        try:
            self._connect()
            self.online = True
            self._rpc("GET_STATE")
            self._reconcile()
        except OSError:
            self.online = False
            self.sock = None

    def _reconcile(self):
        """重连/控制端重启后的栅栏。

        丢弃条件（满足其一）：
          1. 租约已到期 —— 显示资格本身失效；
          2. 区间与重划分带相交且归属已不属于本节点 —— 不相容归属；
          3. 缓存 epoch 已不是当前版本且区间落在重划分带内。
        不与重划分带相交的区域不受影响，旧画面保留继续播（整场不停播）。
        """
        band = self.pending["band"] if self.pending else self.last_band
        fenced = []
        for lid in list(self.bundles.keys()):
            b = self.bundles[lid]
            iv = b["interval"]
            owner_now = self._owner_of(iv[0], iv[1], self.known_split)
            # 只有区间整体落入重划分带才可能发生归属不相容；
            # 与带不相交（哪怕更大的父区间部分掠过带）按带外处理，旧画面保留。
            in_band = (band is not None
                       and band[0] <= iv[0] and iv[1] <= band[1])
            expired = b["expire_tick"] <= self.ctrl_tick
            lost_owner = in_band and owner_now != self.name
            stale_epoch = in_band and b["version"] != self.known_epoch
            if expired or lost_owner or stale_epoch:
                fenced.append({"lease_id": lid, "interval": iv,
                               "stale_epoch": stale_epoch,
                               "lost_owner": lost_owner, "expired": expired})
                self.bundles.pop(lid, None)
        return fenced

    # ------------------------------------------------------------ 渲染
    def render_loop(self):
        while not self.stop:
            time.sleep(self.tick_seconds)
            with self.lock:
                # 非主动断网（控制端重启导致的掉链）：自动重连对账
                if self.sock is None and not self.offline_intent:
                    self._reconnect_if_needed()
                tick = self.estimated_tick()
                showing, suppressed = [], []
                for lid, b in sorted(self.bundles.items()):
                    if b["expire_tick"] <= tick:
                        suppressed.append({"interval": b["interval"],
                                           "lease_id": lid,
                                           "reason": "lease expired at %d" %
                                                     b["expire_tick"]})
                    else:
                        showing.append(b)
                if showing:
                    self.render_seq += 1
                parts = []
                for b in showing:
                    parts.append("%s v%s lease=%s(until %d)"
                                 % (b["interval"], b["version"],
                                    b["lease_id"], b["expire_tick"]))
                supp = ",".join("%s:%s" % (s["interval"], s["lease_id"])
                                for s in suppressed)
                print("[%s] tick=%d seq=%d SHOW=[%s] SUPPRESSED=[%s] link=%s"
                      % (self.name, tick, self.render_seq,
                         " | ".join(parts) if parts else "-",
                         supp if supp else "-",
                         "up" if self.online else "DOWN"),
                      flush=True)

    # ------------------------------------------------------------ stdin
    def stdin_loop(self):
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue
            try:
                cmd = json.loads(line)
            except json.JSONDecodeError:
                continue
            kind = cmd["cmd"]
            if kind == "prefetch":
                out = self.cmd_prefetch(cmd["intervals"], cmd.get("ttl", 10))
            elif kind == "offline":
                out = self.cmd_offline()
            elif kind == "online":
                out = self.cmd_online()
            elif kind == "release":
                out = self.cmd_release(cmd["lease_id"],
                                       cmd["last_render_seq"])
            elif kind == "status":
                with self.lock:
                    out = {"ok": True, "node": self.name,
                           "estimated_tick": self.estimated_tick(),
                           "epoch": self.known_epoch,
                           "split": self.known_split,
                           "pending": self.pending, "link":
                           "up" if self.online else "DOWN",
                           "cached": [{"lease_id": b["lease_id"],
                                       "interval": b["interval"],
                                       "version": b["version"],
                                       "expire_tick": b["expire_tick"]}
                                      for b in self.bundles.values()],
                           "render_seq": self.render_seq}
            elif kind == "shutdown":
                self.stop = True
                return
            else:
                out = {"ok": False, "error": "unknown cmd %s" % kind}
            print("STATUS %s" % json.dumps(out, sort_keys=True), flush=True)

    def run(self):
        self._connect()
        st = self._rpc("GET_STATE")
        self.known_split = st["active"]["split"]
        threading.Thread(target=self.render_loop, daemon=True).start()
        self.stdin_loop()


def main():
    name = sys.argv[1]              # left / right
    port = int(sys.argv[2])
    tick = float(sys.argv[3]) if len(sys.argv) > 3 else 0.2
    Node(name, port, tick).run()


if __name__ == "__main__":
    main()
