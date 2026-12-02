# -*- coding: utf-8 -*-
"""
校准控制端（逻辑时钟权威 + 版本化可见平面 + 显示资格租约）。

独立进程，独立数据目录。节点与本进程之间不共享任何文件，
唯一的共享物是 PROTOCOL.md 里预先约定的 JSON 线格式（数据格式）。

用法:
  python3 -I controller.py --port PORT --state DIR --tick-seconds FLOAT

状态用只追加事件日志持久化；重启后回放，时钟从最后一次持久化的 tick 继续，
不会倒流。
"""
import argparse
import json
import os
import socket
import threading
import time

# ---------------------------------------------------------------- 线格式
# 每帧：一行 UTF-8 JSON，以 '\n' 结束。节点和控制端各自实现同样的打包/解包。
def send_msg(sock, obj):
    sock.sendall((json.dumps(obj, sort_keys=True) + "\n").encode("utf-8"))


def recv_lines(sock):
    buf = b""
    while True:
        chunk = sock.recv(65536)
        if not chunk:
            return
        buf += chunk
        while b"\n" in buf:
            line, buf = buf.split(b"\n", 1)
            if line.strip():
                yield json.loads(line.decode("utf-8"))


def overlap(a_lo, a_hi, b_lo, b_hi):
    return max(0, min(a_hi, b_hi) - max(a_lo, b_lo))


class DurableLog:
    """只追加事件日志，重启时按序回放。"""

    def __init__(self, path):
        self.path = path
        os.makedirs(os.path.dirname(path), exist_ok=True)
        self.f = open(path, "a", buffering=1)
        self.lock = threading.Lock()

    def append(self, event):
        with self.lock:
            self.f.write(json.dumps(event, sort_keys=True) + "\n")
            self.f.flush()
            os.fsync(self.f.fileno())

    @staticmethod
    def replay(path):
        events = []
        if os.path.exists(path):
            with open(path, "r", encoding="utf-8") as f:
                for line in f:
                    if line.strip():
                        events.append(json.loads(line))
        return events


class Controller:
    MAX_LEASE_TTL = 30

    def __init__(self, port, state_dir, tick_seconds):
        self.port = port
        self.tick_seconds = tick_seconds
        self.log = DurableLog(os.path.join(state_dir, "events.log"))
        self.lock = threading.RLock()
        # 内存状态（全部可由事件日志重建）
        self.now = 0
        self.versions = []          # [{version, split, since_tick}]，有序
        self.pending = None         # None 或 {new_version, split, band:[lo,hi], since_tick}
        self.leases = []            # 已授予的显示资格（含过期/已释放，留作审计）
        self.releases = {}          # lease_id -> 证据
        self.seq = 0
        self.last_band = None      # 最近一次重划分带（切入后仍保留，供节点对账）
        self._replay()
        self._stopping = False

    # ------------------------------------------------------------ 回放
    def _replay(self):
        for ev in DurableLog.replay(self.log.path):
            self._apply(ev, persist=False)

    def _persist_apply(self, event):
        self.log.append(event)
        self._apply(event, persist=False)

    def _apply(self, ev, persist):
        kind = ev["event"]
        if kind == "bootstrap":
            self.now = ev["tick"]
            self.versions = [dict(ev["active"])]
        elif kind == "tick":
            self.now = ev["tick"]
        elif kind == "recalibrate":
            self.now = ev["tick"]
            self.pending = dict(ev["pending"])
        elif kind == "grant":
            self.leases.append(dict(ev["lease"]))
        elif kind == "release":
            self.releases[ev["lease_id"]] = dict(ev["evidence"])
        elif kind == "cutover":
            self.now = ev["tick"]
            self.versions.append(dict(ev["active"]))
            self.pending = None
            self.last_band = list(ev["band"]) if ev.get("band") else None
        else:
            raise ValueError("unknown event: %s" % kind)

    # ------------------------------------------------------------ 工具
    def _next_seq(self):
        self.seq += 1
        return self.seq

    def _active(self):
        return self.versions[-1]

    def _expired(self, lease, tick=None):
        tick = self.now if tick is None else tick
        return lease["expire_tick"] <= tick or lease["lease_id"] in self.releases

    def _blocking_leases(self, band):
        """受影响带上仍有效的*旧版*显示资格 —— 安全切入的唯一障碍。"""
        lo, hi = band
        out = []
        for lc in self.leases:
            if self._expired(lc):
                continue
            if lc["version"] != self._active()["version"]:
                continue
            if overlap(lc["interval_lo"], lc["interval_hi"], lo, hi) > 0:
                out.append(lc)
        return out

    def _frame_id(self, version, lo, hi, n):
        # 画面内容由“版本 + 区间 + 序号”派生；格式预先约定，双方各自生成
        return "F_v%s_[%d,%d)_#%d" % (version, lo, hi, n)

    def _nonce(self, lease_id):
        # 确定性令牌：控制端与节点都按同一公式各自计算，控制端据此核实证据
        return "tok-" + lease_id

    # ------------------------------------------------------------ 请求处理
    def handle(self, req):
        with self.lock:
            m = req.get("method")
            if m == "PING":
                return {"ok": True, "tick": self.now,
                        "active": self._active(), "pending": self.pending}

            if m == "GET_STATE":
                return {"ok": True, "tick": self.now,
                        "active": self._active(), "pending": self.pending,
                        "last_band": self.last_band,
                        "versions": self.versions}

            if m == "PREFETCH":
                return self._prefetch(req)
            if m == "RECALIBRATE":
                return self._recalibrate(req)

            if m == "RELEASE":
                return self._release(req)

            if m == "CONFIRM_CUTOVER":
                return self._confirm(req)

            if m == "QUERY":
                return self._query(req)

            return {"ok": False, "error": "unknown method: %s" % m}

    def _prefetch(self, req):
        node = req["node"]
        ttl = max(1, min(int(req.get("ttl", 10)), self.MAX_LEASE_TTL))
        active = self._active()
        ver = active["version"]
        # 一次预取可覆盖任意多个区间：相交、相邻或完全不相交都各自独立授权
        intervals = req.get("intervals")
        if intervals is None:
            intervals = [[int(req["lo"]), int(req["hi"])]]

        bundles, reused_all = [], True
        for raw in intervals:
            # 区间项可以是 [lo,hi]，或 {"interval":[lo,hi],"ttl":n}
            if isinstance(raw, dict):
                lo, hi = int(raw["interval"][0]), int(raw["interval"][1])
                iv_ttl = max(1, min(int(raw.get("ttl", ttl)),
                                    self.MAX_LEASE_TTL))
            else:
                lo, hi = int(raw[0]), int(raw[1])
                iv_ttl = ttl
            if not (0 <= lo < hi):
                return {"ok": False, "error": "bad interval %r" % raw}

            # 服务端归属校验：V2 下 [35,40) 归右屏，
            # 左屏拿旧坐标 [20,40) 来请求直接拒绝，不授予任何显示资格
            owner = self._owner_of(lo, hi, active["split"])
            if owner != node:
                bundles.append({"interval": [lo, hi], "owner_node": owner,
                                "granted": False,
                                "reason": "owner is %s under %s"
                                          % (owner, ver)})
                continue

            # 幂等：同一节点对同一区间、同一当前版本重复请求，返回同一份资格，
            # 不因为重复请求而延长/缩短资格（结论因此保持稳定）。
            existing = next((lc for lc in self.leases
                             if lc["node"] == node and lc["version"] == ver
                             and lc["interval_lo"] == lo
                             and lc["interval_hi"] == hi
                             and not self._expired(lc)), None)
            if existing is not None:
                bundles.append(self._bundle(existing))
                continue

            reused_all = False
            lease = {
                "lease_id": "L%d" % self._next_seq(),
                "node": node,
                "version": ver,
                "interval_lo": lo,
                "interval_hi": hi,
                "grant_tick": self.now,
                "expire_tick": self.now + iv_ttl,
                "split_at_grant": active["split"],
            }
            self._persist_apply({"event": "grant", "lease": lease})
            bundles.append(self._bundle(lease))

        return {"ok": True, "tick": self.now, "reused": reused_all,
                "bundles": bundles}

    @staticmethod
    def _owner_of(lo, hi, split):
        # 完全在交界左侧归左屏；跨越或位于交界右侧归右屏。
        # 于是 40->35 后，左屏拿旧坐标 [20,40) 请求会被判给右屏而被节点拒收。
        return "left" if hi <= split else "right"

    def _bundle(self, lc):
        # 这就是节点间唯一共享的东西：预先约定的数据格式
        return {
            "format": "wall-frame-bundle/v1",
            "version": lc["version"],
            "interval": [lc["interval_lo"], lc["interval_hi"]],
            "owner_node": self._owner_of(lc["interval_lo"],
                                         lc["interval_hi"],
                                         lc["split_at_grant"]),
            "lease_id": lc["lease_id"],
            "grant_tick": lc["grant_tick"],
            "expire_tick": lc["expire_tick"],
            "frames": [self._frame_id(lc["version"], lc["interval_lo"],
                                      lc["interval_hi"], n)
                       for n in range(3)],
            "release_token": self._nonce(lc["lease_id"]),
        }

    def _recalibrate(self, req):
        if self.pending is not None:
            return {"ok": False, "error": "recalibration already pending",
                    "pending": self.pending}
        new_split = int(req["new_split"])
        cur = self._active()
        old_split = cur["split"]
        if new_split == old_split:
            return {"ok": False, "error": "split unchanged"}
        band = [min(old_split, new_split), max(old_split, new_split)]
        pending = {
            "new_version": "V%d" % (len(self.versions) + 1),
            "split": new_split,
            "band": band,
            "since_tick": self.now,
        }
        self._persist_apply({"event": "recalibrate", "tick": self.now,
                             "pending": pending})
        return {"ok": True, "tick": self.now, "pending": pending,
                "blocking": [self._lease_view(l)
                             for l in self._blocking_leases(band)]}

    def _release(self, req):
        lease_id = req["lease_id"]
        token = req.get("token", "")
        expected = self._nonce(lease_id)
        if token != expected:
            return {"ok": False, "error": "bad release token (evidence not verifiable)"}
        lc = next((l for l in self.leases if l["lease_id"] == lease_id), None)
        if lc is None:
            return {"ok": False, "error": "unknown lease"}
        if lease_id in self.releases:
            return {"ok": True, "tick": self.now, "duplicate": True,
                    "evidence": self.releases[lease_id]}
        evidence = {
            "lease_id": lease_id,
            "node": lc["node"],
            "last_render_seq": int(req["last_render_seq"]),
            "tick": self.now,
            "token": token,
        }
        self._persist_apply({"event": "release", "lease_id": lease_id,
                             "evidence": evidence})
        return {"ok": True, "tick": self.now, "evidence": evidence}

    def _lease_view(self, lc):
        v = dict(lc)
        v["released"] = lc["lease_id"] in self.releases
        return v

    def _confirm(self, req):
        if self.pending is None:
            return {"ok": False, "error": "no pending recalibration"}
        band = self.pending["band"]
        blocking = self._blocking_leases(band)
        if blocking:
            return {"ok": False,
                    "error": "old display qualifications still valid on re-divided band",
                    "tick": self.now, "band": band,
                    "blocking": [self._lease_view(l) for l in blocking]}
        active = {"version": self.pending["new_version"],
                  "split": self.pending["split"],
                  "since_tick": self.now}
        self._persist_apply({"event": "cutover", "tick": self.now,
                             "active": active, "band": band})
        return {"ok": True, "tick": self.now, "active": active, "band": band}

    def _query(self, req):
        lo = int(req["lo"])
        hi = int(req["hi"])
        band = self.pending["band"] if self.pending else None
        affected = bool(band and overlap(lo, hi, band[0], band[1]) > 0)
        active_leases = [self._lease_view(l) for l in self.leases
                         if not self._expired(l)
                         and overlap(l["interval_lo"], l["interval_hi"], lo, hi) > 0]
        return {
            "ok": True, "tick": self.now, "query_interval": [lo, hi],
            "served_version": self._active()["version"],
            "state": "PENDING" if self.pending else "STABLE",
            "in_redivided_band": affected,
            "blocking_for_cutover": [self._lease_view(l) for l in
                                     self._blocking_leases(band)] if band else [],
            "active_leases_on_interval": active_leases,
        }

    # ------------------------------------------------------------ 时钟
    def clock_loop(self):
        while not self._stopping:
            time.sleep(self.tick_seconds)
            with self.lock:
                if self._stopping:
                    return
                self._persist_apply({"event": "tick", "tick": self.now + 1})

    def serve(self):
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("127.0.0.1", self.port))
        srv.listen(8)
        srv.settimeout(0.5)
        print("[controller] listening on 127.0.0.1:%d state=%s tick=%.2fs"
              % (self.port, self.log.path, self.tick_seconds), flush=True)
        t = threading.Thread(target=self.clock_loop, daemon=True)
        t.start()
        try:
            while not self._stopping:
                try:
                    conn, _ = srv.accept()
                except socket.timeout:
                    continue
                threading.Thread(target=self._conn, args=(conn,),
                                 daemon=True).start()
        finally:
            self._stopping = True
            srv.close()

    def _conn(self, conn):
        with conn:
            for req in recv_lines(conn):
                try:
                    resp = self.handle(req)
                except Exception as exc:  # 协议错误不拖垮进程
                    resp = {"ok": False, "error": "%s: %s" %
                           (type(exc).__name__, exc)}
                with self.lock:
                    resp.setdefault("tick", self.now)
                    resp["active"] = self._active()
                    resp["pending"] = self.pending
                resp["rid"] = req.get("rid")
                send_msg(conn, resp)

    def bootstrap_if_empty(self, initial_split):
        with self.lock:
            if not self.versions:
                self._persist_apply({
                    "event": "bootstrap", "tick": 0,
                    "active": {"version": "V1", "split": initial_split,
                               "since_tick": 0}})


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--state", required=True)
    ap.add_argument("--tick-seconds", type=float, default=0.2)
    ap.add_argument("--initial-split", type=int, default=40)
    args = ap.parse_args()
    c = Controller(args.port, args.state, args.tick_seconds)
    c.bootstrap_if_empty(args.initial_split)
    c.serve()


if __name__ == "__main__":
    main()
