# -*- coding: utf-8 -*-
"""
总控 / 编排器（第三个角色：管理员与控制端时钟的驱动者、观察者）。

用本地子进程模拟三件事：
  1. 校准控制端（权威逻辑时钟 + 版本化可见平面 + 显示资格租约）；
  2. 左屏分屏节点、3. 右屏分屏节点（独立进程、独立数据目录、可断网）。

网络就是 127.0.0.1 上的 TCP：节点 offline = 关闭自己的 socket，
期间完全不与控制端通信，只按本地时钟渲染缓存。

运行：
  python3 -I orchestrator.py all        # 两个场景都跑
  python3 -I orchestrator.py a
  python3 -I orchestrator.py b
"""
import json
import os
import shutil
import socket
import subprocess
import sys
import threading
import time

ROOT = os.path.dirname(os.path.abspath(__file__))
WALL = os.path.dirname(ROOT)
CTRL_DIR = os.path.join(WALL, "controller")
NODE_DIR = os.path.join(WALL, "node")
RUN_ROOT = os.path.join(WALL, "run")
PORT = 19091
TICK = 0.15                      # 一个逻辑 tick 的墙钟秒数


# ------------------------------------------------------------------ 线格式
def rpc(port, obj, timeout=5.0):
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.settimeout(timeout)
    s.connect(("127.0.0.1", port))
    s.sendall((json.dumps(obj, sort_keys=True) + "\n").encode("utf-8"))
    f = s.makefile("r", encoding="utf-8")
    line = f.readline()
    s.close()
    return json.loads(line)


def ctl(method, **kw):
    kw.update({"method": method, "rid": 1, "node": "orchestrator"})
    return rpc(PORT, kw)


def wait_tick(target, timeout=10.0):
    """等控制端逻辑时钟到达 target（时钟在控制端进程内独立推进）。"""
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = ctl("GET_STATE")
            if last["tick"] >= target:
                return last["tick"]
        except OSError:
            pass
        time.sleep(TICK / 2)
    raise RuntimeError("tick %d not reached (last=%s)" % (target, last))


class Proc:
    def __init__(self, name, cmd, cwd, logf, color):
        self.name = name
        self.logf = logf
        self.color = color
        self.p = subprocess.Popen(
            cmd, cwd=cwd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, text=True, bufsize=1)
        threading.Thread(target=self._pump, daemon=True).start()

    def _pump(self):
        for line in self.p.stdout:
            line = line.rstrip("\n")
            self.logf.write(line + "\n")
            self.logf.flush()
            print("%s%-14s\x1b[0m %s" % (self.color, self.name, line),
                  flush=True)

    def send(self, obj):
        self.p.stdin.write(json.dumps(obj, sort_keys=True) + "\n")
        self.p.stdin.flush()

    def stop(self, fast=False):
        if fast:
            # 控制器不读 stdin，直接终止；状态已在每次事件时 fsync
            self.p.terminate()
            try:
                self.p.wait(timeout=2)
            except Exception:
                self.p.kill()
            return
        try:
            self.send({"cmd": "shutdown"})
            self.p.wait(timeout=3)
        except Exception:
            self.p.terminate()
            try:
                self.p.wait(timeout=2)
            except Exception:
                self.p.kill()


class Harness:
    def __init__(self, tag):
        self.tag = tag
        self.dir = os.path.join(RUN_ROOT, tag)
        self.ctrl_state = os.path.join(self.dir, "ctrl-state")
        self.left_state = os.path.join(self.dir, "left-node")
        self.right_state = os.path.join(self.dir, "right-node")
        for d in (self.ctrl_state, self.left_state, self.right_state):
            os.makedirs(d, exist_ok=True)
        self.log = open(os.path.join(self.dir, "transcript.log"), "w",
                        encoding="utf-8")
        self.queries = []
        self.procs = []
        self.controller = None
        self.left = None
        self.right = None

    def banner(self, text):
        line = "=" * 78
        print("\n\033[1;36m%s\n%s\n%s\033[0m" % (line, text, line), flush=True)
        self.log.write("\n%s\n%s\n" % (line, text))

    def note(self, text):
        print("\033[1;33m>>> %s\033[0m" % text, flush=True)
        self.log.write(">>> %s\n" % text)

    def start_controller(self, fresh=False):
        if fresh and os.path.isdir(self.ctrl_state):
            shutil.rmtree(self.ctrl_state)
            os.makedirs(self.ctrl_state, exist_ok=True)
        if self.controller is not None:
            self.controller.stop(fast=True)
        self.controller = Proc(
            "controller",
            [sys.executable, "-I", os.path.join(CTRL_DIR, "controller.py"),
             "--port", str(PORT), "--state", self.ctrl_state,
             "--tick-seconds", str(TICK), "--initial-split", "40"],
            CTRL_DIR, self.log, "\x1b[35m")
        self.procs = [self.controller] + [p for p in self.procs
                                          if p is not self.controller]
        # 等端口可用
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            try:
                ctl("GET_STATE")
                return
            except OSError:
                time.sleep(0.05)
        raise RuntimeError("controller did not come up")

    def start_nodes(self):
        common = [sys.executable, "-I", os.path.join(NODE_DIR, "node.py")]
        self.left = Proc("left-node", common + ["left", str(PORT), str(TICK)],
                         NODE_DIR, self.log, "\x1b[32m")
        self.right = Proc("right-node", common + ["right", str(PORT), str(TICK)],
                          NODE_DIR, self.log, "\x1b[36m")
        self.procs += [self.left, self.right]
        time.sleep(0.4)

    def node_cmd(self, proc, obj, settle=0.2):
        proc.send(obj)
        time.sleep(settle)

    def query(self, lo, hi, why):
        r = ctl("QUERY", lo=lo, hi=hi)
        row = {"at_tick": r["tick"], "interval": [lo, hi],
               "served_version": r["served_version"], "state": r["state"],
               "in_band": r["in_redivided_band"],
               "blocking": [x["lease_id"] for x in r["blocking_for_cutover"]],
               "leases": [(x["lease_id"], x["node"], x["version"],
                           x["interval_lo"], x["interval_hi"],
                           x["expire_tick"], x.get("released", False))
                          for x in r["active_leases_on_interval"]],
               "why": why}
        self.queries.append(row)
        print("    QUERY [%d,%d) @t%d -> version=%s state=%s in_band=%s "
              "blocking=%s leases=%s"
              % (lo, hi, row["at_tick"], row["served_version"], row["state"],
                 row["in_band"], row["blocking"], row["leases"]), flush=True)
        return r

    def assert_true(self, cond, msg):
        assert cond, "ASSERT FAILED: %s" % msg
        print("    \033[32m[assert]\033[0m %s" % msg, flush=True)

    def close(self):
        for p in reversed(self.procs):
            p.stop()
        with open(os.path.join(self.dir, "queries.json"), "w",
                  encoding="utf-8") as f:
            json.dump(self.queries, f, ensure_ascii=False, indent=2,
                      sort_keys=True)
        self.log.close()


    def confirm_expect_blocked(self, lease_ids, msg):
        r = ctl("CONFIRM_CUTOVER")
        got = {x["lease_id"] for x in r.get("blocking", [])}
        self.assert_true(not r["ok"], msg + "（切入被拒绝）")
        self.assert_true(set(lease_ids).issubset(got),
                         msg + "（阻塞租约含 %s，实际 %s）"
                         % (lease_ids, sorted(got)))
        return r

    def confirm_expect_ok(self, msg):
        r = ctl("CONFIRM_CUTOVER")
        self.assert_true(r["ok"], msg + "；应答=%s" % json.dumps(
            r, ensure_ascii=False, sort_keys=True))
        return r


# ------------------------------------------------------------------ 场景 A
def scenario_a():
    h = Harness("scenario-a-lease-expiry")
    try:
        h.banner("场景 A：交界 40 -> 35，旧节点断网渲染，等待旧资格*到期*才切入")
        h.start_controller(fresh=True)
        h.start_nodes()
        wait_tick(1)

        h.note("t=2 左屏一次预取两个区间（同一请求，含相交与不相交带）："
               "[0,20) 与带不相交给长租约(到期26)、[20,40) 与带相交给短租约(到期12)")
        h.node_cmd(h.left, {"cmd": "prefetch", "intervals": [
            {"interval": [0, 20], "ttl": 24},
            {"interval": [20, 40], "ttl": 10}]})
        h.note("t=3 右屏预取 [40,60)（V1 下归属右屏，与带不相交，到期27）")
        h.node_cmd(h.right, {"cmd": "prefetch",
                             "intervals": [{"interval": [40, 60], "ttl": 24}]})

        wait_tick(5)
        h.note("t=5 管理员发起重校：split 40 -> 35，重划分带 = [35,40)")
        r = ctl("RECALIBRATE", new_split=35)
        h.assert_true(r["ok"] and r["pending"]["band"] == [35, 40],
                       "V2 进入 PENDING，带=[35,40)")
        h.note("左屏随即断网：只凭本地缓存与本地时钟渲染，不再联系控制端")
        h.node_cmd(h.left, {"cmd": "offline"})

        wait_tick(7)
        h.query(0, 20, "未受影响区域（带外）")
        h.query(20, 35, "左屏稳定区，与带不相交")
        h.query(35, 40, "重划分带本体")
        h.query(40, 60, "右屏区域，带外")

        h.note("t=8 旧资格尚未到期，管理员尝试确认切入 —— 必须被拒绝")
        h.confirm_expect_blocked(["L2"], "t=8 切入被 L2 阻塞")

        h.note("左屏离线期间重复请求已预取的旧坐标：离线，只能吃缓存，结论不变")
        h.node_cmd(h.left, {"cmd": "prefetch", "intervals": [
            {"interval": [0, 20], "ttl": 24},
            {"interval": [20, 40], "ttl": 10}]})

        h.note("t=9 控制端重启：事件日志回放，PENDING/租约/时钟全部恢复")
        h.start_controller()
        st = ctl("GET_STATE")
        h.assert_true(st["pending"] is not None
                      and st["pending"]["band"] == [35, 40],
                       "重启后 PENDING 与重划分带完整恢复，时钟不倒流(t=%d)"
                       % st["tick"])
        h.confirm_expect_blocked(["L2"], "重启后切入仍被 L2 拒绝")

        h.note("t=10 左屏依旧断网，本地渲染：L2 未到期，带内外都还在播 V1")
        h.query(35, 40, "带内：仍服务 V1，L2 有效")
        h.query(0, 20, "带外：L1 有效，整场未停播")

        h.note("等待 t=12：L2（覆盖带 [35,40)）到期；L1 因租约更长仍有效")
        wait_tick(12)
        time.sleep(0.35)           # 让节点本地渲染循环打印抑制行
        h.query(35, 40, "L2 到期后查询带内：已无有效旧资格")
        h.query(0, 20, "L1 仍有效：未受影响的 0..20 列继续播，没有整场停播")
        r = h.confirm_expect_ok("阻塞资格清零，V2 原子切入")
        h.assert_true(ctl("GET_STATE")["active"]["version"] == "V2",
                       "当前服务版本 = V2，split=35")

        h.note("左屏恢复网络：重连对账。L2 已过期/失归属被栅栏，L1 带外保留")
        h.node_cmd(h.left, {"cmd": "online"}, settle=0.4)
        h.note("左屏用旧坐标 [20,40) 再请求：V2 下 owner=right，节点直接拒收")
        h.node_cmd(h.left, {"cmd": "prefetch",
                            "intervals": [[20, 40]], "ttl": 8})

        h.note("切入后控制端再次重启：V2 必须持久化，结论不变")
        h.start_controller()
        st = ctl("GET_STATE")
        h.assert_true(st["active"]["version"] == "V2"
                      and st["pending"] is None,
                       "重启后仍是 V2 稳定态")
        # 节点自动重连（非主动断网），随后左屏显式再对账一次
        time.sleep(0.35)
        h.node_cmd(h.left, {"cmd": "online"}, settle=0.3)
        h.note("右屏在重启恢复后预取新归属区 [35,60)（V2 束，覆盖重划分带）")
        h.node_cmd(h.right, {"cmd": "online"}, settle=0.2)
        h.node_cmd(h.right, {"cmd": "prefetch",
                             "intervals": [[35, 60]], "ttl": 10},
                   settle=0.4)
        h.query(35, 40, "重启后查询带内：V2")
        h.query(0, 20, "重启后查询带外：L1 仍在播 V1 画面直至其自身到期")
        h.query(30, 45, "跨带区间查询：服务版本 V2")
        h.banner("场景 A 结束：全窗未停播；带内零双版本并存，切入严格晚于旧资格终止")
    finally:
        h.close()


# ------------------------------------------------------------------ 场景 B
def scenario_b():
    h = Harness("scenario-b-verifiable-evidence")
    try:
        h.banner("场景 B：节点在线，凭“结束显示的可核实证据”提前安全切入")
        h.start_controller(fresh=True)
        h.start_nodes()
        wait_tick(1)

        h.node_cmd(h.left, {"cmd": "prefetch", "intervals": [
            {"interval": [0, 20], "ttl": 25},
            {"interval": [20, 40], "ttl": 25}]})
        h.node_cmd(h.right, {"cmd": "prefetch",
                             "intervals": [{"interval": [40, 60], "ttl": 25}]})
        wait_tick(5)
        ctl("RECALIBRATE", new_split=35)

        wait_tick(7)
        h.confirm_expect_blocked(["L2"], "t=7 证据未到，切入被拒绝")

        h.note("伪造证据必须被识破：错误令牌的 RELEASE 被拒绝")
        bad = ctl("RELEASE", lease_id="L2", token="forged-token",
                  last_render_seq=7)
        h.assert_true(not bad["ok"], "伪造令牌被拒绝")

        h.note("左屏对带内资格 L2 上报可核实结束显示证据（租约令牌+末帧序号）")
        h.node_cmd(h.left, {"cmd": "release", "lease_id": "L2",
                            "last_render_seq": 9}, settle=0.3)
        h.query(35, 40, "证据登记后查询带内：L2 已 released，不再阻塞")
        r = h.confirm_expect_ok("证据充分，V2 在租约自然到期前安全切入")

        h.note("重复提交同一份证据是幂等的，不会产生第二份结论")
        again = ctl("RELEASE", lease_id="L2",
                    token="tok-L2", last_render_seq=9)
        h.assert_true(again["ok"] and again.get("duplicate"),
                       "重复证据幂等返回")

        h.note("带外 L1 不受影响：左屏 [0,20) 旧画面继续播")
        h.query(0, 20, "带外仍 V1 资格在播")
        h.note("左屏重连对账（GET_STATE）后再看本地状态：epoch=V2，缓存只剩带外 L1")
        h.node_cmd(h.left, {"cmd": "online"}, settle=0.3)
        h.node_cmd(h.left, {"cmd": "status"})
        h.banner("场景 B 结束：可核实证据驱动切入；伪造被拒、重复幂等、带外不停播")
    finally:
        h.close()


def main():
    which = sys.argv[1] if len(sys.argv) > 1 else "all"
    if which in ("a", "all"):
        scenario_a()
    if which in ("b", "all"):
        scenario_b()
    print("\n运行产物在 %s（transcript.log 全量流水，queries.json 查询台账）"
          % RUN_ROOT)


if __name__ == "__main__":
    main()
