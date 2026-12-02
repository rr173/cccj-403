# -*- coding: utf-8 -*-
"""
线格式工具（节点侧自己的副本）。

控制端目录下另有一份独立实现；双方不共享文件，
只共享 PROTOCOL.md 中预先约定的数据格式：一行一帧 UTF-8 JSON，以 '\\n' 结束。
"""
import json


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
