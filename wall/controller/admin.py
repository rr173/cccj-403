# -*- coding: utf-8 -*-
"""
管理员 CLI：向校准控制端发起单次 RPC。
用法示例：
  python3 -I admin.py PORT RECALIBRATE 35
  python3 -I admin.py PORT CONFIRM
  python3 -I admin.py PORT QUERY 35 40
  python3 -I admin.py PORT STATE
"""
import json
import socket
import sys


def rpc(port, obj):
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.connect(("127.0.0.1", port))
    s.sendall((json.dumps(obj, sort_keys=True) + "\n").encode("utf-8"))
    f = s.makefile("r", encoding="utf-8")
    line = f.readline()
    s.close()
    return json.loads(line)


def main():
    port = int(sys.argv[1])
    method = sys.argv[2].upper()
    rid = 1
    if method == "RECALIBRATE":
        req = {"method": "RECALIBRATE", "rid": rid,
               "new_split": int(sys.argv[3])}
    elif method == "CONFIRM":
        req = {"method": "CONFIRM_CUTOVER", "rid": rid}
    elif method == "QUERY":
        req = {"method": "QUERY", "rid": rid,
               "lo": int(sys.argv[3]), "hi": int(sys.argv[4])}
    elif method == "STATE":
        req = {"method": "GET_STATE", "rid": rid}
    else:
        raise SystemExit("unknown method %s" % method)
    print(json.dumps(rpc(port, req), indent=2, sort_keys=True, ensure_ascii=False))


if __name__ == "__main__":
    main()
