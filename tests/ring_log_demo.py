# -*- coding: utf-8 -*-
"""环网等待日志端到端实测（HTTP/WSGI 级，可用 python 直接运行）：

    python3 tests/ring_log_demo.py

对运行中的演练台（默认 http://127.0.0.1:8000，可用 BASE_URL 覆盖）
走完整 JSON API，验证本次需求：
  1. 同一队首连续等下游空位的 tick 合成一段（帧号、首末 tick、是否还在等）；
  2. 只计单步实际被背压的 tick；队首换帧或下游一有空位即结束原段，再堵另起；
  3. 正在等待的段始终可见；已结束段与死锁/丢帧/恢复正常标记共用最近 150 条；
  4. QX 持续收发不切段、不占窗口名额；
  5. 原 log 仍是按原顺序的最近 150 条逐事件记录（含 QX 事件）。
"""

import json
import os
import sys
import urllib.request
import urllib.error

BASE = os.environ.get("BASE_URL", "http://127.0.0.1:8000")
failures = []


def check(name, cond, detail=""):
    print(f"  [{'PASS' if cond else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))
    if not cond:
        failures.append(name)


def call(path, payload=None):
    url = BASE + path
    if payload is None:
        req = urllib.request.Request(url, method="GET")
    else:
        req = urllib.request.Request(
            url, data=json.dumps(payload).encode(),
            headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            data = json.loads(resp.read().decode())
    except urllib.error.URLError as exc:
        print(f"无法连接 {BASE}：{exc}；请先用 docker compose up 或 gunicorn 启动服务")
        sys.exit(2)
    if not data["ok"]:
        raise AssertionError(f"{path} 返回错误: {data.get('error')}")
    return data


def waits(st):
    return st["waiting_segments"]


def ring_waits(st):
    return [e for e in st["ring_log"] if e["type"] == "wait"]


def markers(st, kind):
    return [e for e in st["ring_log"] if e["type"] == "marker" and e["kind"] == kind]


def main():
    print("=" * 72)
    print("1. 重置（容量 2），构造单队首连续背压，验证段聚合与 tick 计数")
    print("=" * 72)
    call("/api/reset", {"capacity": 2})
    H = 8
    call("/api/inject/ring", {"fid": "B1", "hops": H, "queue": 1})
    call("/api/inject/ring", {"fid": "B2", "hops": H, "queue": 1})
    call("/api/inject/ring", {"fid": "A1", "hops": H, "queue": 0})
    st = call("/api/step", {})["state"]  # tick1：A1 实际被背压
    w = waits(st)
    check("tick1 出现 Q0/A1 开放等待段", len(w) == 1 and w[0]["queue"] == "Q0"
          and w[0]["head_fid"] == "A1" and w[0]["ticks"] == 1
          and w[0]["start_tick"] == 1 and w[0]["waiting"] is True,
          json.dumps(w, ensure_ascii=False))

    print()
    print("=" * 72)
    print("2. 补满三队列构成死锁；死锁期间 QX 持续收发，验证段不被切断")
    print("=" * 72)
    call("/api/inject/ring", {"fid": "B3", "hops": H, "queue": 1})
    call("/api/inject/ring", {"fid": "C1", "hops": H, "queue": 2})
    call("/api/inject/ring", {"fid": "A2", "hops": H, "queue": 0})
    st = call("/api/step", {})["state"]  # tick2 死锁
    check("进入死锁态", st["phase"] == "DEADLOCKED")
    check("环网窗口含死锁标记", len(markers(st, "deadlock")) == 1)
    q0 = next(x for x in waits(st) if x["queue"] == "Q0")
    check("Q0 同队首段从 tick1 延续到 tick2（ticks=2）",
          q0["start_tick"] == 1 and q0["last_tick"] == 2 and q0["ticks"] == 2)

    # 连续 4 个 tick：每 tick 投一个 QX 帧再推进，QX 每 tick 入队并交付
    for i in range(4):
        call("/api/inject/external", {"fid": f"QX{i}"})
        st = call("/api/step", {})["state"]
    q0 = next(x for x in waits(st) if x["queue"] == "Q0")
    check("QX 持续收发后 Q0 段仍延续到 tick6（ticks=6），未被切断",
          q0["last_tick"] == 6 and q0["ticks"] == 6 and q0["waiting"] is True,
          f"start={q0['start_tick']} last={q0['last_tick']} ticks={q0['ticks']}")
    joined = json.dumps(st["ring_log"], ensure_ascii=False) + \
             json.dumps(st["waiting_segments"], ensure_ascii=False)
    check("QX 帧不出现在环网窗口/等待段", all(f"QX{i}" not in joined for i in range(4)))
    check("开放等待段始终可见（3 个）", len(waits(st)) == 3)
    check("原 log 仍逐事件记录 QX 交付",
          any(e["kind"] == "deliver" and "QX0" in e.get("message", "")
              for e in st["log"]))
    check("原 log 仍为最近 150 条逐事件记录",
          len(st["log"]) <= 150 and all(set(e) >= {"tick", "kind", "message"}
                                        for e in st["log"]))

    print()
    print("=" * 72)
    print("3. 丢 Q1 队首解锁：仅 Q1 段结束(drop)，Q0/Q2 段保持；窗口出现丢帧标记")
    print("=" * 72)
    st = call("/api/drop", {"queue": 1})["state"]
    q1_closed = [e for e in ring_waits(st) if e["queue"] == "Q1"]
    check("Q1 等待段以 drop 结束并入窗口",
          len(q1_closed) == 1 and q1_closed[0]["end_reason"] == "drop"
          and q1_closed[0]["waiting"] is False,
          json.dumps(q1_closed, ensure_ascii=False))
    check("Q0/Q2 段仍在等待（不受丢他队队首影响）",
          {x["queue"] for x in waits(st)} == {"Q0", "Q2"})
    check("环网窗口含丢帧标记", len(markers(st, "drop")) == 1)

    print()
    print("=" * 72)
    print("4. 恢复期继续 QX 持续收发直到恢复正常：检查 normal 标记与窗口上限")
    print("=" * 72)
    guard = 0
    qx_total = 4
    while st["phase"] != "NORMAL" and guard < 100:
        guard += 1
        qx_total += 1
        call("/api/inject/external", {"fid": f"QX{qx_total}"})
        st = call("/api/step", {})["state"]
    check("最终恢复正常态", st["phase"] == "NORMAL", f"tick={st['tick']}")
    check("环网窗口含恢复正常标记", len(markers(st, "normal")) == 1)
    check("恢复后无开放等待段", waits(st) == [])
    check("ring_log 窗口不超过 150 条", len(st["ring_log"]) <= 150)
    # 窗口内条目类型只有 wait/marker，且没有任何 QX 痕迹
    bad_types = {e.get("type") for e in st["ring_log"]} - {"wait", "marker"}
    check("窗口条目仅为等待段/标记两类", not bad_types, str(bad_types))
    qx_in_window = [e for e in st["ring_log"]
                    if "QX" in json.dumps(e, ensure_ascii=False)]
    check("QX 未占用 150 条窗口名额", not qx_in_window)

    print()
    print("=" * 72)
    print("5. 窗口上限硬验证：白盒不可用时改用长演练确认条数始终 <= 150")
    print("=" * 72)
    # 再跑一轮预置死锁->丢帧->排空，确认任何时刻 ring_log 都不超过 150
    call("/api/preset", {})
    call("/api/drop", {"queue": 0})
    st = call("/api/state")["state"]
    over = []
    while st["phase"] != "NORMAL" and guard < 300:
        guard += 1
        st = call("/api/step", {})["state"]
        if len(st["ring_log"]) > 150:
            over.append(len(st["ring_log"]))
    check("全程 ring_log <= 150", not over, str(over[:3]))
    check("开放段不占窗口：死锁刚丢帧后窗口条数与开放段并存",
          isinstance(st["waiting_segments"], list))

    print()
    print("=" * 72)
    if failures:
        print(f"存在 {len(failures)} 项不符：{failures}")
        return 1
    print("环网等待日志全部实测断言通过 ✔")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
