# PFC 环网死锁演练台

用 Flask 实现的 PFC（Priority-based Flow Control，基于优先级的流控）
环网“丢一帧能否恢复转发”演练页面。

## 演练模型

- **拓扑**：三个等容量 FIFO 队列 `Q0 → Q1 → Q2 → Q0` 连成环，
  另有一个环外队列 `QX` 独立收发。四个队列容量相同（默认 3，页面可调 1–10）。
- **转发规则**：环内帧入队时设定跳数；每经过一个队列剩余跳数减 1。
  - 剩余跳数为 1 时（最后一跳），下一 tick **直接交付**，不占下游空位；
  - 其余各跳必须等下游队列出现**空位**才能搬移，否则队首被 PFC 背压暂停，
    整列 FIFO 等待（队后帧不得越过队首）。
- **单步推进**：每个 tick 三个环内队列基于**同一份快照同时判定**，
  每帧每 tick 至多前进一跳，杜绝同 tick 连锁搬移；环外 `QX` 队首每 tick 直接交付。
- **死锁与丢帧**：仅当**三个队首都在等待下游空位**（三环全满、无人可交付）
  才进入死锁态，此时才允许任选一个队列丢掉队首，且**一次只丢一帧**；
  其余时刻丢帧按钮/接口一律拒绝。
- **恢复期**：丢帧腾出一个空位后进入恢复期。
  - 解锁前已收下的环内帧全部登记在册，必须**逐帧送完**，期间不允许被新帧插队；
  - 恢复期（及死锁期）环内新帧一律**退回重试**（页面弹提示、台账记 `rejected`，
    编号之后可重新投递），不占用任何缓冲；
  - 环外队列**照常收发**，不受环网状态影响；
  - 存量帧全部送完后自动回到正常态，环内恢复正常入队。

### 环网等待日志（PFC 暂停按段聚合）

长时间等空位时，逐 tick 的暂停日志会盖过死锁/丢帧/解锁记录，因此页面在逐事件
日志之外另设“环网等待日志”：

- **按队列 + 队首帧聚合**：同一队列的同一个队首连续等下游空位的多个 tick
  合成一个等待段，显示队列、队首帧号、首末 tick、累计被背压 tick 数与是否还在等；
- **只计真实背压 tick**：仅当该 tick 单步推进时队首实际走了背压分支才计入，
  最后一跳直交、下游有空位搬移的 tick 不计；
- **切段规则**：队首换帧，或下游一出现空位（队首搬移/交付），原段立即结束；
  即使下一 tick 又堵住，也另起新段，不与旧段接续；
- **开放段始终可见**：正在等待的段通过 `waiting_segments` 单独返回、页面置顶，
  不占用窗口名额；
- **150 条窗口**：已结束的等待段与**死锁、丢帧、恢复正常**三类标记共用最近
  150 条 `ring_log` 窗口（内部保留 300 条防内存膨胀）；
- **QX 透明**：环外 `QX` 的收发既不会切断任何等待段，也不进入 `ring_log`、
  不占用 150 条名额；
- **原日志不变**：原 `log` 字段仍按原顺序返回最近 150 条逐事件记录
  （含 inject/pfc/forward/deliver/retry/deadlock/drop/recover/normal/reset/preset
  全部事件，含 QX 收发）。

## 目录结构

```
app/
  engine.py            纯标准库核心引擎（队列/帧/状态机/事件日志/环网等待段聚合）
  web.py               Flask 路由与 JSON API（含线程锁、JSON 错误兜底）
  templates/index.html 演练页面（原生 HTML/CSS/JS，无外部前端依赖）
tests/
  test_engine.py       22 个引擎单元/场景测试（python -I 可离线跑）
  scenario_demo.py     端到端“边解锁边投帧”演练脚本，输出全过程
  http_smoke.py        Flask 测试客户端 7 用例 + 真实 gunicorn TCP 探测
  ring_log_demo.py     环网等待日志 HTTP 端到端实测（QX 持续收发下的等待/解锁）
  demo_output.txt      scenario_demo 实测记录
  http_smoke_output.txt 冒烟实测记录
  ring_log_demo_output.txt 环网等待日志实测记录
requirements.txt       Flask 3.0.3 + gunicorn 22.0.0
Dockerfile             python:3.11-slim，gunicorn 单 worker 多线程
docker-compose.yml     一键启动，映射 8000 端口，带健康检查
```

## 用 Docker Compose 启动

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000
```

页面操作：**一键预置死锁**（三环各填满同跳数帧）→ 观察三个队首同时标记
“等下游空位”→ 选择队列点**丢弃该队队首（仅一帧）**→ 不断投环内新帧并反复点
**单步推进**，可看到新帧全部退回、存量帧逐帧送完，随后自动恢复正常入队；
期间随时投环外帧验证其照常交付。表格“帧台账”显示每帧的排队/交付/丢弃/退回去向。
“**环网等待日志**”卡片把同一队首连续等空位的 tick 合成段（帧号、首末 tick、
是否还在等），正在等待的段置顶常显，已结束段与死锁/丢帧/恢复正常标记共用最近
150 条窗口，QX 收发不切段也不占名额；原“事件日志”卡片仍是最近 150 条逐事件记录。

## API

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/api/state` | 完整状态（阶段、四队列、台账、日志） |
| POST | `/api/reset` | 重置，body 可选 `{"capacity": n}` |
| POST | `/api/preset` | 一键预置三环死锁 |
| POST | `/api/step` | 单步推进 |
| POST | `/api/inject/ring` | `{"fid","hops","queue"}` 环内投帧 |
| POST | `/api/inject/external` | `{"fid"}` 环外投帧 |
| POST | `/api/drop` | `{"queue"}` 死锁态丢队首 |

参数错误/非法时机统一返回 `400 {"ok": false, "error": ...}`。

`GET /api/state`（以及各写操作返回的 `state`）在原有字段之外新增两个环网视图字段，
原 `log` 字段语义与条数限制保持不变：

| 字段 | 内容 |
|---|---|
| `log` | 原逐事件日志，按原顺序的最近 150 条（含 QX 收发等全部事件），不变 |
| `ring_log` | 环网聚合窗口（最近 150 条）：已结束等待段（`type:"wait"`，含队列/队首帧号/首末 tick/背压 tick 数/结束原因）+ 死锁/丢帧/恢复正常标记（`type:"marker"`）；QX 事件不进入 |
| `waiting_segments` | 正在等待的开放段列表，始终可见、不占 150 条窗口名额，字段同等待段且 `waiting:true` |

## 实测结果（本仓库内实跑）

1. **引擎单元测试**：`python3 -I -m unittest discover -s tests` → **22/22 通过**
   （原 14 个 + 新增环网等待日志 8 个）。新增用例覆盖：开放段只计实际背压 tick、
   死锁冻结时段落连续延续且始终可见、下游有空位即结束（`space`）、再堵另起新段、
   丢帧只结束该队列段（`drop`）、恢复正常标记、QX 事件永不进入环网视图、
   150 条窗口上限且开放段不占名额、原 `log` 不变、reset 清空。
2. **边解锁边投帧端到端演练**（`tests/scenario_demo.py`，容量 3）：
   预置 9 帧死锁 → 丢队首 1 帧 → 恢复期逐 tick 投新帧全部退回、0 插队；
   解锁前 8 个存量帧全部交付后自动恢复正常；全程环外帧照常交付（实测记录见
   `tests/demo_output.txt`）。
3. **环网等待日志 HTTP 端到端实测**（`tests/ring_log_demo.py`，对真实 gunicorn
   服务打 JSON API，记录见 `tests/ring_log_demo_output.txt`）：**21 项断言全过**，
   含 QX 连续 4+ tick 持续收发时等待段不被切断（Q0 段 tick1→tick6 连续计数 6 个
   实际背压 tick）、丢 Q1 队首仅 Q1 段以 `drop` 结束而 Q0/Q2 段保持开放、
   恢复正常标记落窗口、QX 不占 150 条名额、原 `log` 仍逐事件含 QX 交付记录。
4. **HTTP/WSGI 冒烟**（`tests/http_smoke.py`）：Flask 测试客户端 **7/7 通过**，
   真实 gunicorn（与 Dockerfile 同启动命令：1 worker + 8 threads）TCP 短连接探测通过。
5. 前端内联 JS 通过 `node --check` 语法校验（含服务端 Jinja 渲染后的产物）；
   `docker-compose.yml` 做了结构级核对（环境无 pyyaml，未做完整 YAML 解析）。

## 实现要点与设计取舍

- 引擎与 Web 解耦：`engine.py` 只用标准库，可在无 Flask/无网络环境用
  `python -I` 直接测试，核心正确性不依赖框架。
- 单 tick 同时推进：先复制快照，队首按快照判定交付/搬移/背压，再用对象身份
  集合区分“已离开原位”的帧来重建队列，保证 FIFO 且不会重复入列。
- 存量帧识别：死锁发生时快照当时环上所有帧编号为“解锁前帧”，
  交付/丢弃时从集合移除；恢复期结束条件就是该集合清空，
  从机制上保证新帧无法插队。
- **等待段以 `(队列, 队首帧 fid)` 为身份**：在 `step()` 环队列重建之后统一
  同步（`_sync_waits_after_step`），输入只有本 tick 真实进入背压分支的队列集合
  `blocked_qi`，因此“只计单步实际被背压的 tick”由构造保证；未被背压即收盘，
  下一 tick 再堵走的是 `_start_wait` 新段而非延续。结束原因区分 `space`
  （原队首帧已离开本队列：搬移或最后一跳交付）、`drop`（死锁丢帧）、
  `head_change`（防御性：原队首帧仍在队中但队首易帧）。
- **开放段与窗口分离**：开放段存 `_open_waits` 并经 `waiting_segments` 始终返回，
  收盘后才追加进 `ring_log` 的 150 条窗口（内部保留 300 条），故开放段天然不占
  窗口名额；标记只收录需求指定的死锁/丢帧/恢复正常三类，retry/inject/forward/
  QX 交付等仍只在原 `log`，窗口不被高频事件稀释。
- 状态保存在进程内存：gunicorn 固定 **1 个 worker + 多线程**，
  所有引擎操作经同一把 `RLock` 串行化；因此不能水平扩容多实例（演练工具无需）。

## 余项 / 已知限制

1. **本沙箱环境没有 Docker 守护进程**，未能实际执行
   `docker compose up --build`；已用等价方式实测：通过 `get-pip.py` 在用户目录
   安装与 `requirements.txt` 同版本的 Flask 3.0.3 / gunicorn 22.0.0，以
   Dockerfile 完全相同的命令
   （`gunicorn --bind 0.0.0.0:8000 --workers 1 --threads 8 --timeout 60 app.web:app`）
   启动真实 TCP 服务并跑通 `ring_log_demo.py` 与 HTTP 冒烟。首次在有 Docker 的
   机器上启动时建议先 `docker compose config` 再 `docker compose up --build`，
   浏览器打开 http://localhost:8000 即可按页面“环网等待日志”卡片复现演示。
2. 沙箱禁止向（同名用户的）残留 gunicorn 探测进程发送信号，本机留有若干探测
   进程（端口 8000/60883），不影响项目代码；普通环境下冒烟脚本会自动清理子进程。
3. 演练状态为单进程内存态，重启容器即重置；未做持久化（按演练工具定位有意为之）。
4. 页面无鉴权、无多会话隔离：同一时刻只支持一个演练会话（多标签页会共享同一状态）。
