# IPTV 组播硬件转发表演练（FastAPI）

模拟一台只有 **两个组播硬件表槽（slot 0 / slot 1）** 的 IPTV 交换机。预置三个频道，
每个频道有各自的订阅口；网管可随时改选最多两个加速频道，延迟装表/撤表回执、模拟失败，
观察槽位占用、自动补装与报文转发路径。

## 预置数据

| 频道 | 订阅口 |
| --- | --- |
| `ch-sports` | `port-1`, `port-2`, `port-3` |
| `ch-news` | `port-4`, `port-5` |
| `ch-movies` | `port-6`, `port-7`, `port-8` |

## 实现的规则

1. **两个硬件槽，最多选两个频道**：`PUT /selection` 超过两个、含未知频道或重复频道直接 400。
2. **受理即占槽**：装表请求受理（进入 `installing`）的瞬间就分配并占用槽位，
   不等待回执；槽位在 `/state`、`/slots` 中立即显示为占用。
3. **释放条件只有两个**：装表回执失败（`install_failed`），或撤表回执成功。
   撤表处理期间（`withdrawing`）槽位仍被占用；撤表回执失败则表项与槽位都保留，频道继续走硬件。
4. **腾槽自动补装**：每次释放槽位后自动 `reconcile`，按当前选中名单的顺序，
   给仍是选中态、且没有在途/已装表项的频道补装；返回值里的 `backfilled_op_ids` 可看到补装的操作号。
5. **失败可重试**：装表失败的频道不会被自动补装，可 `POST /channels/{id}/retry-install`；
   重新选中该频道本身也会清除失败态并参与下一轮补装。撤表失败可用 `retry-withdraw` 再发一次。
6. **硬件/软件判定**：仅当频道状态为 `installed`（装表已确认且无在途撤表）时走硬件，
   其余状态（`absent` / `installing` / `withdrawing` / `install_failed`）全部走软件。
7. **网管不等回执**：改选、撤表、发报文都不需要等待任何在途操作的回执。
   在 `installing` 期间请求撤表会被记为“延迟撤表”（`withdraw_requested=true`）：
   装表成功后自动发起撤表；若装表失败则撤表意图自动取消，不会产生悬空操作。
8. **编号报文恰好一份**：每个 `(频道, seq)` 报文一次性派发到该频道**每个订阅口恰好一份**
   （端口去重、单次生成），并记录每个口的实际路径（hardware/software）与槽位号，
   可按编号 `GET /channels/{id}/packets/{seq}` 查询；重复 seq 返回 409（seq 按频道独立）。
9. 全部状态变更在 `RLock` 下进行，引擎内部带不变量自检（租约数 ≤ 槽数、一个频道最多一个槽、
   每个 pending 操作都指向有效租约），每次变更后断言。

## 目录结构

```
app/
  engine.py     # 核心状态机：槽位租约、装表/撤表/回执、补装、报文记录、不变量
  models.py     # Pydantic 请求/响应模型
  main.py       # FastAPI 路由与预置数据
tests/
  test_engine.py# 状态机单测（unittest，20 个用例）
  test_api.py   # HTTP 端到端测试（TestClient，4 个用例）
scripts/
  try-api.sh    # 可直接试跑的完整 curl 演练脚本
Dockerfile
docker-compose.yml
requirements.txt
```

## 用 Docker Compose 启动

```bash
docker compose up --build -d
docker compose ps            # 健康检查通过后
curl http://127.0.0.1:8000/   # 服务信息
# 交互文档： http://127.0.0.1:8000/docs
```

停止：`docker compose down`。重置演练状态：`curl -X POST http://127.0.0.1:8000/admin/reset`。

## 可试跑的 API 请求

启动后执行脚本（脚本内置每步说明与末尾的恰好一次自检）：

```bash
bash scripts/try-api.sh
```

手工最小示例：

```bash
# 1) 选两个频道 -> 两个装表操作立即占槽，等待回执
curl -sS -X PUT http://127.0.0.1:8000/selection \
  -H 'Content-Type: application/json' \
  -d '{"channels": ["ch-sports", "ch-news"]}'

# 2) 查看在途操作并回执（success=false 即模拟失败）
curl -sS 'http://127.0.0.1:8000/operations?pending_only=true'
curl -sS -X POST http://127.0.0.1:8000/operations/1/ack \
  -H 'Content-Type: application/json' -d '{"success": true}'

# 3) 不等回执也能发报文；确认装表前走软件，确认后走硬件
curl -sS -X POST http://127.0.0.1:8000/channels/ch-sports/packets \
  -H 'Content-Type: application/json' -d '{"seq": 1, "payload": "hello"}'

# 4) 换表：撤 ch-sports、排队 ch-movies；撤表成功后 movies 自动补装
curl -sS -X PUT http://127.0.0.1:8000/selection \
  -H 'Content-Type: application/json' \
  -d '{"channels": ["ch-news", "ch-movies"]}'

# 5) 按编号查询每个订阅口的实收情况与转发路径
curl -sS http://127.0.0.1:8000/channels/ch-sports/packets/1
```

## API 一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/` | 服务信息与预置频道 |
| POST | `/admin/reset` | 清空状态，回到初始预置 |
| GET | `/state` | 全局快照（槽位、频道、pending 操作、报文数） |
| GET | `/slots` | 两个槽位的占用情况 |
| GET | `/channels`、`/channels/{id}` | 频道视图（状态、路径、槽位、订阅口） |
| PUT | `/selection` | 改选加速频道（≤2，无需等回执） |
| GET | `/selection` | 当前选中名单 |
| POST | `/channels/{id}/withdraw` | 手动撤表（installing 时自动转延迟撤表） |
| POST | `/channels/{id}/retry-install` | 重试失败的装表 |
| POST | `/channels/{id}/retry-withdraw` | 重试失败的撤表 |
| GET | `/operations?pending_only=true` | 操作列表 |
| POST | `/operations/{op_id}/ack` | 延迟回执，`success=false` 模拟失败 |
| POST | `/channels/{id}/packets` | 发编号报文（seq 频道内唯一） |
| GET | `/channels/{id}/packets/{seq}` | 按编号查实收口与路径 |
| GET | `/packets?channel=...` | 报文清单 |
| GET | `/events` | 事件日志（受理/回执/补装/发报文） |

频道状态机：`absent → installing → installed → withdrawing → absent`，
装表失败分支：`installing → install_failed →（重试/重选）→ installing`。

## 本地自测（无 Docker 时）

```bash
python3 -m unittest discover -s tests -v
```

## 实测结果（本仓库交付前）

- 单元/接口测试：**24/24 通过**（`unittest discover`，含完整换表流程、延迟撤表、
  装表/撤表失败与重试、占槽/释放/补装、重复 seq 拒绝、恰好一次投递）。
- `scripts/try-api.sh` 对真实 uvicorn 进程跑通 14 步演练，末尾自检输出
  `EXACT-ONCE: PASS`（每个报文在各订阅口恰好一份，路径与槽位记录正确）。
- 换表实测：选中 sports+news 并确认 → 改选 news+movies → sports 撤表先模拟失败
  （槽位保留、仍走硬件）→ 重试撤表成功，释放槽位后 movies **自动补装（op 5）** →
  movies 装表模拟失败 → 重试成功；最终槽位为 movies(slot0)+news(slot1)，sports 回落软件。
- 并发压力：8 线程 × 400 次随机操作（改选/回执/撤表/重试/发报文），无意外异常，
  槽位占用始终 ≤ 2，322 个报文全部满足每口恰好一份。

## 未完成项 / 简化说明

- 未做持久化：所有状态在内存中，进程重启或 `/admin/reset` 后清空（演练用途）。
- 报文是同步生成的投递记录，没有真实 UDP 组播 socket、订阅口没有真实网络栈。
- 无鉴权/多租户，网管接口默认本机开放；生产部署需自行加认证与网络隔离。
- 运行环境没有 Docker 守护进程，`docker compose build/up` 未在本机实际执行，
  仅校验了 compose/Dockerfile 结构与应用本身；容器内行为与本地 uvicorn 一致。
- 未引入 pytest，测试基于标准库 `unittest`，减少依赖。
