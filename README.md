# IPTV 组播硬件转发表演练（FastAPI）

模拟一台只有 **两个组播硬件表槽（slot 0 / slot 1）** 的 IPTV 交换机。预置三个频道，
每个频道有各自的订阅口；网管可随时改选最多两个加速频道，延迟装表/撤表回执、模拟失败，
观察槽位占用、自动补装与报文转发路径。**新闻频道（`ch-news`）额外提供一个机顶盒
接入口 `stb-1`**：通过 API 入组后先按关键帧补发，追平后切实时组播。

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

## 新闻频道机顶盒接入口（`stb-1`）

新闻频道在原订阅口（`port-4`、`port-5`，照常接收每一个试发报文）之外，新增一个机顶盒
接入口，走"补发追播 → 实时组播"两段式接入：

10. **关键帧首包标记**：发报文时带 `keyframe_first=true` 即标记为关键帧首包。
    每个频道维护一个**补发窗口，只保留最近 8 个已发报文**（按发包顺序），窗口外的报文
    不能再通过补发领取。
11. **API 入组**：`POST /channels/ch-news/stb/join`。入组时在当前补发窗口内找**最后一个
    关键帧首包**作为补发起点；窗口里没有关键帧首包则返回 **409，提示稍后再试**。
    重新入组会替换会话，但保留此前已确认的实收，已确认的包不会被记第二次。
12. **按批补发，每批最多 3 包**：`POST /channels/ch-news/stb/batches` 从游标起按**发包顺序**
    切批，一批最多 3 个包。存在未确认批次时，重复领取返回**原样的同一批**（批号与报文不变），
    即使其中的包已经滑出补发窗口（返回里 `in_window=false` 标注）。
13. **确认批号才记实收，同批只记一次**：`POST .../stb/batches/{id}/ack` 才把批内报文记入
    机顶盒实收（来源标 `replay`）；重复确认同一批号返回 409，未知批号返回 404。
14. **淘汰提示重新入组**：若下一待领包已滑出补发窗口且没有在途批次可重领，领包返回 409，
    **已确认的实收全部保留**，提示重新入组；新关键帧出现后即可再次入组。
15. **追平后切实时组播**：只有当某批的最后一个包在确认时刻仍是当前最新报文时，确认后才切入
    `live`。确认与试发并发时，若批次在途期间又来了新包，该批确认后**不会**切实时，而是先把
    新包补发完——交接在同一把锁内判定，因此**不漏包、不重包、不乱序**。切实时后新报文
    立即按实时组播投递给机顶盒（来源标 `live`）。
16. **按报文号查来源**：`GET /channels/ch-news/stb/packets/{seq}` 返回该报文机顶盒是通过
    `replay`（补发）还是 `live`（实时组播）收到；普通报文视图里的 `stb_delivery` 字段同样可查。
    入组锚点之前的报文 `source=null`（从未收到）。

## 目录结构

```
app/
  engine.py     # 核心状态机：槽位租约、装表/撤表/回执、补装、报文记录、机顶盒补发/实时交接、不变量
  models.py     # Pydantic 请求/响应模型
  main.py       # FastAPI 路由与预置数据
tests/
  test_engine.py  # 状态机单测（unittest）
  test_stb.py     # 机顶盒引擎单测（入组/批次/确认/淘汰/交接/并发）
  test_api.py     # HTTP 端到端测试（TestClient）
  test_stb_api.py # 机顶盒 HTTP 端到端测试
scripts/
  try-api.sh    # 可直接试跑的完整 curl 演练脚本（硬件转发表）
  try-stb.sh    # 机顶盒补发→实时组播起播演示脚本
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
bash scripts/try-api.sh     # 硬件转发表换表演练
bash scripts/try-stb.sh     # 新闻频道机顶盒起播演示（补发→实时组播）
```

机顶盒手工最小示例：

```bash
# 1) 先发几个普通报文，此时入组会被 409 拒绝（窗口内无关键帧首包）
for s in 1 2 3; do
  curl -sS -X POST http://127.0.0.1:8000/channels/ch-news/packets \
    -H 'Content-Type: application/json' -d "{\"seq\": $s}"
done
curl -sS -X POST http://127.0.0.1:8000/channels/ch-news/stb/join   # 409 try again later

# 2) 发一个关键帧首包，再让机顶盒入组（锚定到该关键帧）
curl -sS -X POST http://127.0.0.1:8000/channels/ch-news/packets \
  -H 'Content-Type: application/json' \
  -d '{"seq": 4, "keyframe_first": true, "payload": "keyframe"}'
curl -sS -X POST http://127.0.0.1:8000/channels/ch-news/stb/join

# 3) 按批领取（每批最多 3 包），再按批号确认；重复领返回同一批
curl -sS -X POST http://127.0.0.1:8000/channels/ch-news/stb/batches
curl -sS -X POST http://127.0.0.1:8000/channels/ch-news/stb/batches/1/ack

# 4) 追平并确认到最新报文后会话变 live；之后按报文号查来源
curl -sS http://127.0.0.1:8000/channels/ch-news/stb/packets/4   # source=replay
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
| POST | `/channels/{id}/packets` | 发编号报文（seq 频道内唯一，可标 `keyframe_first`） |
| GET | `/channels/{id}/packets/{seq}` | 按编号查实收口、路径与机顶盒投递来源 |
| GET | `/packets?channel=...` | 报文清单 |
| POST | `/channels/ch-news/stb/join` | 机顶盒入组（窗口内无关键帧首包 → 409 稍后再试） |
| GET | `/channels/ch-news/stb/session` | 查机顶盒会话（游标、窗口、批次、实收清单） |
| POST | `/channels/ch-news/stb/batches` | 领补发批次（≤3 包；未确认批次原样重领；淘汰 → 409 重新入组） |
| POST | `/channels/ch-news/stb/batches/{batch_id}/ack` | 确认批号记实收（同批一次，重复 → 409；追平后切实时） |
| GET | `/channels/ch-news/stb/packets/{seq}` | 按报文号查机顶盒来源：replay / live / null |
| GET | `/events` | 事件日志（受理/回执/补装/发报文/入组/领包/确认/交接） |

频道状态机：`absent → installing → installed → withdrawing → absent`，
装表失败分支：`installing → install_failed →（重试/重选）→ installing`。

## 本地自测（无 Docker 时）

```bash
python3 -m unittest discover -s tests -v
```

## 实测结果（本次交付）

- 单元/接口测试：**47/47 通过**（`python3 -m unittest discover -s tests`）：
  原有 26 个用例全部保持通过；新增 `test_stb.py` 15 个引擎用例与
  `test_stb_api.py` 6 个 HTTP 用例，覆盖无关键帧 409、窗口锚点、每批 ≤3 包且按序、
  未确认批次滑出窗口后原样重领、确认才记账/同批一次、淘汰后保留实收并重新入组、
  并发试发下的实时交接不漏不重不乱、按报文号查 replay/live 来源、原订阅口不受影响。
- `scripts/try-api.sh` 对真实 uvicorn 进程跑通 14 步演练，末尾自检输出
  `EXACT-ONCE: PASS`。
- `scripts/try-stb.sh` 对真实 uvicorn 进程跑通 13 步机顶盒起播演示，末尾自检输出
  `STB HANDOFF: PASS`；实测交接点：批次 `[7,8,9]` 在途期间发来 seq 11，确认后会话
  仍为 `catching_up`（游标 10），补发 `[10,11]` 并确认后才切 `live`，seq 4–11 全部
  记为 `replay`、seq 12 起记为 `live`，无漏/重/乱序。
- 并发压力：引擎测试内含"发包线程与领包/确认并发"用例（53 个报文 + 频繁重新入组），
  引擎不变量自检在每次变更后断言通过；实测重新入组后实收从新关键帧起连续无空洞。
- 换表/硬件路径等原有行为零回归：原订阅口（port-4/port-5）仍收到每一个试发报文，
  机顶盒口 `stb-1` 不出现在订阅口 receipts 中。

## 未完成项 / 简化说明

- 未做持久化：所有状态在内存中，进程重启或 `/admin/reset` 后清空（演练用途）。
- 报文是同步生成的投递记录，没有真实 UDP 组播 socket、机顶盒没有真实网络栈；
  "实时组播"由发报文路径在同一把锁内同步投递给 live 会话来模拟。
- 机顶盒口当前只预置在新闻频道（每频道最多一个活跃 STB 会话）；重新入组采用
  "替换会话、保留实收"语义，未实现多台机顶盒并发订阅。
- 无鉴权/多租户，网管接口默认本机开放；生产部署需自行加认证与网络隔离。
- 运行环境没有 Docker 守护进程，`docker compose build/up` 未在本机实际执行，
  仅校验了 compose/Dockerfile 结构与应用本身；容器内行为与本地 uvicorn 一致
  （Dockerfile/compose 本次未改动，新代码随 `COPY app` 一并进镜像）。
- 未引入 pytest，测试基于标准库 `unittest`，减少依赖；HTTP 测试额外需要 `httpx`
  （TestClient 传输层，未写入运行时 `requirements.txt`）。
