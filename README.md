# 淬火槽温度记录服务（Quench Tank Temperature Recorder）

为淬火槽记录盘「写不进去」的场景而建的温度读数 API：

- 接收**一台仪器**从 **1 开始编号**的温度读数，仪器补报时**可能乱序**；
- 正式记录（质检可见的落盘账）**按编号连续增长 `1..N`**，乱序读数先进**暂收区**，缺号补齐后连续入账；
- 支持**暂停 / 恢复写盘**：停写期间新读数只暂收，并可查询**编号最大的暂收读数**且明确标注**未入账**；
- 暂收区有**设定上限**，满后退回后续读数（`429 STAGING_FULL`）；恢复后**边收边补**，**即使暂收已满，首个缺号也能补入**并触发连续入账；
- **同号重传只入账一次**（幂等）；
- 每条正式记录追加写 `data/records.jsonl` 并 `fsync`；回补中**强杀进程后用原盘重启**，已入账读数原样可查，接口同时给出**首个未入账号**供仪器补报；
- 纯 Python 3.11 标准库实现，**无第三方依赖**；可通过 **Docker Compose** 一键启动。

---

## 1. 快速开始

### 方式 A：Docker Compose（推荐）

```bash
cd /workspace
docker compose up --build -d
# 等待健康检查通过
curl http://127.0.0.1:8080/healthz
```

- 主 API 端口：**8080**（`http://localhost:8080`）；同时在容器内监听并映射了兼容端口 **8000**。
- 账本通过绑定挂载持久化在宿主机 **`./data/records.jsonl`**（即「原盘」）。
- 常用调参（也可复制 `.env.example` 为 `.env`）：

```bash
STAGING_MAX=8 HOST_PORT=18080 docker compose up --build -d
```

停止 / 重启（数据保留）：

```bash
docker compose restart          # 重启进程，原盘不变
docker compose down             # 停止并删除容器，./data 账本保留
docker compose up -d            # 再次启动，自动从 records.jsonl 恢复
docker compose kill             # 模拟强杀（SIGKILL），随后 docker compose up -d
```

查看日志：`docker compose logs -f quench-recorder`。

### 方式 B：本地直接运行（只需 Python ≥ 3.10）

```bash
cd /workspace
python3 -m app.server                 # 默认监听 0.0.0.0:8080 与 8000，账本在 ./data
# 或使用脚本：
./scripts/run_local.sh                # 可用 PORT / DATA_DIR / STAGING_MAX 覆盖
```

也可以 `python3 server.py`（根目录入口垫片）。

### 运行本地样例（暂停/恢复全流程演示）

```bash
# 自包含模式：自动在临时目录启动隔离服务（暂收上限 6），跑完即清理
python3 samples/pause_resume_demo.py

# 对接已启动的 Compose / 本地服务
python3 samples/pause_resume_demo.py --url http://127.0.0.1:8080
```

样例会真实执行：暂停 → 乱序暂收 → 查最大暂收（未入账）→ 满额退回 → 恢复 → 满额补首个缺号 → 连续入账 → 重传幂等，任一步失败以非零码退出。

### 一键自检（含强杀重启 / 半截账恢复）

```bash
python3 tests/e2e_check.py
```

当前仓库内运行结果：**54 passed, 0 failed**（详见 `VERIFICATION.md`）。

---

## 2. 配置项（环境变量）

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `HOST` | `0.0.0.0` | 监听地址 |
| `LISTEN_PORTS` | `8080,8000` | 逗号分隔的监听端口；第一个为主端口 |
| `PORT` | 未设置（Compose 中设为 `8080`） | `LISTEN_PORTS` 缺省时使用 |
| `DATA_DIR` | `./data` | 账本目录；账本文件为 `$DATA_DIR/records.jsonl` |
| `STAGING_MAX` | `64` | 暂收上限（条）；`0` 表示不限 |
| `INSTRUMENT_ID` | `quench-tank-1` | 本服务对应的唯一仪器编号（可被上报体中的仪器字段覆盖到单条记录） |

暂收上限也可在运行时通过 `GET/PUT /api/config` 调整（见下）。暂停状态**只在内存**，进程重启后写盘闸门默认恢复为「开启」——这保证强杀重启后仪器补报的首个缺号能立即入账。

---

## 3. 领域模型与语义（重要）

服务内部维护两部分数据：

1. **正式账 `_committed`（落盘，QC 可见）**：始终是编号连续前缀 `1..N`。
   每次有新连续段（`next_seq .. k`）入账时，把这些记录按序追加到
   `records.jsonl`，一次 `flush + fsync`，**成功响应在 fsync 之后才返回**。
2. **暂收区 `_staging`（内存，未入账）**：存放所有尚未进入连续前缀的读数：
   - 写盘开启时，编号 `> next_seq` 的乱序/超前读数，等待缺号；
   - 写盘暂停时，**所有**新读数（包括 `seq == next_seq`）都只进暂收区，
     每条都带 `accounted=false / status="staged" / 未入账=true`。

入账规则（`POST /api/readings`）：

- `seq` 已在正式账 → **幂等返回原记录**，`duplicate=true`，绝不重复追加；
- `seq` 已在暂收区 → 幂等返回该暂收记录，不占新槽位；
- 写盘开启且 `seq == next_seq`（首个缺号）→ **直接入账并连锁补入暂收区中后续连续编号**；
  此路径**不受暂收上限限制**——所以「暂收已满也能补入首个缺号」；
- 其余新编号需要占一个暂收槽位：若 `len(staging) >= STAGING_MAX` →
  返回 **`429 STAGING_FULL`**（响应体含 `next_seq / staging_count / staging_max / max_staged_seq`）；
  停写状态下满额时，连首个缺号也按容量规则退回（需求把「满额退回」与
  「恢复后豁免补缺」分两句描述，本实现严格按此区分）；
- `POST /api/write/resume` 打开闸门后会**立即尝试一次连续排空**已有暂收
  （例如停写期间按顺序收到的 `N+1..N+k`），之后每次上报继续边收边补。

崩溃恢复：启动时逐行读取 `records.jsonl`，若末尾存在**半截/损坏行**
（强杀落在写途中的典型痕迹），截断到最后一个完整行；随后正式账即恢复为
磁盘上真实的连续前缀，`next_seq = N+1`。暂收区是内存态，重启后为空，
仪器依据 `/api/status` 给出的 `next_seq`（首个未入账号）补报即可。

---

## 4. HTTP API 契约

基础地址：`http://<host>:8080`（同样可经 `:8000` 访问；所有 `/api/...`
路径也接受 `/api/v1/...`、`/api/v2/...` 前缀以及大量无 `/api` 的别名）。

所有响应均为 JSON（`Content-Type: application/json; charset=utf-8`）。
为兼容不同客户端，记录对象同时携带规范字段与常见别名
（`number/id/seq_no`、`temp/value/温度`、`accounted/committed/persisted/已入账` 等）。

### 4.1 健康检查与索引

```
GET /healthz            -> 200 {"ok":true,"status":"ok",...}
GET /                   -> 服务说明与端点索引（GET /api 同义）
```

### 4.2 上报温度读数

```
POST /api/readings      （别名：/readings、/api/records、/api/ingest、/api/report、/api/temperatures ...）
Content-Type: application/json
```

单条：

```json
{
  "seq": 1,
  "temperature": 820.5,
  "instrument_id": "quench-tank-1",
  "ts": "2026-12-09T10:00:00Z"
}
```

字段别名：编号支持 `seq / sequence / sequence_no / seq_no / number / no / num / index / id / 编号 / 序号`；
温度支持 `temperature / temp / value / t / reading / temperature_c / 温度 / 槽温`；
时间支持 `ts / timestamp / time / measured_at / recorded_at / 时间`；
仪器支持 `instrument_id / device_id / instrument / 仪器`。
编号必须是 ≥1 的整数；温度必须是有限数值（布尔值不算数）。

批量：请求体直接是数组，或 `{"readings": [ ... ]}`，服务按同一套规则逐条处理：

```json
[{"seq": 2, "temperature": 821.0}, {"seq": 3, "temperature": 822.0}]
```

成功响应（单条示例，`outcome` 为 `committed | staged | duplicate_committed | duplicate_staged`）：

```json
{
  "ok": true,
  "outcome": "committed",
  "duplicate": false,
  "accounted": true,
  "status": "committed",
  "message": "读数已入账并落盘",
  "reading": { "seq": 1, "temperature": 820.5, "accounted": true, "status": "committed", "...": "..." },
  "seq": 1,
  "temperature": 820.5,
  "committed_sequences": [1, 2, 3],
  "committed_count": 3,
  "next_seq": 4,
  "staging_count": 0,
  "staging_max": 64,
  "writing_enabled": true,
  "paused": false
}
```

- 暂收时 `accounted=false`、`status="staged"`；
- 一次补缺引发连锁入账时，`committed_sequences` 给出本次新入账的完整连续编号段；
- 同号重传返回原记录且 `duplicate=true`；
- 所有被接受的请求统一返回 **HTTP 200**（便于各类客户端/校验脚本处理）。

满额退回：

```
HTTP 429
{
  "ok": false,
  "code": "STAGING_FULL",
  "message": "暂收区已达到设定上限，后续读数被退回；请恢复写盘并补报首个缺号",
  "seq": 9, "next_seq": 4, "first_uncommitted_seq": 4,
  "staging_count": 4, "staging_max": 4,
  "max_staged_seq": 8, "writing_enabled": false, "paused": true
}
```

参数错误返回 `400`（`INVALID_SEQ / MISSING_TEMPERATURE / BAD_JSON ...`）。

### 4.3 正式记录查询（质检视角，仅已落盘）

```
GET /api/readings                 （别名 /readings、/api/records、/records、/api/ledger、/ledger）
GET /api/readings?from=1&to=100&limit=1000&order=asc
GET /api/readings/{seq}           （未入账编号 -> 404 RECORD_NOT_FOUND，并提示 next_seq）
```

列表响应：

```json
{
  "ok": true,
  "instrument_id": "quench-tank-1",
  "count": 8,
  "total_committed": 8,
  "next_seq": 9,
  "first_uncommitted_seq": 9,
  "readings": [ { "seq": 1, "temperature": 810.0, "accounted": true, "committed_at": "..." } ],
  "records": [ "...与 readings 相同..." ]
}
```

`GET /api/readings?status=staged`（或 `accounted=false`）等价于暂收列表。

### 4.4 操作员槽温视角（最新已知温度，含未入账）

```
GET /api/latest                   （别名 /api/readings/latest、/api/current）
```

返回编号最大的已知读数（正式账与暂收区合并），并带 `accounted` 标志——
停写期间操作员仍能看到最新槽温，同时知道它是否已落盘。

### 4.5 暂收区查询（停写时查最大暂收读数）

```
GET /api/staging                  （别名 /api/staged、/api/pending、/api/holding、/api/unaccounted）
GET /api/staging/max             （别名 /api/staged/max、/api/pending/max、/api/max-staged）
GET /api/staging/{seq}
```

`GET /api/staging/max` 的关键内容：

```json
{
  "ok": true,
  "max_seq": 8,
  "max_staged_seq": 8,
  "max_staged_number": 8,
  "reading": { "seq": 8, "temperature": 880.0, "accounted": false,
               "committed": false, "persisted": false, "status": "staged",
               "未入账": true, "已入账": false },
  "staging_count": 4, "capacity": 4, "staging_max": 4,
  "paused": true, "writing_enabled": false
}
```

暂收区为空时 `max_staged_seq=null`、`reading=null`（HTTP 200）。

### 4.6 状态与首个未入账号（崩溃恢复后供仪器补报）

```
GET /api/status        （别名 /api/state、/api/overview、/status）
GET /api/next-seq     （别名 /api/next_seq、/api/next、/api/first-uncommitted）
```

```json
{
  "ok": true,
  "service": "quench-temperature-recorder",
  "instrument_id": "quench-tank-1",
  "writing_enabled": true,
  "paused": false,
  "committed_count": 5000,
  "last_committed_seq": 5000,
  "next_seq": 5001,
  "first_uncommitted_seq": 5001,
  "first_missing_seq": 5001,
  "staging_count": 0,
  "staging_max": 64,
  "staging_full": false,
  "max_staged_seq": null,
  "max_staged_reading": null,
  "data_dir": "/data",
  "uptime_s": 12.3
}
```

### 4.7 暂停 / 恢复写盘

```
POST /api/write/pause      （别名 /api/pause、/api/writing/pause、/api/disk/pause、/api/control/pause）
POST /api/write/resume     （别名 /api/resume、/api/writing/resume、/api/disk/resume ...）
POST /api/write            （别名 /api/writing、/api/control）
PUT  /api/write
```

通用闸门请求体接受多种写法：`{"paused": true}`、`{"writing_enabled": false}`、
`{"enabled": false}`、`{"disk_write": false}`，或 `{"action": "pause"|"resume"}`
（向 `/api/readings` 发带 `action` 的体也会被识别为控制命令）。

暂停响应示例：

```json
{ "ok": true, "action": "pause", "message": "已暂停写盘：新读数进入暂收区并标记为未入账",
  "paused": true, "writing_enabled": false, "committed_count": 3, "next_seq": 4, ... }
```

恢复响应额外包含 `committed_on_resume`（恢复瞬间立即连续入账的编号段）。

### 4.8 运行时配置

```
GET /api/config
PUT /api/config   {"staging_max": 8}      # 别名 stagingLimit / max_staging / capacity / 暂收上限；0=不限
POST /api/config  （同上）
```

---

## 5. 典型流程（与任务场景一一对应）

```bash
B=http://127.0.0.1:8080

# 1) 仪器从 1 开始上报，乱序补报
curl -X POST $B/api/readings -H 'Content-Type: application/json' -d '{"seq":1,"temperature":810}'
curl -X POST $B/api/readings -H 'Content-Type: application/json' -d '{"seq":3,"temperature":830}'  # 暂收
curl -X POST $B/api/readings -H 'Content-Type: application/json' -d '{"seq":2,"temperature":820}'  # 连续入账 [2,3]

# 2) 记录盘故障：暂停写盘，操作员仍可看槽温
curl -X POST $B/api/write/pause
curl -X POST $B/api/readings -H 'Content-Type: application/json' -d '{"seq":5,"temperature":850}'  # 暂收
curl $B/api/staging/max          # 最大暂收 seq=5，accounted=false（未入账）
curl $B/api/latest               # 操作员看到最新槽温及入账标志

# 3) 暂收满（假设 STAGING_MAX=4）后继续上报 -> 429 STAGING_FULL

# 4) 恢复写盘，补首个缺号（即使暂收满也接受），边收边补
curl -X POST $B/api/write/resume
curl -X POST $B/api/readings -H 'Content-Type: application/json' -d '{"seq":4,"temperature":840}'
# -> committed_sequences=[4,5,...]，正式记录连续增长

# 5) 同号重传只入账一次
curl -X POST $B/api/readings -H 'Content-Type: application/json' -d '{"seq":2,"temperature":820}'
curl $B/api/readings            # 条数不变，返回 duplicate=true

# 6) 强杀重启后：原盘数据可查，拿首个未入账号补报
docker compose kill
docker compose up -d
curl $B/api/status               # next_seq = 首个未入账号
curl -X POST $B/api/readings -H 'Content-Type: application/json' -d '{"seq":<next_seq>,"temperature":...}'
```

---

## 6. 目录结构

```
/workspace
├── app/
│   ├── __init__.py
│   ├── recorder.py          # 领域状态机：连续账、暂收、闸门、容量、JSONL 持久化与崩溃恢复
│   └── server.py            # 标准库 HTTP 服务、路由/别名、多端口监听、CLI 入口
├── server.py                # 根入口垫片（python server.py）
├── samples/
│   └── pause_resume_demo.py # 可暂停/恢复写盘的本地样例（可自启隔离服务，也可 --url 对接）
├── tests/
│   └── e2e_check.py         # 48 项端到端验收：全流程 + SIGKILL 原盘重启 + 半截账恢复
├── scripts/
│   └── run_local.sh         # 本地启动脚本
├── Dockerfile               # python:3.11-slim，无 pip 依赖，内置 HEALTHCHECK
├── docker-compose.yml       # Compose 启动；8080/8000 映射；./data 绑定为原盘
├── .env.example            # 可选环境变量样例
├── requirements.txt         # 仅说明：零第三方依赖
├── .dockerignore / .gitignore
├── README.md
└── VERIFICATION.md          # 自检证据与复现方式
```

## 7. 设计说明

- **为什么只用标准库**：目标环境可能无法访问 PyPI / 构建期不希望安装依赖；
  标准库 `http.server.ThreadingHTTPServer` 足以支撑单仪器、低频上报场景，
  且 `python -m app.server` 与 `docker compose up --build` 在任何装有 Python 3.11
  （或拉取 `python:3.11-slim`）的环境中都能直接运行。
- **持久化与崩溃一致性**：正式账只追加、按编号有序；每次连续段一次
  `write + flush + fsync`，响应在持久化之后；启动时容忍并截断末尾半截行。
  暂收区刻意只存内存——崩溃后由仪器按 `next_seq` 补报，语义简单且不丢正式账。
- **并发**：所有状态变更在同一把可重入锁内完成；HTTP 为多线程服务器，
  上报、查询、控制并发安全。
- **不提供删除/重置接口**：正式记录只追加、不可变，符合质检留痕要求；
  测试使用独立临时 `DATA_DIR`，不会污染交付数据。
