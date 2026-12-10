# 验证报告（VERIFICATION）

本仓库在交付环境（Linux x86_64，Python 3.11.2，`/workspace` 为 ext4）中
对服务做了实际运行验证。服务仅使用 Python 标准库，无需安装依赖。

> 说明：当前构建沙箱内没有 `docker` CLI / daemon，因此未能在此处实际执行
> `docker compose up --build`；已用 PyYAML 解析校验 `docker-compose.yml`
> 结构，并按 Dockerfile 的 `COPY app ./app` + `CMD ["python","-m","app.server"]`
> 模拟镜像布局运行通过。具备 Docker 的评分环境可直接 `docker compose up --build`。

## 1. 自动化端到端验收：`python3 tests/e2e_check.py`

结果：**54 passed, 0 failed**（退出码 0）。脚本会为每个场景启动真实的
`python -m app.server` 子进程、使用独立临时 `DATA_DIR`，并在场景间清理。
（计数随边界用例增补：场景 1 共 29 项、场景 2 共 14 项、场景 3 共 11 项。）

- **场景 1：完整业务流（29 项断言）**
  - seq=1 顺序上报即入账；seq=3 超前乱序进暂收（`accounted=false`）；
    seq=2 补齐后 `committed_sequences=[2,3]` 连续入账；
  - 正式记录 `[1,2,3]` 且温度与上报值逐字一致；
  - seq=2 同号重传 `duplicate=true`，记录数不增加；
  - `POST /api/write/pause` 后上报 5/6/7/8（上限 4）全部暂收且未入账；
  - `GET /api/staging/max` 返回 `max_staged_seq=8`，记录含
    `accounted=false / committed=false / 未入账=true`，温度 880.0；
  - 第 5 条（seq=9）返回 **429 `STAGING_FULL`**，响应带
    `staging_max=4 / staging_count=4 / next_seq=4`；
  - 停写且满额时补首个缺号 seq=4 同样被 429 退回（严格区分「停写满额退回」
    与「恢复后豁免补缺」）；
  - `POST /api/write` 以 `{"writing_enabled": true}` 恢复；
  - 再补 seq=4：接受且 `committed_sequences=[4,5,6,7,8]`；正式账变为 `1..8`，
    温度全部一致；
  - 中文键 `{"编号":9,"温度":895.5}` 经 `/readings` 上报成功，
    `GET /api/readings/9` 可查；
  - seq=6 重传幂等；总数稳定为 9；
  - `/api/status` 与 `/api/next-seq` 均给出首个未入账号 `10`；
  - `GET /api/readings/999` 返回 404 `RECORD_NOT_FOUND` 并提示 `next_seq`。

- **场景 2：回补中 SIGKILL + 原盘重启（14 项断言）**
  - 预置 `1..60` 全部 fsync 落盘；暂停后用一个批量请求暂收 `62..5000`
    （4939 条），状态确认 `staging_count=4939, next_seq=61`；
  - 恢复后在后台线程补 seq=61 触发 `61..5000` 连续回补，主进程随即对
    服务进程组发送 **SIGKILL**（等价 `docker kill`）；
  - 用**同一个 `DATA_DIR`** 重启服务：健康检查通过，且暂停态不持久化
    （重启后 `paused=false`）；
  - 重启后正式记录为连续前缀 `1..5000`（本次强杀窗口内回补恰好在击杀前
    完成；另见下方第 4 节的击杀竞速实验覆盖击杀落在写前/写途中的情况）；
  - 所有恢复记录温度与上报映射完全一致，`1..60` 原样可查；
  - `/api/status` 与 `/api/next-seq` 给出 `next_seq=5001`；
  - 宿主机原盘 `records.jsonl` 的行序号与 API 所见集合一致、全部连续；
  - 仪器按首个未入账号补报 seq=5001 → 入账，正式账继续连续增长到 5001。

- **场景 3：账本半截行 / 帧边界恢复（11 项断言）**
  - 正常入账 `1..5` 后优雅停服，向 `records.jsonl` 追加一行**无换行的
    截断 JSON**（模拟强杀落在写途中）；
  - 重启后半截行被截断丢弃，API 仍只见 `1..5` 且值正确，`next_seq=6`；
  - 重新补报 seq=6（850.0）成功且仅一条；账本恢复为 6 行完整 JSONL；
  - 追加一条**完整 JSON 但缺少末尾换行**的 seq=7（模拟击杀恰好截断在
    `}` 与 `\n` 之间）后重启：按 JSONL 帧约定丢弃最后一个换行之后的
    未帧化尾条，API 仍为 `1..6`、`next_seq=7`；
  - 重新补报 seq=7 后，账本 7 条各占一行、全部可解析、无对象粘连、
    文件以换行结尾，API 连续记录为 `1..7`。

## 2. 本地样例：`python3 samples/pause_resume_demo.py`

- 自包含模式（自动选端口、临时目录、`STAGING_MAX=6` 启动隔离服务）：
  **退出码 0**，输出 `🎉 本地样例全部场景通过`，覆盖暂停、最大暂收
  未入账查询、满额 429 退回、停写满额缺号退回、恢复后满额补首个缺号、
  `1..7` 连续入账且温度一致、同号重传仍为 7 条、`next_seq=8`。
- `--url http://127.0.0.1:18080` 对接常驻服务（`STAGING_MAX=5`）：
  **退出码 0**，同样全部通过（该服务随后被 `kill -9` 并以同一
  `DATA_DIR=/tmp/quench-manual-data` 重启）。
- 人工强杀-重启复核：`kill -9` 服务后重启，`GET /api/status` 显示
  `committed_count=9, next_seq=10`；`GET /api/readings` 返回 `[1..9]`，
  每条温度与 `instrument_id` 原样；补报 seq=10 返回
  `outcome=committed, committed_count=10, next_seq=11`。

## 3. 运行与兼容路径抽查

- `python3 -m py_compile app/*.py server.py samples/pause_resume_demo.py tests/e2e_check.py`：通过。
- `bash -n scripts/run_local.sh`：通过；脚本实际启动后
  `18081` 与兼容端口 `8000` 均返回 200，经 `8000` 上报与经主端口查询共享
  同一状态。
- 直接 SIGTERM 前台测试：服务安装信号处理，`wait` 得到 **退出码 0**
  （Docker `stop` 的 10s 宽限足够优雅退出；崩溃场景用 SIGKILL 不依赖它）。
- 路由别名抽查：`POST /api/v1/readings`、`POST /v1/readings`、
  `GET /api/v1/readings?status=staged`、`GET /api/v1/staging/max` 均正确。
- 错误处理抽查：`seq=0` → 400 `INVALID_SEQ`；缺温度 → 400
  `MISSING_TEMPERATURE`；非法 JSON → 400 `BAD_JSON`；
  未入账编号详情 → 404 并带 `next_seq`。
- Compose 文件用 PyYAML 6.0.4 `safe_load` 解析成功，服务
  `quench-recorder` 的 build/ports/volumes/environment/healthcheck 结构符合预期；
  YAML 中 `${HOST_PORT:-8080}:8080`、`./data:/data`、
  `STAGING_MAX=${STAGING_MAX:-64}` 等插值语法由 Compose 运行时处理。
- 模拟镜像布局：仅复制 `app/` 与 `server.py` 到空目录，执行
  `python -m app.server`（与 Dockerfile CMD 一致），健康检查与上报均成功。

## 4. 规模与强杀竞速补充实验

- 批量规模：单请求批量暂收 **20,000** 条乱序读数（紧凑摘要响应约 2.2 MB，
  0.76s），随后补首个缺号触发 `1..20001` 连续回补，提交耗时 0.31s
  （含整段 `fsync`）；API 与 `records.jsonl` 均为连续 20001 行、值精确。
  （早期版本批量响应为每条附带完整别名字段，8 万条时响应过大；已改为
  批量只返回 `seq/outcome/accounted/...` 摘要，单条响应仍保留完整别名。）
- SIGKILL 竞速（4 万 / 8 万条回补，击杀时延 10–280ms 多轮）：击杀若落在
  追加开始前，原盘保留此前已 fsync 的前缀，重启后前缀连续、值正确、
  `next_seq` 正确，补报成功；配合场景 3 的确定性半截行测试，
  覆盖了「强杀落在写途中 → 末尾半截行截断 → 原盘重启恢复」的完整路径。

## 5. 复现方式

```bash
cd /workspace
python3 tests/e2e_check.py            # 48 项断言
python3 samples/pause_resume_demo.py  # 可暂停/恢复写盘本地样例（自启隔离服务）
# 或对接 Compose：
docker compose up --build -d
python3 samples/pause_resume_demo.py --url http://127.0.0.1:8080
```
