# 灰度缺陷检测 · 共享内存两槽交接演示

固定尺寸的 8 位灰度 PNG 从网页提交，FastAPI 接单，NumPy 跑一个**固定权重**的
检测模型产出缺陷掩膜；掩膜写入两个共享内存槽，由本机复核进程领取后读取。

## 需求对照

| 需求 | 实现 |
| --- | --- |
| 网页提交固定尺寸灰度图 | `GET /` 演示页；`POST /api/inspect` 只接受 64×64、mode `L` 的 PNG |
| FastAPI 接单 | `app/main.py` |
| NumPy 固定权重模型 | `app/model.py`，3×3 高通卷积 + 固定阈值，无训练/无持久化 |
| 两个共享内存槽 | `app/slots.py`，启动时创建容量 2 的命名段 |
| 本机复核进程 | `app/reviewer.py`，轮询结果 → 领取 → 慢读 → 校验摘要 → 释放 |
| 网页按结果号试读、可放慢 | `GET /api/results/{id}/stream?token=..&chunk_size=..&delay_ms=..` |
| 发布后限期内只能领一次 | `published` 状态 + `expires_at`；二次领取 409 |
| 过期未领则腾出槽位 | 每次状态变更与后台 sweeper 惰性回收 |
| 已领掩膜跨期限仍原样读完 | `held` 状态不受 `expires_at` 约束，摘要可校验字节完全一致 |
| 读完或断开即释放 | 流式响应的 `finally` 中 `release`，断开也会走到 |
| 迟到释放不影响新结果 | 释放需同时匹配 `result_id` 与 `claim_token`，否则 no-op |
| 同前缀同时启动只许一份接单 | `app/ownership.py` 在 `/dev/shm/<prefix>.owner.lock` 上持 `flock` 排他锁；第二份启动抛 `PrefixInUseError`、打印 `[SHM_PREFIX_CONFLICT]` 并非零退出（uvicorn 退出码 3），且在创建/删除任何段之前就被拒绝，原有槽位 inode 与字节原样保留 |
| 异常退出后用原前缀重启并清残槽 | `flock` 随进程死亡（含 SIGKILL）由内核释放；新实例获锁后扫描 `/dev/shm` 清理本前缀的残留段（旧固定名 `<prefix>-<i>` 与历代 `<prefix>-g<gen>-<i>`），再以新代际建槽 |
| 旧清理晚到不毁新掩膜 | 段名带启动代际 `<prefix>-g<gen>-<i>`；旧实例资源跟踪器/延迟清理的 `shm_unlink` 只能命中旧代际名字，新代际掩膜仍可按 claim 返回的精确段名读出并通过 SHA-256 校验 |
| 慢读有空槽继续接单、满槽重试且不跑模型 | 先 `reserve()` 再推理；无空槽返回 429 `slots_full`，模型不执行 |
| 模型出错归还槽位 | 异常时 `abort()`，槽位回到 free |
| Docker Compose 启动网页 + 复核进程 | `docker-compose.yml`（api + reviewer 共享 IPC 命名空间）；`profiles: [conflict]` 附同前缀冲突演练服务 `api-conflict` |
| 冲突 + 重启迟到清理实测 | `scripts/verify_startup_conflict.py`：真实双 uvicorn 进程 + 真实 `app.reviewer`，19 项检查 |

## 槽位状态机

```
free --reserve--> reserved --commit--> published --claim--> held
  ^                  |                    |                   |
  |                abort          过期未领回收            release
  +------------------+--------------------+-------------------+
```

- **reserve 先行**：满槽时在推理之前就返回 429，保证“满槽不跑模型”。
- **published**：只能领一次，且必须在 `expires_at` 前；过期由惰性回收或 sweeper 清空并写零。
- **held**：跨过发布期限仍然可读；只在读完/断开/显式释放时归还。
- **迟到释放**：用 `claim_token` 做代际校验，旧 token 的释放是空操作。
- **兜底**：`held` 若长时间无任何读取（默认 120 s，可关），视为读者已死并回收，
  避免进程崩溃永久占槽；每次读取都会刷新该计时，正常慢读不会被误杀。

## 运行

### Docker Compose

```bash
docker compose up --build
# 网页： http://localhost:8000/
```

`api` 与 `reviewer` 通过 `ipc: shareable` / `ipc: service:api` 共享 IPC 命名空间，
因此复核进程能看到 `/dev/shm` 里的槽段。当前槽段为代际命名
`gsbmask-g<12位hex代际>-0` / `-1`（claim 响应的 `shm_name` 即精确段名，复核按此
路径分块打开）；前缀锁文件为 `/dev/shm/gsbmask.owner.lock`。

同前缀冲突演练（Compose）：默认 `docker compose up --build` 只起 `api`(:8000) 与
`reviewer`；再执行
`docker compose --profile conflict run --rm api-conflict`
可启动一份同前缀、共享 api IPC 命名空间、映射 8001 的第二实例——它必须打印
`[SHM_PREFIX_CONFLICT] ... already in use ...` 并非零退出，原 api 与复核不受影响。

### 本机直接跑

```bash
pip install -r requirements.txt
MASK_TTL_SECONDS=8 MASK_SHM_PREFIX=gsbdemo uvicorn app.main:app --port 8000
# 另开终端：
MASK_SHM_PREFIX=gsbdemo python -m app.reviewer --base-url http://127.0.0.1:8000 \
    --chunk 512 --delay-ms 200
```

#### 启动冲突与重启后迟到清理自测

```bash
.venv/bin/python scripts/verify_startup_conflict.py   # 19 项检查全过返回 0
# 可选环境变量：VERIFY_PREFIX=gsbverify VERIFY_PORT_A=8211 VERIFY_PORT_B=8212
#   .venv/bin/python scripts/verify_startup_conflict.py --json-out /tmp/verify.json
```

脚本用真实 uvicorn 进程复现值班场景：A 占前缀 → B 换端口同前缀启动必须报错退出，
且 A 的段 inode/字节不变、A 继续接单、真实 reviewer 摘要 OK；随后 `SIGKILL` A，
立即用原前缀重启 C（C 扫描清掉残留旧代际段），再回放旧实例的迟到 `shm_unlink`
（旧代际名），最后由真实 reviewer 读取 C 的新掩膜并校验摘要。服务日志在
`/tmp/gsb-verify-logs/`。

## 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/api/inspect` | 上传 PNG，返回 `result_id` / `slot` / `digest` / `stats` |
| GET | `/api/results` | 当前可领取的结果 |
| GET | `/api/results/{id}` | 单个结果状态 |
| POST | `/api/results/{id}/claim` | 领取一次，返回 `claim_token` 与段名 |
| GET | `/api/results/{id}/stream` | 按块慢读（`chunk_size`、`delay_ms`） |
| GET | `/api/results/{id}/mask` | 整张读取（仍算一次领取） |
| POST | `/api/results/{id}/release` | 释放，body：`{"claim_token": "..."}` |
| GET | `/api/state` | 槽位状态、事件、模型运行次数 |

错误码：`invalid_image`(400)、`payload_too_large`(413)、`slots_full`(429)、
`model_failed`(500)、`already_claimed`/`claim_not_held`(409)、`not_claimable`(410)。

## 配置

| 环境变量 | 默认 | 含义 |
| --- | --- | --- |
| `MASK_WIDTH` / `MASK_HEIGHT` | 64 / 64 | 固定尺寸 |
| `MASK_TTL_SECONDS` | 10 | 发布后领取期限 |
| `MASK_SLOT_CAPACITY` | 2 | 槽位数量 |
| `MASK_SHM_PREFIX` | 随机 | 共享内存前缀；同一共享内存命名空间内同前缀只允许一份 API 接单（flock 互斥），槽段名为 `<前缀>-g<代际>-<槽号>` |
| `CLAIM_IDLE_TIMEOUT_SECONDS` | 120 | 已领但无读取的回收时限，`none` 关闭 |
| `MAX_UPLOAD_BYTES` | 1 MiB | 上传上限 |

## 测试

```bash
python -m pytest tests -q                      # 36 个单元/接口/归属协调测试
python -m scripts.e2e_demo                     # 真 uvicorn + HTTP 的端到端自测
python scripts/verify_startup_conflict.py      # 同前缀冲突 + 重启后迟到清理实测（19 项）
```

`tests/test_api.py` 覆盖：发布→领取→流式读取、尺寸/模式校验、跨期限慢读、
满槽 429 且模型未运行、模型失败归还槽位、过期回收、迟到释放不影响新结果、
断开连接释放、错误 token、空闲已领回收。

`tests/test_prefix_ownership.py` 覆盖：同前缀第二份 `PrefixInUseError`、
失败方不改动持有方段（inode/字节不变）、不同前缀共存、接管时清理旧固定名与
旧代际残留、关锁后可重新获锁、旧代际迟到 `shm_unlink` 不影响新代际，以及
SIGKILL 子进程后同前缀重启 + 迟到清理的完整进程级用例。

## 已知限制 / 未完成项

- 领取状态保存在 **API 进程内存**（`SlotManager`）；API 重启后已发布结果丢失，
  重启时会清掉旧前缀残留段并以新代际建空槽，不会留下脏数据或让复核读到旧掩膜。
- 单进程假设：槽位状态锁是进程内 `threading.Lock`，归属互斥用的是 Linux
  `flock`（跨进程/跨容器共享同一 `/dev/shm` 命名空间有效）；多 worker
  （`uvicorn --workers >1`）共享同一前缀时只有一个 worker 能拿到前缀锁，
  当前仍只支持单 worker；横向扩展需要独立的协调层。
- 前缀锁依赖 `/dev/shm`（POSIX 共享内存文件系统）；在 Linux + Docker
  `ipc: service:<api>` / `ipc: shareable` 下成立。锁文件
  `<prefix>.owner.lock` 设计为常驻、不主动 unlink，避免锁路径 unlink 竞态；
  每个前缀仅占数百字节 tmpfs。
- 复核进程的失败重试：`--max-results` 只用于演示/测试；生产需外部监督
  （`restart: unless-stopped` 只在进程退出时生效）。
- 未做鉴权与 TLS；仅面向本机/受信网络的演示。
- 没有前端端到端自动化测试（页面 JS 只做了语法检查），仅通过接口测试覆盖逻辑。
- 本修复的冲突/迟到清理实测在沙箱内以宿主真实进程完成（环境无 Docker 守护进程，
  无法实际 `docker compose up`）；`docker-compose.yml` 已用 Compose v2
  `config` 校验通过，等价的 api+reviewer 拓扑由 `scripts/verify_startup_conflict.py`
  与手工复核运行覆盖。
