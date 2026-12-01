# 交付报告：同一共享内存命名空间的同前缀启动冲突修复

日期：2026-12-01 · 工作区：`/workspace` · 分支：`main`（未提交，改动均在工作树）

## 1. 问题复现（修复前，实测）

值班员把第二份推理服务换到新端口、但沿用 `MASK_SHM_PREFIX`。原代码
`app/slots.py::_create_segment` 在遇到已存在段时执行
`attach → unlink → 同名重建`。这个“清残留”逻辑无法区分**崩溃残留**与
**正在运行的同类服务**，于是第二份服务会把第一份服务正在使用的段名删掉并重建
新 inode：

实测脚本（两个真实 uvicorn 进程，共享宿主 `/dev/shm`，前缀 `reproconflict`，
A=8111 原服务、B=8112 换端口同前缀）关键输出：

```
A published rid=fead6699 slot=0 digest=3616cb827feacfcb
A claim shm=reproconflict-0 inode=48 path-digest=3616cb82... match=True
== starting B with SAME prefix on port 8112 ==
B is UP on 8112 pid=247 (bug: same prefix accepted)
--- /dev/shm entries after B start ---
  reproconflict-0 ino=50 size=4096     # 原 inode 48 被替换
  reproconflict-1 ino=51 size=4096
A's claimed name now inode=50 (was 48)
reading A's mask via path reproconflict-0: digest=ad7facb2586fc6e9 matches A digest=False
REPRODUCED WRONG MASK: True
```

后果与题述一致：A 仍在接单、A 内存里的映射仍指向被 unlink 的旧 inode 并继续写；
而本机复核按 claim 返回的段名 `/dev/shm/reproconflict-0` 逐块打开，读到的是
B 新建段里的字节 → 摘要不符、读错掩膜。此外 A 优雅退出时的 `unlink` 还会
删掉 B 正在用的同名段。

## 2. 修复内容

核心思路：**前缀级所有权锁（flock）+ 获锁后的残留接管清扫 + 每次启动的代际段名**。
新增 `app/ownership.py`，并改造 `app/slots.py`、`app/main.py`、前端、Compose、
README 与测试/验证脚本。

### 2.1 新增 `app/ownership.py`

- `PrefixInUseError`：同前缀已被存活实例持有时抛出，消息带稳定标记
  `[SHM_PREFIX_CONFLICT]` 与持有方元数据（pid、generation、host、段名）。
- `PrefixLease.acquire(prefix, capacity)`：
  1. 在共享内存文件系统上打开稳定锁文件 `/dev/shm/<safe-prefix>.owner.lock`
     （前缀做安全字符归一化），对其加 `fcntl.flock(LOCK_EX | LOCK_NB)`。
     锁与打开文件描述关联，**进程退出（含 SIGKILL/崩溃）时由内核自动释放**，
     因此异常退出后重启不会被死实例阻塞；同进程第二个 fd 也会被拒绝（支持
     进程内测试）。
  2. 抢锁失败 → 读锁文件里的持有方信息，关闭自己的 fd，抛 `PrefixInUseError`。
     此路径**不创建、不 unlink 任何槽段**，原槽位原样保留。
  3. 抢锁成功 = 命名空间内没有存活的同前缀 owner。随后扫描 `/dev/shm` 中匹配
     `^<prefix>-(?:g[0-9a-f]+-)?[0-9]+$` 的条目（同时覆盖旧固定名
     `<prefix>-<i>` 与历代代际名 `<prefix>-g<gen>-<i>`），best-effort
     `unlink` 清掉崩溃残留（“清掉残留槽”）。
  4.  mint 随机 `generation`（uuid4 hex 前 12 位），段名改为
     `<prefix>-g<generation>-<index>`；把 owner 元数据写入锁文件（仅诊断，
     flock 才是权威）。
- `segment_name(i)` / `segment_names()`；`release()` 释放 flock 并关 fd。
  锁文件**刻意常驻、不 unlink**：否则在“旧锁路径被删、新 contender 已打开旧
  inode”的窗口里会出现两个 flock 域，破坏互斥。文件仅数百字节 tmpfs。
- `list_prefix_segments()` / `unlink_shm_entry()`：按裸名清理，先 `unlink`
  `/dev/shm/<name>`，失败再回退 `_posixshmem.shm_unlink`。

### 2.2 改造 `app/slots.py`

- `SlotManager.__init__` 先 `PrefixLease.acquire(...)`，再用
  `lease.segment_name(index)` 建段；构造失败路径关闭已建段并 `lease.close()`。
- 接管清扫到残留时打 `logger.warning` 并发 `prefix_takeover` 事件；每建一个段
  发 `slots_created` 事件（含 `shm_name`/`generation`），可经 `/api/state`
  事件流观察。
- `snapshot()` 与新增 `ownership()` 暴露 `prefix / generation / owner_pid /
  shm_names / lock_file / residual_removed_on_start`（既有字段全部保留）。
- `close()` 先关/ unlink 本代际段，再释放前缀锁；幂等。
- `_create_segment` 保留 `FileExistsError` 防御重试，但现在只可能命中本代际
  同名残留；对存活 peer 段的危险 unlink 已被前置锁根除。
- 原有状态机、claim token 代际校验、TTL、idle 回收等逻辑一字未动。

### 2.3 改造 `app/main.py`

- lifespan 构造 `SlotManager` 时捕获 `PrefixInUseError`，用
  `logger.error` 打印完整冲突原因（含 `[SHM_PREFIX_CONFLICT]`）后**重新抛出**。
  uvicorn 0.55 的 lifespan 启动失败路径会记录 “Application startup failed.
  Exiting.” 并 `sys.exit(STARTUP_FAILURE=3)` —— 实测第二份服务退出码为 3，
  满足“启动失败的一方须报错退出”。
- `/api/state` 自动带出归属/代际字段；前端 `app/static/index.html` 的槽位面板
  新增“共享前缀 / 实例代际”两行，网页提交图片、查看槽位与事件的原功能不变。

### 2.4 Docker Compose（`docker-compose.yml`）

- 默认 `docker compose up` 仍是 `api` + `reviewer`（api `ipc: shareable`、
  reviewer `ipc: service:api`，前缀 `gsbmask`），与原拓扑一致；注释更新为
  锁/代际机制说明。
- 新增 **profile `conflict`** 的 `api-conflict` 服务：同一镜像、同一前缀、
  `ipc: service:api` 共享 api 的 IPC/shm 命名空间、映射 8001、
  `restart: "no"`，用于一条命令演练冲突：
  `docker compose --profile conflict run --rm api-conflict`
  （预期打印冲突标记并非零退出，原 api/reviewer 不受影响）。

### 2.5 测试与验证脚本

- 新增 `tests/test_prefix_ownership.py`（7 个用例）：
  同前缀第二份被拒且错误带标记；失败方不改变持有方段的 inode/字节、持有方仍可
  接单；不同前缀共存；接管清扫旧固定名+旧代际残留；close 后同前缀可再获锁；
  旧代际迟到 `shm_unlink` 不影响新代际；**SIGKILL 子进程持有前缀 → 测试进程
  立即同前缀重启 → 回放旧清理 → 新掩膜摘要一致**的完整进程级用例。
- 新增 `scripts/verify_startup_conflict.py`：真实 uvicorn 子进程 + 真实
  `app.reviewer` 子进程的 19 项检查，覆盖题述两个场景，支持
  `--prefix/--port-a/--port-b/--json-out`，全过退出 0。
- 更新 `README.md`（需求对照表、Compose/本机运行、冲突演练、验证命令、配置、
  测试数量与已知限制）。

## 3. 实测结果

环境：Linux 7.0、Python 3.11.2（在 `/workspace/.venv` 安装
`requirements.txt` 固定依赖 + pytest）；沙箱无 Docker 守护进程。

### 3.1 单元/接口测试

```
$ /workspace/.venv/bin/python -m pytest tests -q
36 passed, 1 warning in 2.96s      # 原 29 个全过 + 新增 7 个
```

原端到端脚本：

```
$ /workspace/.venv/bin/python -m scripts.e2e_demo
... 全部检查 true（慢读跨期限 digest_ok、429 且模型未运行、过期 410、模型失败归还）
E2E: PASS
```

页面内联 JS 经 `node --check` 通过。

### 3.2 启动冲突 + 重启后迟到清理（`scripts/verify_startup_conflict.py`，连跑两次）

第一次：`VERIFY` 输出 `passed: 19, failed: 0`，`VERIFY: PASS`，进程退出 0；
第二次（可重复性）同样 **19/19 PASS、退出 0**。关键实测摘录（第二次运行）：

```
[PASS] A becomes healthy on its original port -- pid=716 port=8211
[PASS] reviewer reviews A's first mask with matching digest -- OK bytes=4096 defects=24
[PASS] second same-prefix instance reports conflict and exits non-zero -- B rc=3
       (uvicorn STARTUP_FAILURE=3 expected); marker=yes
# B 日志原文：
[SHM_PREFIX_CONFLICT] shared-memory prefix 'gsbverify' is already in use by a
  running service (owned by pid=716 generation=9cc208e655d9 host=...
  segment_names=['gsbverify-g9cc208e655d9-0', 'gsbverify-g9cc208e655d9-1']).
  Refusing to start a second service on the same prefix; the existing slots are
  untouched. ...
app.ownership.PrefixInUseError: ...
ERROR:    Application startup failed. Exiting.
[PASS] B never served its port -- port 8212 health after exit=False
[PASS] original slot segment keeps same inode and exact mask bytes -- inode 361->361; digest match=True
[PASS] A keeps its generation and segment names -- gen=9cc208e655d9
[PASS] A still accepts uploads and reviewer verifies after conflict -- OK bytes=4096
# --- 场景二：SIGKILL A 后立即同前缀重启 ---
[PASS] old instance is dead and its port closed
[PASS] restart with same prefix becomes healthy (takeover) -- pid=754
[PASS] restart mints a new generation with disjoint segment names
       -- old_gen=9cc208e655d9 new_gen=83696027befa
[PASS] restart cleared residual prefix slots
       -- C sweep removed=['gsbverify-g9cc208e655d9-0', 'gsbverify-g9cc208e655d9-1']
# C 服务日志：
prefix gsbverify generation 83696027befa took over 2 residual shm segment(s):
  gsbverify-g9cc208e655d9-0, gsbverify-g9cc208e655d9-1
[PASS] newly published mask is readable from shm before late cleanup
       -- name=gsbverify-g83696027befa-0 digest=5b278af44bd6
# 回放旧实例迟到清理：对旧代际名逐个 unlink（含重复到达），均为幂等 no-op
[PASS] new generation segment survives the late old cleanup
[PASS] reviewer reads new mask after late cleanup and digest verifies
       -- [reviewer] 6fd3276a OK bytes=4096 defects=24 (64x64) release released=True
[PASS] restarted service keeps accepting and reviewing orders
```

即：冲突时**只有 A 接单**，B 报错退出（码 3），A 槽位 inode/字节/代际完全不变，
A 与真实复核全程 OK；崩溃重启后 C 清掉两个残留旧段、新代际掩膜在旧清理迟到后
仍可按段名读出且摘要通过真实 reviewer 校验。

### 3.3 Docker Compose 拓扑的宿主等价实测 + Compose 配置校验

沙箱内没有 docker CLI/守护进程（无 `/var/run/docker.sock`、无 root/sudo、
无 `newuidmap`），无法真正 `docker compose up`。作为替代：

- 下载独立 Docker Compose v5.8.1 二进制对 `docker-compose.yml` 做本地渲染校验
  （`config` 不需守护进程）：
  ```
  $ docker-compose -f docker-compose.yml config --quiet
  COMPOSE CONFIG VALID (default profiles)
  default services: api, reviewer
  --profile conflict services: api, api-conflict, reviewer
  ```
  渲染确认 `api-conflict` 为 `ipc: service:api`、`ports: 8001->8000`、
  `restart: "no"`。
- 用与 Compose 完全相同的环境变量与 reviewer 参数在宿主起
  `api(MASK_SHM_PREFIX=gsbmask,:8000)` + 常驻 `app.reviewer --chunk 512
  --delay-ms 200`（即 Compose 的 api/reviewer 拓扑，共享真实 `/dev/shm`），
  模拟网页三次提交（脚本 `/tmp/gsb-repro/compose_topology_check.py`）：
  ```
  GET / -> 200 text/html; charset=utf-8 title=True
  /api/state prefix=gsbmask gen=0539c93bb06c names=['gsbmask-g0539c93bb06c-0', ...-1]
  upload seed=301/302/303 -> 200
  [reviewer] 16a12378 OK bytes=4096 defects=15 ; release released=True
  [reviewer] 42edc5fd OK bytes=4096 defects=19 ; release released=True
  [reviewer] aa098917 OK bytes=4096 defects=13 ; release released=True
  final state free=2 model_runs=3 inspect=3
  TOPO CHECK: PASS
  ```
  结束后进程全部停止、`/dev/shm/gsbmask*` 已清理；当前无测试端口监听、无残留
  服务进程。

## 4. 改动文件清单

| 文件 | 类型 | 说明 |
| --- | --- | --- |
| `app/ownership.py` | 新增 | flock 前缀租约、冲突异常、残留扫描清扫、代际段名、owner 元数据 |
| `app/slots.py` | 修改 | 接入租约/代际命名/接管事件/归属诊断；close 释放锁；其余状态机不变 |
| `app/main.py` | 修改 | lifespan 捕获冲突并明确报错后重抛（uvicorn 非零退出 3）；logging |
| `app/static/index.html` | 修改 | 槽位面板显示共享前缀与实例代际（JS 通过 node 语法检查） |
| `docker-compose.yml` | 修改 | 注释说明新机制；新增 `conflict` profile 的 `api-conflict` 演练服务 |
| `README.md` | 修改 | 需求对照、运行/冲突演练/验证说明、测试与限制更新 |
| `tests/test_prefix_ownership.py` | 新增 | 7 个归属/冲突/接管/迟到清理回归测试 |
| `scripts/verify_startup_conflict.py` | 新增 | 19 项真实进程冲突+重启迟到清理验证脚本（可重复运行） |

另在 `/workspace/.venv` 建了虚拟环境安装依赖（`.gitignore` 已忽略 `.venv/`），
不属于交付代码。未做 git commit（用户未要求；工作区索引本就处于归档快照的
“已暂存删除 + 工作树未跟踪”状态，未改动 git 索引）。

## 5. 未完成项 / 注意事项

1. **未在沙箱内真正运行 Docker Compose**：环境无 Docker 守护进程且非 root，
   仅完成 Compose 文件 `config` 校验，并用宿主真实进程 1:1 验证了
   api+reviewer 共享 `/dev/shm` 的行为。在有 Docker 的机器上按 README 命令
   执行 `docker compose up --build` 与 `docker compose --profile conflict run
   --rm api-conflict` 即可复核；冲突 profile 依赖 `ipc: service:api` 共享
   `/dev/shm`（与现有 reviewer 同一机制）。
2. **无浏览器端到端自动化**：页面仅做了 JS 语法检查 + HTTP 级接口与真实
   reviewer 进程验证；未跑 Playwright 类浏览器点击。
3. **仍为单 worker / 单 API 进程假设**：槽位领取状态在 API 进程内存；
   `uvicorn --workers >1` 不支持。新锁会让固定前缀下的多余 worker 快速失败
   （而不是静默互相踩段），但多 worker 横向扩展仍需独立协调层。
4. **锁文件常驻**：`<prefix>.owner.lock` 设计上不 unlink（避免锁路径竞态），
   每个前缀数百字节；pytest 随机前缀会在 `/dev/shm` 留下若干
   `<uuid>.owner.lock`（无段残留、不影响功能），如需可在 CI 清理或加
   conftest 回收。
5. **只协调新代码实例**：若命名空间里还跑着修复前的旧版服务（不持有锁），
   新实例无法识别它；升级时应先停掉旧实例再用原前缀重启（这正是本次事故的
   处置顺序）。
6. 未做鉴权/TLS（沿用原演示定位：本机/受信网络）。
