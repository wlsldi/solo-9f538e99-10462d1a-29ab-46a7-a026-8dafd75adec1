# CPU 整核调度服务（FastAPI）

为 Linux 压测机提供的 **内置 CPU 基准调度服务**：提交基准运行秒数与所需物理核数，
服务按 NUMA 节点分配**空闲物理整核**（同核的全部在线逻辑 CPU），先绑核校验、
再开闸跑分；支持作业状态 / 实际绑定 CPU / 每秒运算次数 / 失败原因查询，
以及启动中取消。用 Docker Compose 启动后直接在 `/docs` 试跑。

---

## 1. 需求逐条落实

| 需求 | 实现位置 | 验证 |
|---|---|---|
| 提交运行秒数 + 所需物理核数 | `POST /api/jobs`（`app/models.py`） | e2e 全部用例 |
| 查询状态、实际绑到的逻辑 CPU、ops/s 或失败原因 | `GET /api/jobs/{id}`（含 `events` 事件链） | e2e 断言字段 |
| 一份作业只领同一 NUMA 节点的空闲整核 | `app/topology.py` `CoreAllocator.allocate` | 并发两作业 CPU/核集合不相交 |
| 同核在线逻辑 CPU 必须全在服务进程亲和掩码内，凑不齐整核拒绝派工 | `discover_topology` 资格判定 + `capacity_exists` | `taskset` 0-3 与分裂掩码两组实测 |
| 绑核成功才开跑 | `app/manager.py`：父进程 `sched_setaffinity(pid)` 并回读校验，子进程阻塞在 stdin 闸门，校验+取消检查后才写 `GO` | 事件链 `affinity_bound → start_gate_opened`；竞态测试 3/3 开闸前取消 |
| 启动中可取消；取消受理后即使绑核就绪也不再派发 | 取消标志/事件 + 开闸前检查点与可配置启动延迟 | 75/75 e2e，3/3 `cancel_before_gate` |
| 取消/绑核失败后等子进程退出并回收才腾核 | `_reap_and_release`：SIGTERM→SIGKILL 进程组 → `proc.wait()` 回收 → `allocator.release` | 事件时间戳 `child_reaped ≤ cores_released` |
| 有足够空核的其他作业照常启动 | 调度扫描队列时派发所有当前可容纳的作业，队头不阻塞；释放即唤醒 | 超售排队用例 Q2 采样到 `queued` 后启动 |
| Docker Compose 启动，从 /docs 试跑 | `Dockerfile` + `docker-compose.yml`；`/docs` 与 Swagger 资源已 vendored，离线可用 | YAML/路由/原生等价运行验证（本沙箱无 Docker，见 §8） |
| 交付前核对、自测并发分核与启动中取消、写明结果与未完成项 | `scripts/selftest.py`、`tests/`、`evidence/`、本文件 §7 | 单测 12/12；e2e 75/75 + 62/62 + 48/48 + 掩码边界 |

---

## 2. Docker Compose 启动（目标压测机）

```bash
# 在项目根目录（含 docker-compose.yml）
docker compose up --build -d

# 看日志 / 健康
docker compose logs -f cpu-scheduler
curl -s http://localhost:8000/health

# 打开交互式文档试跑
#   http://<压测机IP>:8000/docs
# 停止
docker compose down
```

- 容器内 uvicorn 监听 `0.0.0.0:8000`，compose 映射宿主机 `8000`。
- `/docs` 的 Swagger UI（JS/CSS/图标）已打包在 `app/static/swagger/`，
  **不依赖外网 CDN**；`/redoc` 仍使用 CDN（可选）。
- 服务以**单进程单事件循环**运行（作业队列与核租约都在进程内存），
  compose 已固定单个 uvicorn，请勿加 `--workers`。
- 容器默认能看到宿主机全部在线 CPU，服务进程亲和掩码即容器允许的 CPU 集合。
  若要用 cpuset 限定可调度核（例如只放行两个完整物理核 `0-3`）：

  ```bash
  docker run --rm -p 8000:8000 --cpuset-cpus=0-3 cpu-core-scheduler:1.0.0
  # 或在编排平台/ compose 等价设置 cpuset；服务会自动把跨掩码的物理核标记为不可分配
  ```

  当掩码只包含每个物理核的部分兄弟线程时，该核不可分配；
  请求核数超过任一 NUMA 节点可凑整核数时，作业会以 `failed` + 中文原因返回。

---

## 3. 从 /docs 试跑（curl 等价流程）

Swagger UI 中打开 `POST /api/jobs` → Try it out，示例体：

```json
{ "duration_seconds": 3, "physical_cores": 2, "name": "demo" }
```

也可以直接 curl（接口同时挂在 `/jobs...` 与 `/api/jobs...`）：

```bash
# 1) 提交（返回 201 + 作业 id，初始 state=queued）
curl -s -X POST http://localhost:8000/api/jobs \
  -H 'Content-Type: application/json' \
  -d '{"duration_seconds": 2, "physical_cores": 2}'

# 2) 查询状态 / 实际绑定 CPU / ops/s / 失败原因 / 完整事件链
curl -s http://localhost:8000/api/jobs/<job_id>

# 3) 取消（排队中、启动中、运行中均可；重复调用幂等返回 200）
curl -s -X POST http://localhost:8000/api/jobs/<job_id>/cancel

# 4) 查看拓扑：NUMA 节点、物理核、兄弟逻辑 CPU、掩码、各节点空闲整核
curl -s http://localhost:8000/api/topology

# 5) 列出全部作业
curl -s http://localhost:8000/api/jobs
```

一次成功作业的关键响应（本机实测，详见 `evidence/demo_transcript.txt`）：

```json
{
  "id": "cb54d27cc33b",
  "state": "succeeded",
  "duration_seconds": 2.0,
  "physical_cores": 2,
  "numa_node": 0,
  "allocated_cores": [
    {"numa_node": 0, "package_id": 0, "core_id": 0, "logical_cpus": [0, 1]},
    {"numa_node": 0, "package_id": 0, "core_id": 1, "logical_cpus": [2, 3]}
  ],
  "bound_cpus": [0, 1, 2, 3],
  "pid": 816,
  "ops_per_second": 25500.338,
  "total_operations": 51191,
  "elapsed_seconds": 2.007464,
  "failure_reason": null
}
```

取消作业的事件链（启动中取消，3/3 复现）：

```
accepted → cores_allocated → child_spawning → child_spawned → affinity_bound
→ cancel_requested → cancel_before_gate → child_reaped(returncode=-15)
→ cores_released → terminal(cancelled)
```

请求字段兼容别名：`duration` / `seconds` / `run_seconds`（= `duration_seconds`），
`cores` / `core_count` / `num_cores`（= `physical_cores`），`label`（= `name`）。
非法参数返回 FastAPI 标准 `422`。

---

## 4. 调度与生命周期语义

### 4.1 拓扑与整核资格（`app/topology.py`）

- 从 `/sys/devices/system/cpu/online`、`cpuN/topology/thread_siblings_list`、
  `physical_package_id`、`core_id` 与 `/sys/devices/system/node/nodeN/cpulist`
  发现 **NUMA 节点 → 物理核 → 在线逻辑 CPU**。
- 读取服务进程自身掩码 `os.sched_getaffinity(0)` 作为允许集合。
- 一个物理核**可分配**当且仅当它的全部兄弟逻辑 CPU 都在线且都在掩码内；
  否则进入 `ineligible_cores` 并附原因（例如
  `同核兄弟线程 [6, 7] 不在服务进程亲和掩码 [0, 1, 2, 3] 内`）。
- 分配单位是整核租约 `CoreLease`：`bound_cpus` 为所分配各核兄弟线程的并集。

### 4.2 分配策略（`CoreAllocator` + `JobManager._schedule_pending`）

- 作业只在**一个 NUMA 节点**内取核；在当前空闲整核数 ≥ 请求数的节点中，
  按 `(空闲核数最少, 节点号最小)` 做 best-fit，核按 `(numa, package, core_id)`
  确定性排序取前 N 个。
- 调度循环由「提交 / 终态释放 / 取消」事件与 0.25 s 兜底 tick 唤醒；
  每次扫描按提交顺序遍历队列，**所有当前能容纳的作业都会派发**，
  队头作业核不够时留在队列，不阻塞后面更小的作业。
- 区分两种“不够”：
  - 请求数 > 任一节点的**可分配容量** → 作业直接 `failed`，
    `failure_reason` 给出各节点可凑整核数（拒绝派工）；
  - 容量够但**当前空闲**不够（其他作业占用）→ 保持 `queued`，等释放唤醒。

### 4.3 启动闸门与绑核协议（`app/manager.py` + `app/bench_worker.py`）

每个作业对应一个基准子进程（独立进程组 `start_new_session=True`）：

1. 服务以 `python -m app.bench_worker --duration D --cpus a,b,...` 拉起子进程，
   stdin/stdout/stderr 均为管道，cwd 为项目根（容器内 `/app`）。
2. 服务在事件循环线程调用 `os.sched_setaffinity(child_pid, 绑定CPU集合)`，
   再 `os.sched_getaffinity(child_pid)` 回读，**必须与期望集合完全相等**；
   失败则向进程组发 SIGTERM 并按绑核失败处理。
3. 子进程启动后阻塞在 `stdin.readline()`，**不执行任何基准代码**。
4. 服务在开闸前再次检查取消标志（并支持 `JOB_STARTUP_GATE_DELAY_MS`
   制造宽窗口用于确定性竞态自测）；未取消才写入 `GO\n`。
5. 子进程收到 `GO` 后，为每个逻辑 CPU fork 一个 pinned 到该 CPU 的
   基准 worker（`app/benchmark.py`），跑满指定墙钟时长，聚合
   `BENCH_RESULT_JSON` 结果行到 stdout。

### 4.4 取消与回收顺序

- `POST /jobs/{id}/cancel` 只设置 `cancel_requested` 与 `asyncio.Event`
  （排队中作业立即置 `cancelled` 并移出队列，因为它没有任何租约/子进程）。
- `starting` 阶段：开闸检查点/延迟循环观察到取消 → 不开闸，直接返回；
  子进程仍阻塞在闸门上。
- `running` 阶段：`asyncio.wait` 同时等待 `proc.wait()` 与取消事件；
  取消先到则进入终止路径。
- 无论哪条路径，`_run_job` 的 `finally` 统一执行
  `_reap_and_release`：必要时对**整个进程组**发 SIGTERM，等待
  `proc.wait()`（宽限 `JOB_CANCEL_GRACE_SECONDS`，默认 5 s），
  超时升级 SIGKILL；**确认直接子进程退出并被回收后**，才把租约整核
  归还分配器并追加 `cores_released`，随后把作业终态 settle 为
  `cancelled`（成功/失败路径在 `_execute_job` 内已置终态）。
- 归还后 `wake.set()` 立即触发下一轮调度，其他有足够空核的作业照常启动。
- 自测还会 `pgrep -f app.bench_worker` 确认无残留进程。

### 4.5 状态机

```
queued ──调度命中──▶ starting ──GO──▶ running ──正常结束──▶ succeeded
  │                   │                │
  │取消(无租约)        │取消/绑核失败    │取消
  ▼                   ▼                ▼
cancelled         failed / cancelled  cancelled
                    (绑核失败/子进程异常/无结果)
```

终态：`succeeded` / `failed` / `cancelled`。`GET` 详情始终返回
带毫秒时间戳的 `events` 事件链，便于审计每一步（含 `child_reaped`、
`cores_released` 的先后）。

---

## 5. HTTP API 概览

| 方法与路径（`/api` 前缀可省） | 说明 |
|---|---|
| `GET /` | 极简中文落地页（链接 /docs、拓扑、curl 示例） |
| `GET /docs` | Swagger UI（本地 vendored 资源，离线可用） |
| `GET /openapi.json` | OpenAPI 3 规范 |
| `GET /health` | 健康检查 + 活跃/排队作业数 + 可分配整核总数 |
| `GET /topology`、`/api/topology` | 拓扑、服务掩码、各节点整核/空闲数、不可分配核及原因 |
| `POST /jobs`、`POST /api/jobs` | 提交作业，body：`duration_seconds`、`physical_cores`（+ 可选 `name`） |
| `GET /jobs`、`GET /api/jobs` | 作业列表（最新在前，摘要不含事件） |
| `GET /jobs/{id}`、`GET /api/jobs/{id}` | 作业详情（含 `events`、绑定 CPU、ops/s、原因）；未知 id → 404 |
| `POST /jobs/{id}/cancel`、`POST /api/jobs/{id}/cancel` | 取消，返回 `{cancel_accepted, message, job}`；未知 id → 404 |

作业对象关键字段：`state`、`cancel_requested`、`numa_node`、
`allocated_cores[]`（含每个核的 `logical_cpus`）、`bound_cpus[]`、`pid`、
`ops_per_second`、`total_operations`、`elapsed_seconds`、
`failure_reason`、`created_at/started_at/finished_at`、`events[]`。

---

## 6. 内置基准与 ops/s 定义

- 负载 `cpu-mixed-xorshift-fp-v1`（`app/benchmark.py`）：
  一个 **operation（op）** = 一轮固定混合运算（128 次 64 位 xorshift 混合
  步进 + 由 `sqrt` 派生值参与的浮点累加，结果进入 checksum 防止被优化）。
- 作业申请 N 个物理整核 → 绑定集合含 `2N` 个逻辑 CPU（本机 SMT=2）；
  worker 为**每个逻辑 CPU** fork 一个进程并 `sched_setaffinity` 钉到该 CPU，
  各跑 `duration_seconds` 墙钟时长。
- `total_operations` = 所有逻辑 CPU 的 op 数之和；
  `ops_per_second = total_operations / 基准阶段墙钟秒数`
  （worker 聚合的 `wall_elapsed_seconds`）。
- 该指标是**同机相对吞吐**，随 CPU 型号、频率、SMT、cgroup CPU 配额/节流
  变化；不代表 SPEC 等标准分数。并发分核的意义是保证两份作业不会落在
  同一物理核的不同线程上互相干扰。

可调环境变量（`app/config.py`，均有默认值）：

| 变量 | 默认 | 含义 |
|---|---|---|
| `BENCH_MIN_DURATION_SECONDS` / `BENCH_MAX_DURATION_SECONDS` | 0.25 / 3600 | 时长校验范围 |
| `BENCH_MIN_PHYSICAL_CORES` / `BENCH_MAX_PHYSICAL_CORES` | 1 / 256 | 核数校验范围 |
| `JOB_MAX_RECORDS` | 1000 | 内存作业记录上限（超限提交 → 429） |
| `JOB_STARTUP_GATE_DELAY_MS` | 0 | 绑核后、开闸前的延迟（自测竞态用；生产保持 0） |
| `JOB_CANCEL_GRACE_SECONDS` | 5 | SIGTERM 后等待回收的宽限，超时 SIGKILL |

---

## 7. 自测与实测结果（交付前核对）

测试机（本工作沙箱）：AMD Ryzen 5 4600U（6 物理核 / 12 逻辑 CPU，
兄弟对 `[0,1]…[10,11]`），单 NUMA node0（`0-11`），
Linux 7.0.0-31-generic，Python 3.11.2，依赖锁定
（fastapi 0.115.6 / uvicorn 0.34.0 / pydantic 2.10.4）。
沙箱 cgroup `cpu.max = 200000/100000`（**整机配额约 2 个 CPU**），
因此下列 ops/s 被节流，绝对值不代表裸机/Docker 无配额时的水平；
断言只要求 `ops_per_second > 0` 与调度正确性。

### 7.1 自动化测试

```bash
# 单元 / 调度规则测试（12 个，含合成 sysfs 多 NUMA、掩码资格、分配器、
# 进程级开闸前取消、运行中取消回归）
.venv/bin/python -m unittest discover -s tests -v

# 端到端自测（stdlib urllib，对任意已运行的服务）
.venv/bin/python scripts/selftest.py --base-url http://127.0.0.1:8000 \
    --cancel-iterations 3 --report evidence/selftest_final_report.json

# 一键原生验证（建 venv、装依赖、起 8010 带 250ms 闸门延迟、跑 e2e）
bash scripts/run_native_selftest.sh
```

原始输出与 JSON 报告在 `evidence/`：

- `selftest_e2e_final_port8000.log` / `selftest_final_report.json`
  —— 最终代码、端口 8000（与 compose 一致）、250 ms 闸门延迟、3 轮取消：
  **75 项检查全部 PASS，退出码 0，耗时 10.5 s**。
- `selftest_e2e_default-timing_port8011.log` —— 默认延迟（生产配置）：
  **62/62 PASS**。
- `selftest_e2e_mask-cpus0-3_port8012.log` / `selftest_mask0-3_report.json`
  —— `taskset -c 0-3` 掩码：**48/48 PASS**。
- `selftest_delay250_report.json` —— 首轮 72/72（脚本加固前）。
- `demo_transcript.txt` —— README 风格 curl/API 演示实录。

### 7.2 并发分核实测（最终轮，两作业各申请 3 物理核）

| 作业 | 绑定逻辑 CPU | 物理核 | ops/s | total ops |
|---|---|---|---|---|
| A `7d6add9333de` | `[0,1,2,3,4,5]` | core 0/1/2（NUMA0） | 12378.777 | 25646（2.07 s） |
| B `0cbc91c3f7ca` | `[6,7,8,9,10,11]` | core 4/5/6（NUMA0） | 12510.942 | 25964（2.08 s） |

- 两作业逻辑 CPU 集合、物理核集合**完全不相交**，合计正好 6 个可分配整核；
  每个上报核的 `logical_cpus` 与 sysfs `thread_siblings_list` 一致；
  全部 CPU 在线且在服务掩码内。

### 7.3 排队 / 释放 / 复用实测

- Q1 申请 6 核（占满 node0）跑 1.5 s：`bound_cpus=[0..11]`，ops/s 25439.14；
  Q2 申请 1 核在 Q1 运行期间提交，采样确认进入 `queued`；
  事件时间戳 `child_reaped → cores_released`，且 Q2 的 `cores_allocated`
  不早于 Q1 的 `cores_released`；Q2 随后在 `[0,1]` 上 succeeded，
  ops/s 22876.03；全部结束后拓扑空闲整核恢复为 6。

### 7.4 拒绝派工与掩码边界实测

- 申请 7 核（本机仅 6 个可分配整核）：作业终态 `failed`，原因
  `请求 7 个物理整核，但各 NUMA 节点在服务进程亲和掩码内可凑出的整核数为 {0: 6}；
  没有任何同一 NUMA 节点能提供 7 个…整核`，未生成子进程、未绑定 CPU。
- `taskset -c 0-3` 启动服务：拓扑自动识别仅 `[0,1]`、`[2,3]` 两个整核合格，
  其余 4 核列入 `ineligible_cores`；e2e 中并发两作业分别绑定 `[0,1]`
  （11943.6 ops/s）与 `[2,3]`（12117.5 ops/s），全部 48 项通过。
- `taskset -c 0,2,4,6,8,10`（每核只放一个兄弟线程）：`eligible_whole_cores=0`，
  提交 1 核作业 → `failed`，原因计数 `{0: 0}`，无 `bench_worker` 残留。
- 参数校验：负时长 / 0 核 / 时长超 3600 / 核数字符串均返回 422；
  未知作业与未知取消返回 404。

### 7.5 启动中取消竞态实测

- 带 250 ms 开闸延迟的确定性窗口：**3/3 轮**在 `affinity_bound` 之后、
  `start_gate_opened` 之前受理取消，事件链为
  `… affinity_bound → cancel_requested → cancel_before_gate →
  child_reaped(returncode=-15) → cores_released → terminal`；
  作业终态 `cancelled`、无 ops 结果；取消后空闲整核立即恢复 6，
  每轮探针 1 核作业均 succeeded（ops/s 23670 / 24907 / 23233，绑定 `[0,1]`）；
  `pgrep` 无残留 worker。
- 默认（无注入延迟）配置下 2 轮取消均落在运行阶段
  （`cancel_during_run`），同样正确终止、回收、释放并 settle。

### 7.6 自测中发现并修复的问题（如实记录）

首轮默认时序 e2e（取消恰好落在运行期等待竞争中）暴露一个真实缺陷：
取消先于子进程退出时，执行分支提前 `return`，终态 `cancelled` 的赋值
被跳过——`_reap_and_release` 已正确杀进程、回收、释放核（事件齐全），
但 `job.state` 停留在 `running`，轮询方会一直等不到终态。
修复方式：把取消路径的终态 settle 统一收归 `_reap_and_release`
（在 reap + release 之后置 `cancelled` 并追加 `terminal` 事件），
并新增回归单测
`test_cancel_while_running_settles_after_reap_and_release`。
修复后默认时序 62/62、最终代码 75/75、单测 12/12 全部通过。

### 7.7 /docs 与容器配置核对

- `GET /docs` → 200，HTML 引用 `/static/swagger/swagger-ui-bundle.js`
  与 `/static/swagger/swagger-ui.css`（无 CDN 引用）；
  两个静态资源分别 200、1,466,324 B / 154,985 B。
- `docker-compose.yml` 通过 YAML 解析，服务含 build（`.` / `Dockerfile`）、
  `8000:8000`、`init: true`、healthcheck、`stop_grace_period: 20s`；
  `Dockerfile` 基于 `python:3.11-slim-bookworm`，先装依赖再拷 `app/`
  （含 vendored 静态资源），CMD 与本机验证所用 uvicorn 命令一致。

---

## 8. 未完成项 / 限制

1. **本构建沙箱没有 Docker / Compose / 容器 socket，也无 sudo**
   （`command -v docker docker-compose podman …` 均无），
   因此**未能在本机实际执行 `docker compose up --build`**。
   已用同一 Python 3.11、锁定依赖、同一条 uvicorn 启动命令做完整原生验证
   （全部 e2e + 单测通过），并逐项核对了 Dockerfile/compose 配置。
   在装有 Docker Compose 的压测机上按 §2 执行即可；
   若该机构建时无公网，需为 pip 配置内网镜像或预置基础镜像/依赖缓存
   （运行期仅依赖 fastapi、uvicorn、pydantic 三个包）。
2. 作业与事件仅存内存，服务重启后历史清空（定位为压测调度器；
   如需持久化可加 SQLite/落盘）。
3. 单进程调度，不支持多 uvicorn worker / 多副本共享队列；
   compose 已固定单实例。
4. 调度策略为单服务内 best-fit；多 NUMA 机器上未做更复杂的
   跨节点负载均衡或节点偏好（提交接口不选 NUMA，由调度器决定）；
   实测机本身只有 1 个 NUMA 节点，多 NUMA 逻辑由合成 sysfs 单测覆盖。
5. 未加鉴权与 TLS，面向内网压测机；如需跨网段暴露应前置反代/网关。
6. `/redoc` 仍引用 CDN（`/docs` 已完全本地化）；如需要可按同样方式 vendor
   redoc 资源。
7. ops/s 是内置混合基准的相对指标，且本次实测受沙箱 2 核 cgroup 配额节流，
   报告中的绝对值不能外推为压测机裸跑成绩。

---

## 9. 目录结构

```
/workspace
├── Dockerfile                 # python:3.11-slim + 锁定依赖 + app 包
├── docker-compose.yml          # 一键启动（端口 8000、healthcheck、init）
├── requirements.txt           # fastapi / uvicorn[standard] / pydantic 锁定版本
├── .dockerignore
├── .gitignore
├── README.md                  # 本文件（含交付报告）
├── app/
│   ├── __init__.py
│   ├── main.py                # FastAPI 路由、lifespan、本地 /docs、静态资源
│   ├── config.py              # 环境变量配置
│   ├── models.py              # Pydantic 请求/响应模型（含字段别名）
│   ├── topology.py            # sysfs 拓扑发现、整核资格、CoreAllocator/Lease
│   ├── manager.py             # 作业状态机、调度扫描、启动闸门、取消/回收/腾核
│   ├── benchmark.py           # 内置混合 CPU  workload（每逻辑 CPU 进程）
│   ├── bench_worker.py        # 基准子进程入口（GO 闸门 + 聚合结果）
│   └── static/swagger/        # vendored Swagger UI 5.20.1（离线 /docs）
├── scripts/
│   ├── selftest.py            # stdlib 端到端自测（并发分核/排队/拒绝/取消竞态）
│   └── run_native_selftest.sh # 无 Docker 时的一键原生验证
├── tests/
│   ├── fake_sysfs.py          # 合成 sysfs 树构造器
│   ├── test_topology.py       # 解析/资格/多 NUMA/分配器单测
│   └── test_scheduler_rules.py# 队列取消、超额拒绝、开闸前/运行中取消回归
└── evidence/                   # 实测日志、JSON 报告、API 演示实录
```

## 10. 原生开发运行（无 Docker 时）

```bash
python3 -m venv .venv          # 若系统缺 ensurepip，可 python3 -m venv --without-pip .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/uvicorn app.main:app --host 0.0.0.0 --port 8000
# 打开 http://127.0.0.1:8000/docs
```
