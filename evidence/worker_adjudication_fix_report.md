# 多 CPU 作业结果判定修复报告（worker 提前退出 / 部分计数冒充整份成绩）

- 日期：2026-12-02
- 范围：`app/bench_worker.py`（多 CPU 监督与结果判定）、`app/manager.py`（API 侧判定、失败原因、回收顺序）、`app/main.py`（/docs 规则说明）
- 新增：`tests/test_worker_adjudication.py`、`tests/test_fault_adjudication.py`、`scripts/selftest_worker_fault.py`、`docker-compose.faultcheck.yml`
- 验证机：AMD Ryzen 5 4600U（6 物理核 / 12 逻辑 CPU，兄弟对 `[0,1]…[10,11]`，单 NUMA node0），Linux 7.0.0-31-generic，Python 3.11.2，依赖 fastapi 0.115.6 / uvicorn 0.34.0 / pydantic 2.10.4；沙箱 cgroup `cpu.max=200000/100000`（约 2 CPU 配额），绝对值被节流，断言只看正确性与相对行为。

## 1. 缺陷复现（修改前，证据 `worker_fix_before_bug_repro.log`）

用与调度器相同的方式把 `app.bench_worker --duration 3 --cpus 0,1,2,3` 外层进程绑到 `0-3`、开 GO 闸门后，在 t≈0.37s 用 SIGKILL 杀掉钉在逻辑 CPU 3 上的 per-CPU worker：

```
[  0.37s] SIGKILL cpu3 worker pid=269 (affinity=3)
[  3.08s] bench_worker exited rc=0 (fault killed at t=0.37)
{
  "logical_cpus": [0, 1, 2, 3],
  "cpu_count_used": 3,
  "total_operations": 89976,
  "ops_per_second": 29643.395,
  "warnings": ["cpu bench-cpu-3 produced no result (exit=-9)"]
}
BUG REPRODUCED: True -> partial counts published as the job score with rc=0
```

根因有三层：

1. **判定是“部分成功即成功”**：旧 `bench_worker.main()` 顺序 `conn.recv()` 收集结果，EOF/异常只追加到 `errors`；只要 `per_cpu` 非空就照常打印 `BENCH_RESULT_JSON`（`cpu_count_used=len(per_cpu)`）并 `return 0`（仅当全部失败才返回 4）。
2. **API 只看外层退出码与结果行**：`manager._execute_job` 见 rc=0 且能解析结果行就置 `succeeded`，把 3 个 CPU 的聚合数当成整份 4-CPU 成绩公布，`warnings` 里的故障在响应字段中不可见。
3. **没有并发监督与及时止损**：父进程按 CPU 顺序阻塞读管道，后启动的 CPU 3 先死时，父进程仍阻塞在 CPU 0 的 `recv()` 上，一直等到其余 CPU 跑满 3 s；也不会主动终止剩余 worker。回收侧只 `proc.wait()` 外层直接子进程，未显式确认同组 per-CPU 进程全部退出。

## 2. 修复内容

### 2.1 `app/bench_worker.py`：并发监督 + 全有或全无判定

- 每个分配的逻辑 CPU 一个 `CpuSlot`（`mp.Process` + 单向结果管道 + 收到的载荷/退出态），所有 worker 在 GO 后并发启动。
- 监督循环以 ≤0.1 s 节拍同时做两件事：
  - **非阻塞轮询每个 `proc.exitcode`**：某 CPU 尚未交结果但进程已退出（非零/零）、或交了结果后进程非零退出，立即判定故障；
  - 用 `multiprocessing.connection.wait` 并发等所有管道可读：收到合法结果（含 `ops`/`cpu`）入账；收到 `error` 载荷、无法识别载荷或 EOF（worker 死亡未发送）立即判定故障。
- **任一故障即进入紧急停机**：`_stop_and_reap(abort=True)` 立刻对所有仍存活的兄弟 worker `terminate()`（SIGTERM），join 宽限 5 s 后对残留 `kill()`（SIGKILL）并逐个回收；故障 CPU 本身的进程也在裁决前 join 回收。根因故障与“被连带停止的兄弟”分开记录（`failures` vs `stopped_workers`），避免把止损动作误报成多个根因。
- **裁决 `_adjudicate`** 对每个 CPU 分类：`worker_error`（主动报错）、`worker_exited_without_result`（异常退出/被信号杀死，含 exitcode 与信号名）、`worker_no_result`（exit 0 但没交数）、`worker_pipe_error`、`worker_hang_without_result`、`worker_abnormal_exit_after_result`（交数后非正常退出）。
- **只有 `faults` 为空且 `len(results)==len(cpus)` 且每个 worker exitcode=0 时**才打印 `BENCH_RESULT_JSON`（新增每 CPU `exitcode` 与 `worker_exit_codes`，`cpu_count_used` 恒等于分配数，`warnings=[]`）并返回 0。
- 任一故障打印**结构化** `BENCH_FAILURE_JSON`（含 `logical_cpus`、`failures[{cpu,kind,reason,exitcode}]`、`stopped_workers`、`received_cpus`、`missing_cpus`、耗时）到 stdout，stderr 打印人类可读明细，进程退出码 **1**（`WORKER_FAILURE_EXIT`）。旧的 GO 闸门、绑核自校验、exit 42/3/2 协议保持不变。
- 新增**仅测试用故障注入钩子**（默认全部不生效；服务进程环境经 `manager` 的 `env={**os.environ}` 传给 worker）：
  `BENCH_FAULT_CPU`（指定逻辑 CPU 号）、`BENCH_FAULT_CPU_INDEX`（排序后下标，`last` 指向最后启动的 CPU）、`BENCH_FAULT_MODE`（`early_exit` 默认 / `no_result` / `error` / `crash`）、`BENCH_FAULT_DELAY_SECONDS`、`BENCH_FAULT_EXIT_CODE`；配置与 `--cpus` 不一致时以退出码 2 快速失败，不会静默跑成健康作业。

### 2.2 `app/manager.py`：API 侧严格判定、故障定位、回收加固

- 新增 `_parse_worker_failure_line` 与 `_failure_reason_from_worker_failure`：识别 `BENCH_FAILURE_JSON`，把每条故障拼成中文 `failure_reason`，**明确写出“逻辑 CPU N 的 worker 故障[kind]（exitcode=…）: 原因”**，并附连带停止的 CPU、未交数 CPU、入口退出码与 stderr 摘要。该分支在普通 rc≠0 分支之前，且**不设置** `ops_per_second/total_operations/elapsed_seconds`（保持 `null`，成绩留空），追加事件 `worker_adjudication_failed`（含完整结构化 failure）与 `terminal=failed`。
- 新增 `_result_completeness_problems` 防御性校验：即使收到 rc=0 的结果行，也核对 `logical_cpus` 与作业绑定集合一致、每个绑定 CPU 都有 `per_cpu` 条目、无越界 CPU、`cpu_count_used==应到数`、每个 per-CPU `exitcode` 为 0、总数非负；任一不满足即 `failed`（事件 `worker_result_incomplete`），同样不留成绩。
- 成功路径追加审计事件 `worker_result_adjudicated`（`expected_cpus`、`received_cpus`、每个 CPU 的 operations/exitcode、`all_workers_exited_zero`），`benchmark_finished` 明细增加 `cpu_count_used`。
- `_reap_and_release` 在直接子进程 `child_reaped` 之后、归还租约之前，新增 `_await_process_group_quiesced`：通过 `/proc` 扫描同进程组（pgid=bench_worker pid，含全部 per-CPU worker）的成员与存活状态，最多等 2 s（50 ms 轮询；僵尸态视为已退出）；仍有活成员则对整个进程组补发 SIGKILL 并记录 `process_group_kill_escalation`，随后追加 `process_group_reaped` 事件（含 `live_members_remaining`）。**确认全组退出后才 `allocator.release` 归还整核**，随后 `_run_job` 的 `_wake.set()` 立即唤醒调度器，其他有足够空核的作业照常派发。
- 取消路径语义不变（取消优先、在统一回收点 settle `cancelled`），新的组静止检查对取消时的整组 SIGTERM 同样生效。

### 2.3 文档与 Docker 复测入口

- `app/main.py` 的 `/docs` OpenAPI 描述新增“多 CPU 作业执行全有或全无判定……”规则说明（已在 `/openapi.json` 与 `/docs` 页面实测可见）。
- 新增 `docker-compose.faultcheck.yml`：**仅复测用**覆盖文件，给服务注入 `BENCH_FAULT_CPU_INDEX=last` 等变量并额外映射宿主 8013→容器 8000；与基础 `docker-compose.yml` 叠加即可在装有 Docker Compose 的机器上复现单 worker 中断的 HTTP 全链路（命令见 §5）。生产 `docker-compose.yml` 不包含任何注入变量。
- 新增 `scripts/selftest_worker_fault.py`（stdlib）：HTTP 故障复测脚本，支持 `--base-url` 对接已启动的故障服务器，或 `--spawn-server` 自行用当前解释器拉起带注入的 uvicorn；输出 PASS/FAIL 与 JSON 报告。

## 3. 改动核对（交付前自检）

- 编译：`python -m py_compile app/*.py scripts/selftest_worker_fault.py tests/test_worker_adjudication.py tests/test_fault_adjudication.py` 通过；`import app.manager / app.bench_worker` 通过。
- 测试从原 12 个增至 **23 个，全部 OK**（日志 `evidence/unit_tests_after_worker_fix.log`）：
  - 原 12 个拓扑/分配器/取消竞态回归全部仍通过（含进程级开闸前取消、运行中取消回收顺序）。
  - 新增 `tests/test_worker_adjudication.py`（10 个）：故障配置解析 4 个；健康 4-CPU 全聚合且每 CPU exitcode=0 1 个；`early_exit`（last CPU、exit 7、0.2 s 延迟，断言 <2.5 s 完成且兄弟 `{0,1,2}` 被停）、`error`、`no_result`、`crash` 各 1 个；**从外部 SIGKILL 一个真实 per-CPU worker 复刻原始事故** 1 个（断言 rc=1、FAILURE 行、CPU 3 exitcode=-9 且原因含 SIGKILL、<2.5 s 失败、无残留进程）。
  - 新增 `tests/test_fault_adjudication.py`（1 个）：`JobManager` 全链路——2 物理核（4 逻辑 CPU）作业在 last CPU 注入早退 → 经 manager 判定 `failed`、三个成绩字段均 `None`、`failure_reason` 含“逻辑 CPU 3”“worker_exited_without_result”“退出码 7”、事件顺序 `child_reaped < process_group_reaped < cores_released`、空闲整核恢复 2；清除注入后提交 1 核作业 → `succeeded`、ops>0、`worker_result_adjudicated.received_cpus=[0,1]`、`all_workers_exited_zero=true`，证明故障归还核后同管理器内后续健康作业照常成功。
- 进程残留：所有测试与 e2e 结束后 `/proc` 扫描无 `app.bench_worker` / per-CPU 残留，8000/8010/8013/8014 无监听，无遗留 uvicorn。
- 配置核对：`docker-compose.yml` 与 `docker-compose.faultcheck.yml` 均通过 YAML 解析；Dockerfile 的 `COPY requirements.txt`、`COPY app /app/app` 目标在上下文中存在（含 vendored Swagger 资源）；compose CMD 与本机复测使用的 uvicorn 命令一致。

## 4. 实测结果（最终代码）

| 复测项 | 命令 / 方式 | 结果 | 证据 |
|---|---|---|---|
| 修改前缺陷复现 | 直接起 worker + 外部 SIGKILL cpu3 | 旧代码 rc=0、发布 `cpu_count_used=3` 部分成绩，3.08 s 才结束 | `worker_fix_before_bug_repro.log` |
| 单元/规则测试 | `.venv/bin/python -m unittest discover -s tests -v` | **23/23 OK**（4.7 s） | `unit_tests_after_worker_fix.log` |
| 完整原生 e2e（250 ms 开闸延迟、3 轮取消） | `bash scripts/run_native_selftest.sh`（:8010） | **75 passed / 0 failed**，10.6 s，退出码 0；3/3 开闸前取消；新增 `process_group_reaped` 事件链齐全；无残留 | `selftest_e2e_after_fix_port8010.log`、`selftest_after_worker_fix_delay250_report.json` |
| 默认时序完整 e2e（生产配置，:8000） | `python scripts/selftest.py --base-url http://127.0.0.1:8000 --cancel-iterations 2` | **65 passed / 0 failed**，8.1 s | `selftest_e2e_after_worker_fix_default_port8000.log`、`selftest_after_worker_fix_default_port8000_report.json` |
| 单 worker 中断 HTTP 全链路 | `python scripts/selftest_worker_fault.py --spawn-server --port 8014`（注入 last CPU early_exit 0.3 s，duration=4，2 核→CPU[0,1,2,3]） | **14/14 PASS**，1.6 s；故障作业 **0.40 s** 即 `failed`（旧行为要等 4 s）；`ops/total/elapsed=null`；原因含“逻辑 CPU 3 … exitcode=7 … 未交回本次运算数”；兄弟 CPU 0/1/2 被 SIGTERM（exitcode=-15）；空闲核 6→6；无残留；随后探针作业正常派发并走完回收 | `worker_fault_e2e_final.log`、`worker_fault_http_report.json` |
| `/docs` 提交/查询正常多 CPU 跑分 | 起 :8000（与 compose 同 CMD），抓 `/docs`、`/openapi.json`，POST 2 核 2 s 作业并轮询 | `/docs` 200 且引用本地 swagger bundle；作业 `083697eb6f14` `succeeded`，`bound_cpus=[0,1,2,3]`，四个 CPU 计数 12892/12471/12524/12754，合计 **50641**（与 total 一致），ops/s=25300.041，elapsed=2.001617；`worker_result_adjudicated` 显示 4/4 收到、全部 exitcode=0；结束后空闲整核恢复 6 | `worker_fix_docs_curl_transcript.txt`、`server_port8000_after_fix.log`（无 ERROR/Traceback） |
| 外部 SIGKILL 回归（协议级） | 单测 `test_external_sigkill_of_one_cpu_worker_reproduces_reported_incident` | kill 后 0.32 s 作业失败，FAILURE 行 CPU 3 exitcode=-9/SIGKILL，无 RESULT 行，无残留 | `unit_tests_after_worker_fix.log` |

关键时序对比（同一“CPU 3 在 t≈0.3 s 故障、其余 CPU 时长 3–4 s”场景）：

- 修复前：外层 3.08 s 退出、rc=0、公布 3/4 CPU 的聚合分。
- 修复后（直接协议）：0.17–0.33 s 退出、rc=1、结构化失败并标出 CPU 3；
- 修复后（HTTP）：提交到终态轮询 0.40 s，API 返回 `failed` 且成绩为空。

正常路径数值一致性示例（/docs 转录）：`total_operations = 12892 + 12471 + 12524 + 12754 = 50641`，与 API 的 `total_operations` 完全相等；并发分核 e2e 中两作业各 3 核（6 逻辑 CPU）的 `per_cpu` 聚合、核不相交、NUMA 一致等旧断言在新判定下全部仍通过。

## 5. Docker Compose 交付与复测命令

本沙箱**没有 Docker / Docker Compose / 容器 socket，也无 sudo**（`command -v docker docker-compose podman` 均无，`/var/run/docker.sock` 不存在），因此与上一轮交付相同，未能在本机实际执行 `docker compose up --build`；已用同一 Python 3.11、锁定依赖、与 Dockerfile 相同的 uvicorn 启动命令完成全部原生验证，并逐项核对了 Dockerfile/compose 配置与新增覆盖文件。在装有 Docker Compose 的压测机上：

```bash
# 正常跑分 + /docs 提交查询（生产配置）
docker compose up --build -d
# 浏览器打开 http://localhost:8000/docs ，或：
curl -s -X POST http://localhost:8000/api/jobs -H 'Content-Type: application/json' \
  -d '{"duration_seconds": 2, "physical_cores": 2, "name": "normal-multicpu"}'
curl -s http://localhost:8000/api/jobs/<job_id> | python3 -m json.tool
python3 scripts/selftest.py --base-url http://127.0.0.1:8000 \
  --cancel-iterations 2 --report evidence/selftest_docker_report.json
docker compose logs -f cpu-scheduler
docker compose down

# 单个 worker 中断复测（叠加仅测试用注入覆盖，服务器在宿主 8013）
docker compose -f docker-compose.yml -f docker-compose.faultcheck.yml up --build -d
python3 scripts/selftest_worker_fault.py --base-url http://127.0.0.1:8013 \
  --report evidence/worker_fault_http_report_docker.json
# 也可直接在 http://localhost:8013/docs 提交 2 核作业，观察 failed + 故障 CPU 3 + 成绩 null
docker compose -f docker-compose.yml -f docker-compose.faultcheck.yml down
```

注意：`scripts/`、`tests/` 已在 `.dockerignore` 中（镜像只 COPY `app/` 与 `requirements.txt`，运行期不需要脚本）；自测脚本在宿主机对映射端口运行即可。若构建机无公网，需为 pip 配置内网镜像或预置 `python:3.11-slim-bookworm` 基础镜像与依赖缓存（运行期仅 fastapi/uvicorn/pydantic）。

## 6. 待补事项 / 限制

1. **Docker Compose 实际构建与运行未在本沙箱执行**（无 Docker 守护进程、无 root/sudo）；Docker 路径目前完成的是配置核对 + 等价原生全量验证。待在有 Docker Compose 的机器上按 §5 跑一遍 `docker compose up --build` 与故障覆盖复测，并把 `evidence/` 中的 Docker 日志/报告补回。
2. 故障注入钩子（`BENCH_FAULT_*`）是测试/演练设施：它只改变 `app.bench_worker` 子进程行为，生产 `docker-compose.yml` 默认不设置；若部署环境会注入未知环境变量，建议在部署清单中显式保持这些变量为空，或后续把注入开关改为仅在 `--selftest-fault` 显式 CLI 参数下生效（当前已要求变量显式配置且目标必须落在分配 CPU 内，错配即退出码 2）。
3. 作业与事件仍仅存内存，服务重启历史清空；单进程单事件循环调度，不支持多 uvicorn worker / 多副本（compose 已固定单实例）。
4. 本次实测绝对值受沙箱 2 核 cgroup 配额与 SMT 影响，ops/s 仅用于同机正确性/回归对比，不能外推为裸机成绩；故障判定时序（0.2–0.4 s）在更慢/更忙的机器上会按轮询节拍（≤0.1 s）与进程调度略有增加，但“远短于 duration、立即止损”的性质不变，脚本断言阈值（<2.5 s / `<duration-1`s）在常规压测机上留有充足余量。
5. `/redoc` 仍引用 CDN（`/docs` 已完全本地化）；未加鉴权/TLS，面向内网压测机。
6. 仓库 git 索引处于归档快照状态（原始文件在索引中标记为删除、工作区为解包后的未跟踪文件），本次未执行 git commit；如需留痕，建议在交付机上按团队流程重新 `git add` 并提交（提交信息需含规定的 Co-Authored-By 行）。
