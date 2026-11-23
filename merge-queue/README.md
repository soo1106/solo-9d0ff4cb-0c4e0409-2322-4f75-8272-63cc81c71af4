# 单仓库 Git 合并队列（FastAPI）

模拟 GitHub Merge Queue 的核心语义：分支入队时登记提交号，按入队顺序逐个与当前
主干 `main` 合并，对**合成提交**跑样例测试；测试期间主干允许照常推进，只有
"测试通过 **且** 主干仍指向本次合并基底" 时才推进主干，否则作废重做。

## 1. 语义与实现

### 处理流程（`app/worker.py`，单 worker 线程，FIFO 每次只处理队首一项）

1. `POST /queue` 入队：读取分支当前 HEAD 提交号并冻结登记（后续分支再推送不影响
   本次验证的提交），状态 `PENDING`。
2. worker 取最早的 `PENDING` 项置 `TESTING`，记录当前主干 `base`。
3. 在中心 **bare 仓库**之外创建独立 linked worktree，检出 `base`，执行
   `git merge --no-ff <入队提交>` 生成合成提交。
4. 在合成提交的 worktree 中运行测试（`app/runner.py`：优先仓库根的
   `run_tests.sh`，其次 pytest / unittest discover）。**此阶段不持锁，主干可被
   外部照常推进。**
5. 测试通过后重读主干：
   - 主干仍等于 `base`：用 `git update-ref refs/heads/main <new> <base>`
     做**比较交换（CAS）**推进，成功 -> `MERGED`；
   - 主干已变化（或 CAS 失败）：本次 run 记为 `OBSOLETE`，合成提交丢弃，
     队列项回到 `PENDING`，下一轮以新主干重新合并、重新测试；
6. 基底未变时，合并冲突 -> `CONFLICT`、测试失败 -> `FAILED`，原因与测试输出
   入库，队列继续处理下一项；若处理失败的同时主干也变了，同样按作废重做处理
   （`tests/test_worker_logic.py` 覆盖该分支）。

### 状态机

```
PENDING ──取队首──> TESTING ──测试通过+CAS成功──> MERGED
   ^                  │
   │                  ├──冲突/失败且基底未变──> CONFLICT / FAILED（终态，放行下一项）
   │                  │
   └──OBSOLETE（主干先变）── 回到队首用新主干重做
```

### 模块

| 文件 | 职责 |
| --- | --- |
| `app/main.py` | FastAPI 路由，Swagger UI 在 `/docs`（含复现包下载） |
| `app/worker.py` | 后台 worker、状态机、作废/重试逻辑，失败终态触发复现包 |
| `app/bundles.py` | 失败尝试的 Git bundle 生成、保留淘汰、下载流与孤儿清理 |
| `app/git_tools.py` | bare 仓库、worktree、合并、`update-ref` CAS |
| `app/runner.py` | 合成提交上的测试执行（含超时） |
| `app/db.py` | SQLite 持久化（items + runs + bundles）、线程锁 |
| `scripts/init_sample_repo.py` | 生成样例仓库（main + 4 个演示分支） |
| `tests/test_worker_logic.py` | worker 关键分支单元测试（mock git/runner） |
| `tests/test_bundle_logic.py` | 复现包淘汰/状态码/在途保护/准备失败隔离单测 |

### 持久化与韧性

- SQLite（WAL）保存队列项与每次 run 的基底、合成提交、原因、测试输出；
- 进程重启时残留的 `TESTING` 项自动复位为 `PENDING` 重新验证；
- worktree 用完即 `git worktree remove --force` 并 prune，异常路径也在
  `finally` 中清理。

### 失败尝试的离线复现包（Git bundle）

排查“测试失败”时，开发者可在 `/docs` 按**尝试号（run id）**下载当时受测
合成提交的 Git bundle，在空仓库离线复现：

```bash
curl -OJ http://localhost:8000/queue/attempts/<run_id>/bundle
git clone run-<run_id>-<sha>.bundle repro      # 空目录，离线克隆
cd repro && git switch --detach <合成提交号>    # 即 GET /queue/{id} 的 result_sha
sh run_tests.sh                                 # 原样复现失败
```

实现要点（`app/bundles.py`）：

- **开关与保留数**：`MQ_BUNDLES_ENABLED`（默认 `true`）、`MQ_BUNDLE_KEEP`
  （默认 `3`）。只为功能开启后、以**测试失败 `FAILED` 终态**结束的尝试生成
  bundle（合并冲突、作废重做的尝试不生成）；新失败淘汰最旧的包，磁盘与
  `bundles` 表始终只保留最近 3 个 `READY` 包。
- **自包含、与仓库解耦**：在 worktree 清理前于合成提交上执行
  `git bundle create <data>/bundles/run-<run>-<sha>.bundle HEAD`。bundle
  自带完整历史，之后清理 worktree、删除源分支、对裸仓库 `git gc
  --prune=now`、甚至服务重启，都不影响已保留的包（均已实测）。
- **淘汰语义**：淘汰只把元数据置 `GONE` 并 unlink 原文件；再请求旧包返回
  **HTTP 410 Gone**，而该次尝试的失败原因与完整测试输出仍可通过
  `GET /queue/{item_id}` 查询（`runs[].bundle_status` 同步为 `GONE`）。
- **下载途中淘汰不打断传输**：下载时先对同卷 bundle 建**硬链接**再打开独立
  inode（`StreamingResponse` 分块流式输出，结束/断连时在 `finally` 关闭句柄
  并删除临时硬链接）。因此即使响应已 200 后该包被新失败淘汰（原路径
  unlink），本次下载仍会完整传完；队列处理不受任何影响。
- **准备失败不影响队列**：`git bundle create` 失败、bundles 目录不可写等
  情况只登记 `BUNDLE_FAILED`，worker 照常落 `FAILED` 结论并继续下一项；
  下载该尝试时返回 **HTTP 503** 并在 `detail` 中说明准备失败原因。
- **状态码**：`200` 流式下载；`404` 该尝试无复现包记录（非失败尝试或功能
  关闭期间产生）；`410` 已淘汰；`503` 准备失败或文件缺失。
- 启动时 `cleanup_orphan_files()` 清理无 `READY` 元数据引用的残留文件；
  旧版 SQLite 启动时幂等迁移（新增 `bundles` 表与 `runs.bundle_status` 列）。

## 2. 启动

### Docker Compose（推荐）

```bash
docker compose up --build
# 打开 http://localhost:8000/docs
```

容器入口 `scripts/entrypoint.sh` 会在数据卷为空时自动初始化样例仓库；
中心 bare 仓库、SQLite、worktrees 均在命名卷 `mq-data`（容器内 `/data`）。

### 本地直接运行

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
MQ_DATA_DIR=./data python scripts/init_sample_repo.py   # 首次
MQ_DATA_DIR=./data uvicorn app.main:app --reload
```

## 3. API（均在 /docs 可交互调用）

| 方法/路径 | 说明 |
| --- | --- |
| `POST /queue` `{"branch":"feature-good"}` | 分支入队，返回登记的提交号 |
| `GET /queue?status=PENDING` | 队列列表，可按状态过滤 |
| `GET /queue/{id}` | 单项详情 + 每次 run（含 OBSOLETE 记录、测试输出、`bundle_status`） |
| `GET /queue/attempts/{run_id}/bundle` | 按尝试号下载离线复现包（200/404/410/503） |
| `POST /queue/{id}/cancel` | 取消排队中的项 |
| `GET /repo/main` / `GET /repo/branches` | 主干提交号 / 分支列表 |
| `POST /repo/advance-main` | **演示用**：向 main 追加一个提交，模拟测试期间外部合入 |
| `GET /health` | 健康检查 |

### 样例仓库的四个分支

- `feature-good`：干净合并、测试通过；
- `feature-conflict`：与 main 改同一行（README 标题），必然冲突；
- `feature-broken`：干净合并但自带一个失败测试；
- `feature-slow`：测试睡眠 8 秒，留出"测试期间推进主干"的操作窗口。

### 手工复现"测试中主干推进 → 作废重做"

```bash
curl -X POST localhost:8000/queue -H 'Content-Type: application/json' \
  -d '{"branch":"feature-slow"}'
# 看到状态进入 TESTING 后立刻：
curl -X POST localhost:8000/repo/advance-main -H 'Content-Type: application/json' \
  -d '{"filename":"mainlog.md","content_line":"landed during tests"}'
# 随后 GET /queue/{id}：第一个 run=OBSOLETE，项自动重试，第二个 run=MERGED
```

## 4. 实测结果（本仓库开发环境实际运行）

环境无 Docker 守护进程，使用本机 Python 3.11 + uvicorn 跑同一套代码
（Dockerfile/compose 仅做静态校验）。除原有合并队列场景外，本次针对离线
复现包做了完整端到端自测（数据目录 `/tmp/mq-e2e`，8 个用例的单元测试全过）：

1. **正常合并**：`feature-good` 入队 → 合成提交测试通过 → CAS 推进 main，
   状态 `MERGED`。
2. **冲突/失败后队列继续**：`feature-conflict`（CONFLICT）、
   `feature-broken`（FAILED，原因含 `AssertionError: 1 != 2` 完整测试输出）
   正确落终态，后续排队项照常处理，坏项不阻塞队列。
3. **测试中主干推进（核心场景）**：`feature-slow` 测试进行中调用
   `advance-main`，第一次 run 记 `OBSOLETE`，项回 PENDING 后以新基底重做，
   第二次 run `MERGED`，外部提交保留在最终主干历史中。
4. **复现包保留与淘汰**：连续 4 次失败后，磁盘与 `bundles` 表只保留最近
   3 个 `READY` 包，最旧 run 的元数据置 `GONE`、物理文件删除；再请求返回
   **410**，而该 run 的失败原因与测试输出仍可通过 `GET /queue/{id}` 查询；
   未知 run 返回 **404**。
5. **清理/GC/重启后仍可下载**：下载的 bundle 在空仓库 `git clone` 后
   `git switch --detach <result_sha>` 成功离线检出合成提交（`OFFLINE_CHECKOUT_OK`），
   重跑 `run_tests.sh` 复现同一失败；随后删除源分支、`git reflog expire` +
   `git gc --prune=now`、并重启服务，已保留的包仍返回 200 且可再次离线克隆。
6. **下载途中淘汰（并发）**：用 8MB 大 bundle + 慢速读取客户端（每 64KB
   sleep 50ms），在下载进行中入队 3 个新失败把该包顶出保留窗口；慢客户端
   仍收到完整 8,393,364 字节，sha256 与淘汰前基准完全一致；淘汰后新请求
   返回 410，队列 8 个项全部正常处理，临时硬链接无残留。
7. **准备失败隔离**：把 `bundles/` 置为只读后连续入队两个失败项，两项仍
   正常落 `FAILED` 且队列继续；bundle 记录为 `FAILED`，下载返回 **503** 且
   `detail` 含 `PermissionError ... Permission denied`；恢复权限并重启后，
   新失败的 bundle 正常生成、淘汰照常工作。
8. **功能开关**：`MQ_BUNDLES_ENABLED=false` 重启后新失败不再生成包
   （`bundle_status=null`、下载 404、日志记录“功能关闭”），此前已生成的
   包仍可下载。
9. **持久化迁移**：手工构造旧版 SQLite（无 `bundles` 表、runs 无
   `bundle_status` 列），启动后幂等迁移成功，旧数据可读，孤儿清理正常。
10. **单元测试**：`tests/` 共 8 个用例全部通过（原 3 个 worker 用例无回归，
    新增 5 个覆盖淘汰保留、404/410/503、硬链接在途保护、准备失败隔离、
    孤儿清理、worker 接线）。

## 5. 未完成项 / 已知限制

- 本机没有 Docker 守护进程，**未实际执行 `docker compose build/up`**，
  仅校验了 compose YAML、Dockerfile 与入口脚本语法（已加入
  `MQ_BUNDLES_ENABLED` / `MQ_BUNDLE_KEEP` 环境变量，bundle 存于命名卷
  `/data/bundles`）；首次在有 Docker 的环境运行时需要验证一次镜像构建。
- 单 worker 线程 + SQLite 进程内锁，只支持单实例部署；多副本需要把
  取队首改为数据库行锁/租约（当前 `take_next_pending` 的原子性仅在
  单进程内成立）。bundle 的淘汰与在途硬链接保护同样基于单进程/单卷假设，
  跨主机部署需换成对象存储 + 预签名下载。
- 没有鉴权/认证，API 与演示用 `advance-main` 均无访问控制，定位为本地/内网演示。
- 冲突只做检测与记录，不提供在线解决冲突、重建入队（re-queue）按钮；
  失败/冲突项需要人工修好分支后以新分支或重新入队方式再验证。
- 复现包只为**测试失败（FAILED）且基底未变**的终态尝试生成；合并冲突、
  作废（OBSOLETE）尝试不产生 bundle（这些场景可直接由仓库现状/重试复现）。
- 入队冻结的是分支 HEAD 提交号；分支被删除时该项直接判 FAILED，
  分支在入队后新增的提交不会被自动追踪。
- 测试命令约定为 `run_tests.sh` / pytest / unittest 三种，未做任意
  CI 配置解析；测试超时由 `MQ_TEST_TIMEOUT` 控制（默认 120s）。
- 无指标/监控面板，队列可观测性仅靠 SQLite 与 `/queue` 接口。
