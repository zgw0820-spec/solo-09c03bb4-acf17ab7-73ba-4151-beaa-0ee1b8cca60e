# 交付说明（做成了什么 / 测到了什么 / 还没做什么）

日期：2026-12-04。交付物位于 `/workspace`，是一个可直接 `docker compose up` 的
FastAPI 单节点镜像缓存服务。

## 1. 需求逐条对照（做成了什么）

| 需求 | 实现位置 | 状态 |
|---|---|---|
| FastAPI 单节点镜像缓存 API | `app/main.py`、`app/api.py` | 已完成 |
| 内置本地镜像源 | `app/registry.py`（进程内 OCI Distribution v2 只读端点 `/v2/...`）、`app/seed.py`（启动时生成 6 个带真实 tar+gzip 层的 OCI 镜像） | 已完成 |
| 按 OCI 摘要校验、复用实际层文件 | `app/oci.py`（sha256 摘要）、`app/store.py`（`blobs/sha256/<hex>` 内容寻址，一摘要一文件）、`app/puller.py`（流式哈希+尺寸校验，已存在摘要直接复用并记入 `reused_layers`） | 已完成并实测 |
| 同一时间只拉一个镜像 | `app/puller.py` 的 `active_job_id` 同步预留；并发 `POST /pull` 返回 `409 PULL_IN_PROGRESS` 及活动 job id；后台 job + 轮询进度 | 已完成并实测 |
| 拉取期间用已缓存完整镜像模拟 Pod 启停 | `app/pods.py` + `/api/v1/pods`（create/stop/start/list/delete）；慢拉取进行中实测开 Pod、停/启 Pod 均成功 | 已完成并实测 |
| 层文件与下载暂存共用字节限额 | `CacheStore.used_bytes = committed_layer_bytes + staging_bytes`，配额 `CACHE_QUOTA_BYTES`；下载前按 manifest 声明尺寸做配额/清退规划 | 已完成并实测（观测到 staging=65536 计入） |
| 只清退无 Pod 使用的镜像 | `prepare_space()`：候选排除 `PodManager.pinned_keys()`（任何现存 Pod 记录，含 stopped，都 pin）；LRU（`last_used_at`）贪心 | 已完成并实测 |
| 保留其他缓存镜像与本次拉取仍要用的共享层 | 删除层前做引用计数：剩余镜像记录仍引用、或属于本次 pull 的 `required_digests` 的层一律不删 | 已完成并实测（base 共享层在 v2 被清退后仍被 keeper 的 v1 引用保留） |
| 空间仍不够就报错 | 清退完所有空闲镜像仍不足时抛 `InsufficientSpaceError`，job `failed / INSUFFICIENT_SPACE`，error 含 `quota/used/needed/shortfall/evicted`；HTTP 语义对应 507 | 已完成并实测（1 字节配额服务器） |
| 拉取失败清掉本次新下的层 | `PullManager._rollback`：删整个 `staging/<job>/`，并删除本次新提交且无记录引用的层；复用的旧层绝不删 | 已完成并实测（断传后 used=0、无 `.part`、坏层不存在） |
| 未下齐的镜像不能启动 Pod | 只有全部层校验通过并写入 ImageRecord 才是 available；`POST /pods` 对缺失镜像返回 `409 IMAGE_NOT_AVAILABLE` | 已完成并实测（失败镜像、被清退镜像均被拒） |
| 已清退空闲镜像不用找回 | 清退即删记录与独占层，不做恢复；文档说明需要时重新 pull | 按需求设计 |
| API 可查当前可用镜像和占用 | `GET /api/v1/images`、`/usage`、`/layers`、`/pulls`、`/pods` | 已完成并实测 |
| Docker Compose 启动 | `Dockerfile`（python:3.11-slim + 单 uvicorn worker + healthcheck + `/data` 卷）、`docker-compose.yml`（8080:8000、4 MiB 配额、命名卷、健康检查） | 文件已交付并核对；**本沙箱无 Docker daemon，未实际执行 compose**（见第 4 节） |
| 演示共享层和断传的请求 | `scripts/demo.py`（四场景、37 项断言、打印等价 curl）、`scripts/demo.sh`、`docs/DEMO.md`（逐条可粘贴 curl） | 已完成并实测通过 |
| 交付前核对改动并自测、写明报告 | `scripts/selfcheck.sh`、`tests/`、本文件 | 已完成 |

### 演示夹具与配额的配套设计

`docker-compose.yml` 把配额设为 4 MiB，种子镜像尺寸（实际 OCI blob 字节，
由构建器计算）为：

- `demo-app:v1` = 787,062（base 524,651 + app-v1 262,411）
- `demo-app:v2` = 918,183（**同一个 base 524,651** + app-v2 393,532）
- `demo-extra:v1` = 918,205（两个独占层）
- `demo-big:v1` = 2,163,554（单层）
- `demo-slow:v1` = 1,049,089（限速演示）
- `demo-broken:v1` = 1,049,090（断传演示）

清退场景的确定性行为（4 MiB）：预热 v1（并建 keeper Pod pin 住）→ v2（复用
base）→ extra 后，已用 2,098,799 字节 / 5 个层文件；拉 big 时预估超出配额
约 7 万字节，LRU 最先选中无 Pod 的 `demo-app:v2`，删除其独占 app-v2 层
（释放 393,532）后即够；`demo-extra` 与被 Pod 占用的 `demo-app:v1` 不动，
与 v1 共享的 base 层因引用计数保留。最终占用 3,868,821 / 4,194,304（92.2%）。

## 2. 自测怎么跑、跑了什么

```bash
# 一键：编译 + 8 个进程内测试 + 真实 uvicorn 活体 HTTP 套件(含 demo)
PYTHON=/tmp/edgecache-venv/bin/python ./scripts/selfcheck.sh
# 目标环境（有依赖时）：
./scripts/selfcheck.sh
```

最终一次完整运行（日志 `/tmp/selfcheck-final2.log`，退出码 0）结果：

另外，按 README 原样执行 `./scripts/selfcheck.sh`（系统 `python3` 3.11 无依赖，
脚本自动通过 `~/.local/bin/uv` 创建 `/workspace/.venv` 并按
`requirements.txt` 安装 23 个包）也完整通过（日志 `/tmp/selfcheck-bootstrap.log`，
退出码 0），即交付的自测入口在干净解释器上可自举。

- `python -m compileall app scripts tests`：通过；
- `ruff check app scripts tests`：**All checks passed**；
- `tests/test_unit.py`（unittest，8 用例，约 5.4s）：**Ran 8 tests — OK**，覆盖：
  1. 确定性 tar+gzip 层的摘要/`diff_id`/可复现；
  2. 种子 v1/v2 共享同一个 base blob，且全部唯一 blob 计数正确；
  3. 配额核算含 staging；LRU 清退时 Pod pin 的镜像、共享层、本次 pull 所需摘要保留；
  4. 清退全部空闲镜像仍不足 → `InsufficientSpaceError`（shortfall>0，已清退不恢复）；
  5. store reset；
  6. PullManager 全流程（ASGI 传输）：v1→v2 复用 base、物理层恰好 3 个；
     慢拉取期间第二个 pull 抛 `PullInProgress`；故障拉取 `DOWNLOAD_INTERRUPTED`
     且回滚后无 `.part`/无坏层/占用回到之前；坏镜像不能建 Pod；干净重试成功；
  7. 1 字节配额下 big 拉取 job 失败码 `INSUFFICIENT_SPACE` 且不落任何字节；
  8. 4 MiB 下端到端清退精确为 `["demo-app:v2"]`，base 仅被 `demo-app:v1` 引用，
     keeper Pod 仍 running，被清退 v2 建 Pod 被拒。
- `tests/selftest.py`：自动在临时目录启动**真实 uvicorn 进程**（随机端口、
  独立 `DATA_DIR`、4 MiB 配额），用 httpx 打真实 socket，**54/54 项 HTTP 断言通过**，
  包括：
  - `/v2/_catalog`、manifest 的 `Docker-Content-Digest` 与 body 一致、
    blob 下载后 sha256 与 OCI 摘要一致、Content-Length 与描述符一致、HEAD；
  - 拉取/轮询/镜像列表/镜像详情（路径含冒号）/OpenAPI `/docs` 200；
  - 拉取前建 Pod → 409；v1 拉取成功；v2 的 `reused_layers` 恰为共享摘要；
    `/layers` 引用关系与物理文件数；
  - 限速慢拉取进行中：并发 pull → 409 且 `active_job_id` 匹配；pulls 列表活动位；
    新建 web-2、stop/start web-1 均 200；轮询等到 `staging_bytes>0` 且
    `used == committed + staging`；慢拉取成功；
  - 断传：真实 TCP 层面收到
    `peer closed connection without sending complete message body (received 16384 bytes, expected 1049090)`，
    job 失败码 `DOWNLOAD_INTERRUPTED`；随后 `usage.used_bytes==0`、磁盘无
    `*.part`、images 不含 broken、建 Pod 409；无故障重试成功并可建 Pod；
  - 清退场景全部上述断言；未知 job/image → 404。
- `scripts/demo.py` 作为子进程对同一服务器跑四场景：**37/37 演示断言通过**
  （用系统 `/usr/bin/python3` 经 `scripts/demo.sh` 也独立跑通一次，证明演示
  驱动仅依赖标准库）。
- 额外人工核验：
  - 用文档里的原始 `curl` + `sha256sum` 校验内置源层摘要：`DIGEST OK`；
  - **重启持久性**：杀掉 uvicorn 后用同一 `DATA_DIR` 重启，`demo-app:v1` 与
    `curl-web` Pod 记录仍在；再拉 v2 时 base 直接从磁盘复用
    （`reused=['sha256:9e03a490…']`），只下载 app-v2；
  - 1 字节配额活体服务器拉 big：job `failed/INSUFFICIENT_SPACE`，
    error 结构化字段齐全（`quota_bytes=1, needed_bytes=2163554, shortfall_bytes=2163553`），
    usage 始终为 0；
  - `scripts/seed_registry.py --registry-dir …` CLI 正常生成 6 镜像。

### 自测过程中发现并修复的问题（如实记录）

1. 初版 `puller.py` 漏导入 `Path`、调用了未实现的 `store.commit_layer`、
   健康路由因前缀挂到了 `/api/v1/health`——均在首次测试运行中暴露并修复。
2. 一个清退单测里的无效断言表达式和一个会往 CWD 写 blob 的辅助函数副作用，
   已修正。
3. 最后一次全量 selfcheck 曾出现 **1 个时序性失败**：selftest 在限速慢拉取
   启动后立刻采样 usage，而源端对首个 64KiB 块有 ~0.5s 限速 sleep，当时
   staging 还是 0 字节（产品行为正确，是测试采样竞态）。已改为轮询等待
   `staging_bytes>0` 并新增 `used == committed + staging` 不变量；修复后
   最终运行 54/54 全绿，演示中也稳定观测到 `staging=65536`。
4. 用 ruff 做静态检查并清理了未用导入/导入排序/类型注解等 24 处风格项，
   剩余 3 处 `ASYNC230`（流式代码中有意的 64KiB 缓冲文件写）已加
   `noqa` 说明；最终 ruff 全过。

## 3. 交付文件清单

```
Dockerfile                 容器镜像（单 worker uvicorn、healthcheck、/data 卷）
docker-compose.yml         Compose：8080:8000、4MiB 配额、命名卷、健康检查
requirements.txt           锁定实测版本 fastapi 0.165.1 / uvicorn 0.55.0 / httpx 0.29.0
.dockerignore .gitignore
README.md                  总览、快速开始、API、配置、语义约定、自测
docs/DEMO.md               逐条 curl：共享层、并发锁、Pod 启停、断传、清退、空间不足
docs/DELIVERY.md           本文件
app/                       config/errors/oci/seed/registry/store/pods/puller/api/main
scripts/seed_registry.py   独立种子 CLI
scripts/demo.py demo.sh    四场景可运行演示（含断言）
scripts/selfcheck.sh       一键自测入口
tests/test_unit.py         8 个进程内/ASGI 集成用例
tests/selftest.py          真实 uvicorn + 54 项 HTTP 断言 + 串跑 demo
```

## 4. 还没做 / 环境限制（不夸大）

- **没有在本沙箱执行 `docker compose up`**：环境中没有 docker/podman/containerd
  二进制、没有 `/var/run/docker.sock`、当前用户无 root/sudo（`docker` 命令
  不存在）。已做的替代验证：YAML 可解析、Compose 结构与 healthcheck 语法核对、
  Dockerfile 依赖版本就是本机 uv 从 PyPI 安装并跑通的同一组版本、应用以与
  CMD 相同的 `python -m uvicorn app.main:app` 方式在真实端口上完成全部测试。
  在装有 Docker Engine + Compose v2 的目标机器上，预期
  `docker compose up --build -d` 后 `./scripts/demo.sh` 即可复现全部结果；
  若构建期无网络，需先准备基础镜像与 pip 源。
- 拉取器目前只对接**内置本地源**（`REGISTRY_BASE_URL` 指向同进程 `/v2`）；
  没有实现外部 registry（Docker Hub/Harbor 等）的认证、TLS、重试、代理，
  也未对远程源做验证。OCI 客户端与摘要校验逻辑是通用的，但这属于后续工作。
- Pod 是**模拟记录**，不启动真实容器、不运行镜像内进程；没有对接 containerd/k8s。
- 服务无鉴权、无 TLS、无多租户；设计前提是可信边缘节点上的本地单节点服务。
- 单进程单节点；pull job 历史仅存内存（镜像记录、层文件、Pod 记录持久化，
  重启后缓存与 Pod 仍在，但历史 job 列表清空）。
- 配额是逻辑字节预算（按文件 `st_size`/声明尺寸核算），没有注入真实
  `ENOSPC` 磁盘写满；这与题目“字节限额”语义一致，但不等同于物理磁盘压力测试。
- 断传/限速是内置源的**演示钩子**（请求参数/头 `fault`、`throttle_bps`），
  不影响缓存与清退逻辑；故障注入时 uvicorn 日志会出现一段预期的
  `ConnectionResetError: demo fault…` 堆栈，这是断连演示的证据而非服务崩溃
  （服务器在全套测试后仍正常响应并干净关闭）。
- 改动目前在工作区未提交 git（按约定未自行 commit）；需要的话可按
  `feat: edge image cache API …` 提交。
