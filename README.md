# Edge Image Cache — 单节点 FastAPI 镜像缓存 API

边缘节点磁盘紧张时，运维仍要拉取新容器镜像。本项目用一个 FastAPI 进程提供：

- **内置本地 OCI 镜像源**（只读 OCI Distribution v2 端点 `/v2/...`，启动时生成 6 个
  带真实 tar+gzip 层的演示镜像）；
- **按 OCI 摘要（sha256）校验并复用实际层文件**：层按摘要内容寻址，同一摘要在
  所有镜像间只存一份物理文件；
- **全局同一时间只拉一个镜像**（第二个并发拉取立即 `409 PULL_IN_PROGRESS`，
  响应里带当前 job id）；拉取在后台 job 中进行，可轮询进度；
- **拉取期间可用已缓存的完整镜像模拟 Pod 启停**（`/api/v1/pods`）；
- **层文件与下载暂存共用一个字节限额**（`CACHE_QUOTA_BYTES`）；
- **配额不足时按 LRU 只清退没有 Pod 引用的镜像**；删除层前做引用计数，
  其他缓存镜像和本次拉取仍需要的共享层一律保留；清退后仍不够则
  job 失败并返回 `INSUFFICIENT_SPACE`；
- **拉取失败自动回滚**：删除本次新提交的层和整个 staging 目录；
  未下齐/失败的镜像状态不是 available，不能启动 Pod；已清退的空闲镜像不找回；
- **API 查询当前可用镜像版本、每层引用关系和字节占用**；
- **标签改指安全**：镜像记录按 manifest 摘要内容寻址（`repo@sha256:<hex>`），
  重拉改指标签只新增版本记录并原子切换 `tags.json` 指针，绝不覆盖旧版本；
  **Pod 在创建时绑定具体版本摘要，停启/服务重启都不换版**，详情可查绑定摘要；
  重拉期间仍可按标签用旧版建 Pod，新版完整落盘后新建 Pod 才走新版；断传或
  配额不足时标签指针与旧版本保持不变；旧版本在最后一个引用它的 Pod 删除前
  不可清退；
- **升级兼容**：旧数据卷里按 `repo:tag` 存储的镜像记录与无摘要字段的 Pod
  记录在启动时自动迁移/认领，旧 Pod 沿用升级前本机缓存的同标签清单；
- **Docker Compose 一键启动**，并附带可运行的演示脚本和逐条 curl 手册
  （`docs/DEMO.md`），覆盖**共享层复用**与**断传清理**。

> 本仓库在一个没有 Docker daemon 的沙箱中完成开发与自测：应用本身用真实
> uvicorn 进程 + HTTP 套件验证通过（见 `docs/DELIVERY.md`）。Compose 文件按
> 标准编写，目标环境装有 Docker Engine + Compose v2 即可直接启动。

## 快速开始（Docker Compose）

```bash
docker compose up --build -d
# 等待健康检查
curl -sS http://127.0.0.1:8080/health
# 一键演示（自动跑共享层 / 并发锁 / Pod 启停 / 断传 / 清退并断言）
./scripts/demo.sh
# 或查看逐条 curl： docs/DEMO.md
```

- 宿主机端口 **8080** → 容器 8000；数据卷 `edge-cache-data` 挂到 `/data`
  （内含 `registry/` 种子源与 `cache/` 缓存）。
- Compose 把配额设为 **4 MiB**，与内置演示镜像尺寸配套，清退场景结果确定。
- 想重置演示状态：`curl -X POST http://127.0.0.1:8080/api/v1/admin/reset`
  （Compose 中 `ENABLE_RESET=true`）。

## 本地直接运行（不用 Docker）

需要 Python 3.11+ 和依赖（`pip install -r requirements.txt`，或用 `uv`）：

```bash
export DATA_DIR=./.data
export CACHE_QUOTA_BYTES=4194304
export REGISTRY_BASE_URL=http://127.0.0.1:8000
python -m uvicorn app.main:app --host 127.0.0.1 --port 8000
# 另一个终端：
BASE_URL=http://127.0.0.1:8000 python3 scripts/demo.py
```

## 架构与数据流

```
                         同一个 FastAPI 进程
┌──────────────────────────────────────────────────────────────┐
│  缓存 API (/api/v1)            内置本地镜像源 (/v2, OCI v2)    │
│  images/pull -> PullManager    /v2/_catalog                  │
│  pulls/{id}  进度/结果          /v2/{repo}/manifests/{ref}    │
│  pods 启停/删除                 /v2/{repo}/blobs/{sha256:...}  │
│  usage / layers                （种子镜像 + 故障/限速钩子）    │
│  admin/reset                                                  │
└───────────────┬───────────────────────────────┬──────────────┘
                │ httpx 流式拉取（loopback HTTP）│
                ▼                                │ 读
┌──────────────────────────────────────────────────────────────┐
│ <DATA_DIR>/registry/   种子 OCI 布局: blobs/sha256 + manifests│
│ <DATA_DIR>/cache/                                            │
│   blobs/sha256/<hex>   已提交层（内容寻址，共享只存一份）      │
│   staging/<pull-id>/<hex>.part  下载暂存（与层共用配额）      │
│   images/<key>.json    每个 manifest 摘要一条版本记录          │
│   tags.json            repo:tag -> 版本记录键的可变指针        │
│   pods.json            模拟 Pod 记录（绑定版本摘要/pin）       │
└──────────────────────────────────────────────────────────────┘
```

一次拉取的生命周期：

1. `POST /api/v1/images/pull` 同步占用全局 pull 槽并创建 job（202）；
   已有活动 job 时返回 409。
2. 后台任务从内置源取 manifest（校验 `Docker-Content-Digest`）、config，
   得到完整层描述符（摘要 + 尺寸）。
3. 已存在且按摘要命名的层直接复用，记入 `reused_layers`。
4. 计算 `已用(层+staging) + 缺失层字节`；超配额则调用清退：
   - 候选 = 状态 available 且不被任何 Pod 记录引用的镜像，按
     `last_used_at` 升序（LRU）；
   - 逐个删除镜像记录，再删除**无任何剩余镜像记录引用、且不在本次拉取
     所需摘要集合中**的层文件（引用计数）；
   - 仍不足 → job 失败 `INSUFFICIENT_SPACE`（不开始下载）。
5. 缺失层流式写入 staging，边下载边算 sha256；完成后比对摘要与尺寸，
   通过才原子 `os.replace` 进 `blobs/`。
6. 全部层就绪后写**内容寻址的版本记录**（键为 `repo@<manifest-hex>`），
   再原子更新 `tags.json` 把 `repo:tag` 指向新版本；指针切换前任何按标签
   的解析都仍命中旧版本，切换后新建 Pod 才使用新版。同一 manifest 已在
   缓存时重拉零字节短路（job 标 `already_cached`），只校正标签指针。
7. 任一步失败：删 staging 目录 + 删除本次新提交且无记录引用的层，
   job `failed` 并带结构化错误码；标签指针与旧版本记录均不改动。

## API 一览

| 方法与路径 | 说明 |
|---|---|
| `GET /health` | 健康检查（含配额、活动 pull） |
| `GET /` | 服务入口/链接 |
| `GET /docs` | FastAPI 交互式 Swagger |
| `GET /api/v1/source` | 内置源信息与种子镜像清单 |
| `GET /api/v1/images` | 当前可用（完整）镜像版本列表（含层、大小、使用它的 Pod、`tag_current` 标记与 `tag_pointers` 指针表） |
| `GET /api/v1/images/{reference}` | 单个镜像版本详情，支持标签（`demo-app:v1`）、摘要（`demo-app@sha256:...`）与版本键（`demo-app@<hex>`） |
| `POST /api/v1/images/pull` | 发起拉取；body `{"image":"demo-app:v2"}`；可选 `fault`、`fault_after_bytes`、`throttle_bps`；job 返回 `version_key`、`already_cached`、`previous_manifest_digest` |
| `GET /api/v1/pulls` / `/api/v1/pulls/{id}` | 拉取 job 列表/进度与结果（`reused_layers`、`evictions`、`error`） |
| `GET /api/v1/usage` | 配额与占用：`quota_bytes/used_bytes/committed_layer_bytes/staging_bytes/free_bytes/utilization` |
| `GET /api/v1/layers` | 每个层文件的摘要、物理大小、`referenced_by` 镜像 |
| `POST /api/v1/pods` | 用已缓存镜像创建并启动 Pod：`{"image":"demo-app:v1","name":"web-1"}`；创建时把标签解析为具体版本并绑定其 manifest 摘要（返回 `image_key`/`manifest_digest`/`bound_image`） |
| `GET /api/v1/pods` / `/{id}` | Pod 列表/详情，详情含绑定版本摘要、该版本是否仍在缓存、标签指针是否已漂移 |
| `POST /api/v1/pods/{id}/stop` / `/start` | 模拟停止/启动；只按绑定版本键校验，绝不跟随标签漂移 |
| `DELETE /api/v1/pods/{id}` | 删除 Pod（释放版本 pin；最后一个引用者删除后旧版本才可被清退） |
| `POST /api/v1/admin/reset` | 清空缓存/Pod/job（演示与测试用，`ENABLE_RESET` 控制） |
| `POST /api/v1/admin/registry/retag` | 模拟上游镜像源改指标签：`{"repo":"demo-app","source_ref":"v2","target_tag":"v1"}`（同样受 `ENABLE_RESET` 控制） |
| `GET /v2/...` | 内置 OCI 只读源（catalog/tags/manifests/blobs，支持 HEAD） |

错误体统一为 `{"error":{"code":..., "message":...}}`：
`PULL_IN_PROGRESS`(409)、`IMAGE_NOT_AVAILABLE`(409)、`POD_ALREADY_EXISTS`(409)、
`POD_NOT_FOUND`(404)、`IMAGE_NOT_FOUND`(404)、`PULL_JOB_NOT_FOUND`(404)、
`RESET_DISABLED`(403)；job 级失败码：`INSUFFICIENT_SPACE`、`DOWNLOAD_INTERRUPTED`、
`DIGEST_MISMATCH`、`SOURCE_ERROR`、`MANIFEST_ERROR`。

### 拉取请求示例

```bash
# 普通拉取
curl -X POST localhost:8080/api/v1/images/pull \
  -H 'Content-Type: application/json' -d '{"image":"demo-app:v2"}'

# 断传演示（源端发 16 KiB 后断连）
curl -X POST localhost:8080/api/v1/images/pull -H 'Content-Type: application/json' \
  -d '{"image":"demo-broken:v1","fault":"abort-midstream","fault_after_bytes":16384}'

# 限速演示（字节/秒）
curl -X POST localhost:8080/api/v1/images/pull -H 'Content-Type: application/json' \
  -d '{"image":"demo-slow:v1","throttle_bps":131072}'
```

## 配置（环境变量）

| 变量 | 默认 | 说明 |
|---|---|---|
| `DATA_DIR` | `./data` | 数据根目录（Compose 中 `/data` + 命名卷） |
| `CACHE_QUOTA_BYTES` | `67108864`（64 MiB） | 层文件 + staging 共享字节限额；Compose 设 4 MiB |
| `PORT` | `8000` | 监听端口（同时用于推导默认 `REGISTRY_BASE_URL`） |
| `HOST` | `0.0.0.0` | 监听地址 |
| `REGISTRY_BASE_URL` | `http://127.0.0.1:$PORT` | 拉取器访问内置源的地址（容器内走 loopback） |
| `ENABLE_RESET` | `true` | 是否允许 `/api/v1/admin/reset` |
| `SEED_ON_STARTUP` | `true` | 种子缺失时自动生成内置镜像源 |

## 关键语义约定

1. **单拉取槽**：进程内一个 `active_job_id` 同步预留；不排队，并发请求直接 409。
   因此部署必须单 worker（Dockerfile CMD 即单 uvicorn 进程）。
2. **配额口径**：`used = blobs/sha256 下所有层文件字节 + staging 下所有字节`。
   manifest/config 元数据以 JSON 记录保存，不计入层配额。
3. **Pod 与版本 pin**：Pod 创建时把请求标签解析为一个具体版本，记录
   `image_key`（`repo@<manifest-hex>`）与 `manifest_digest`。之后无论
   运行/停止、标签改指还是进程重启，Pod 都只认绑定版本；只有
   `DELETE /pods/{id}` 才释放 pin。Pod 详情的 `bound_image` 给出绑定摘要、
   版本是否仍在缓存（`still_cached`）以及标签指针是否已漂移
   （`tag_pointer_current`）。
4. **标签改指与版本共存**：同一 `repo:tag` 的不同 manifest 各自独立存为
   版本记录，`tags.json` 只保存当前指针。重拉先落新版本再切指针；重拉
   进行中按标签建 Pod 仍解析到旧指针版本；同一 manifest 重拉走零字节
   短路。断传/摘要不符/配额不足导致 job 失败时，指针不切换、旧版本不变。
5. **清退算法**：候选为不被任何 Pod 绑定的版本记录，按 `last_used_at`
   LRU 贪心 + 层引用计数；本次拉取的全部所需摘要强制保留（即使属于被
   清退版本），所以“本次拉取仍要用的共享层”不会被删。被 Pod 绑定的旧
   版本永不是候选，最后一个引用 Pod 删除后才可清退。
6. **失败回滚边界**：只删“本次新下载并提交”的层；此前已存在的复用层绝不删。
   进程重启时启动清扫会清掉遗留 staging，并删除无版本记录引用的孤儿层 blob。
7. **镜像可用性**：只有 manifest/config/全部层摘要校验通过并写入版本记录的
   镜像才是 `available`；失败 job 不产生记录，Pod 接口拒绝其引用。
8. **旧数据卷升级**：键为 `repo:tag` 的旧版镜像记录在启动时重建为
   `repo@<manifest-hex>` 版本记录并生成 `tags.json`；无 `image_key` 的旧
   Pod 记录自动认领本机同标签缓存版本的摘要并回写，行为等同于升级前。
9. **清退后不找回**：被清退的空闲版本从列表消失；需要时重新 pull 即可
   （共享层若仍被其他版本引用则本来就在）。

## 自测

```bash
./scripts/selfcheck.sh
# 或指定已有虚拟环境：
PYTHON=/path/to/venv/bin/python ./scripts/selfcheck.sh
```

脚本在所选解释器缺少 fastapi/uvicorn/httpx 时，若 PATH（或 `~/.local/bin`）
上有 `uv`，会自动创建项目内 `.venv` 并安装 `requirements.txt`；否则提示先
`pip install -r requirements.txt`。

- `tests/test_unit.py`（14 个用例）：OCI 层确定性摘要、种子共享 base、
  配额/清退/引用计数/空间不足、PullManager 全流程（复用、断传回滚、Pod 守卫、
  4 MiB 下精确清退、1 字节配额 `INSUFFICIENT_SPACE`），标签改指/版本
  绑定/重启持久化/旧卷迁移/旧版本延后清退四个版本钉选场景，以及标签/版本键/
  摘要四种引用形式解析。
- `tests/selftest.py`：自动在临时目录启动真实 uvicorn（随机端口），跑
  79 项 HTTP 断言（含真实 socket 断传、409 锁竞争、Pod 并发操作、清退结果、
  标签改指全链路与**同卷进程重启**），最后运行 `scripts/demo.py` 的
  50 项演示断言。

最近一次自测结果与环境限制见 **[`docs/DELIVERY.md`](docs/DELIVERY.md)**。

## 目录结构

```
app/
  config.py      环境配置
  errors.py      领域错误与状态码
  oci.py         OCI 摘要/确定性 tar+gzip 层/manifest/引用解析
  seed.py        6 个演示镜像的种子构建（共享 base、尺寸调优）
  registry.py    内置 OCI Distribution v2 只读源 + 故障/限速钩子 + 改指
  store.py       内容寻址层库、版本记录/tags 指针、配额核算、LRU 清退
  pods.py        模拟 Pod 生命周期与不可变版本绑定（含旧卷认领）
  puller.py      拉取 job、全局槽、流式校验、版本化落盘/切指针、失败回滚
  api.py         /api/v1 路由与 Pydantic 模型
  main.py        create_app 工厂、lifespan、异常处理
scripts/
  seed_registry.py  单独生成种子源的 CLI
  demo.py           四场景端到端演示（stdlib，含断言）
  demo.sh           demo.py 包装
  selfcheck.sh      编译 + 单测 + 活体 HTTP 自测 + 演示
tests/
  test_unit.py      进程内单元/集成测试（unittest）
  selftest.py       真实 uvicorn 活体套件
docs/
  DEMO.md           逐条 curl 演示手册
  DELIVERY.md       交付说明：做成了什么/测到了什么/没做什么
Dockerfile
docker-compose.yml
requirements.txt
```

## 明确未做（边界）

- 没有对接**外部** registry（Docker Hub /  Harbor 等）的认证、重试与代理；
  拉取器默认只面向内置源，代码按 OCI HTTP 客户端编写，替换
  `REGISTRY_BASE_URL` 并扩展 manifest 解析即可接远程源（本交付未验证）。
- Pod 是**模拟记录**，不创建真实容器/不执行镜像；没有容器运行时集成。
- API 无鉴权/TLS/多用户；定位为可信边缘节点上的本地单节点服务。
- 单进程、单机磁盘；job 状态在内存（镜像与层持久化，重启后缓存仍在，
  但历史 job 列表清空；Pod 记录持久化）。
- 本沙箱无 Docker daemon，`docker compose up` 未在交付环境实际执行；
  Compose/Dockerfile 经过 YAML/语法与依赖版本核对，应用逻辑由原生 uvicorn
  全套测试覆盖。
