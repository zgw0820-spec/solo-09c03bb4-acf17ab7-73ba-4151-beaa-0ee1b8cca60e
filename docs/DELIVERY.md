# 交付说明（做成了什么 / 测到了什么 / 还没做什么）

日期：2026-12-04。交付物位于 `/workspace`，是一个可直接 `docker compose up`
的 FastAPI 单节点镜像缓存服务。本次迭代在既有“共享层 + 单拉取槽 + 配额清退 +
断传回滚”能力之上，修复了**标签改指后重拉覆盖节点旧清单、Pod 被动换版**的
路径，建立“镜像版本内容寻址 + Pod 不可变版本绑定”模型。

## 1. 修复的问题与需求逐条对照

### 1.1 原缺陷路径

旧实现里镜像记录以 `repo:tag` 为键、每标签只有一份记录文件，重拉同一标签
会直接覆盖记录；Pod 只存标签引用，服务重启后 `start` 按标签重新解析，于是：
标签改指 → 重拉覆盖旧清单 → 重启清掉旧版独有层 → 原 Pod 再启动用上新版。

### 1.2 新模型与需求对照

| 需求 | 实现位置 | 状态 |
|---|---|---|
| Pod 绑定创建时的清单，停启和服务重启都不换版 | `app/pods.py`：创建时解析标签为具体版本，持久化 `image_key=repo@<manifest-hex>` 与 `manifest_digest`；`start` 只按绑定键校验；`app/store.py` 版本记录内容寻址，重拉新增记录而非覆盖 | 已完成并实测 |
| 详情能查绑定的摘要 | `GET /api/v1/pods`、`/pods/{id}` 返回 `manifest_digest` 与 `bound_image`（版本键、摘要、`still_cached`、`tag_pointer_current`、指针版本） | 已完成并实测 |
| 旧数据卷 Pod 无摘要时沿用升级前本机缓存的同标签清单 | `PodManager._load` 认领逻辑 + `CacheStore._migrate_legacy_records`：旧 `repo:tag` 记录重建为版本键并生成 `tags.json`，旧 Pod 自动绑定同标签缓存版本并回写 `pods.json` | 已完成并实测（单测构造旧布局） |
| 旧版还有 Pod 在用时，重拉期间仍可按标签创建 Pod | 拉取全程不改 `tags.json` 指针，直到新版本完整落盘后才原子切换；慢拉取进行中建 Pod 实测仍绑旧摘要 | 已完成并实测 |
| 新版完整落盘后，新建 Pod 才用新版 | `PullManager._run`：先 `save_image(新版本)` 再 `set_tag_pointer`；同 manifest 重拉走零字节短路（`already_cached`） | 已完成并实测 |
| 断传或空间不够就继续用旧版 | 失败回滚只删本次 staging/新提交层；标签指针与旧版本记录完全不动；紧配额实测 `INSUFFICIENT_SPACE` 后旧 Pod 仍可启动 | 已完成并实测 |
| 各版本共用原字节限额，共享层只存一份 | 层仍按 sha256 内容寻址存 `blobs/`，`used=committed+staging` 口径不变；`/layers` 的 `referenced_by` 改为版本键，共享层物理文件仍只有一个 | 已完成并实测 |
| 旧版等最后一个引用 Pod 删除后才可清退 | `pinned_keys()` 汇总所有 Pod 的版本键；`prepare_space` 排除被 pin 版本；删 Pod 后旧版本才成为普通 LRU 候选 | 已完成并实测 |
| 可演示改指、停启、重启的 API 请求 | 新增 `POST /api/v1/admin/registry/retag`；`scripts/demo.py` Scenario E；`docs/DEMO.md` 第 7 节逐条 curl；`tests/selftest.py` 含真实进程重启 | 已完成并实测 |
| 保留可启动的 Docker Compose | `Dockerfile`/`docker-compose.yml` 结构不变（8080:8000、4 MiB 配额、命名卷、healthcheck），YAML 已解析校验 | 文件已交付；沙箱无 Docker daemon，未实跑（见第 4 节） |

### 1.3 磁盘布局变化

```
<DATA_DIR>/cache/
  blobs/sha256/<hex>            # 不变：内容寻址层，共享只一份
  staging/<pull-id>/*.part      # 不变：下载暂存，与层共用配额
  images/<repo__AT__hex>.json   # 每个 manifest 摘要一条版本记录（旧名 repo__tag.json 自动迁移）
  tags.json                     # 新增：repo:tag -> 版本键的原子持久化指针
  pods.json                     # 新增 image_key/manifest_digest 字段（旧记录自动补）
```

## 2. 自测怎么跑、跑了什么

```bash
PYTHON=/tmp/edgecache-venv/bin/python ./scripts/selfcheck.sh
# 干净解释器可按脚本逻辑用 uv 自举；本沙箱无 uv，用 venv+get-pip 建了同款环境
```

最终一次完整运行（日志 `/tmp/selfcheck-final.log`，退出码 0）：

- `python -m compileall app scripts tests`：通过；
- `ruff check app scripts tests`：**All checks passed**；
- `tests/test_unit.py`（unittest，**14 用例**，约 12s）：**Ran 14 tests — OK**。
  原 8 个用例已适配版本键模型，新增 `VersionPinningTests` 4 个用例与
  `OciReferenceTests` 2 个引用解析用例：
  1. 改指后两版本共存、重拉期间建 Pod 仍绑旧版、落盘后新 Pod 用新版、
     停启与**新建 store/PodManager 模拟重启**均不换版；
  2. 断传的改指重拉失败后标签指针/旧版本不变、无 staging 残留、旧 Pod 可启动；
  3. 紧配额下被 Pod pin 的旧版本不被清退、其独占层保留，删除最后一个 Pod 后
     pin 释放、旧版本成为普通 LRU 候选；
  4. 旧版 `repo:tag` 记录 + 无摘要 `pods.json` 的升级迁移与回写认领。
- `tests/selftest.py`：真实 uvicorn 进程 + 临时数据卷 + httpx 打 socket，
  **79/79 HTTP 断言通过**，新增覆盖：retag 后源端 manifest 摘要变化、慢重拉
  期间建 Pod 绑旧版、job 的 `previous_manifest_digest` 交接、`tag_current`
  唯一、stop/start 不漂移、同 manifest 短路、断传后指针不动、**杀掉进程用同一
  DATA_DIR 重启后绑定/版本/配额全部保持**，结束前还原种子标签。
- `scripts/demo.py`（Scenario A–E，**50/50 断言通过**）：新增 Scenario E
  完整演示改指 → 重拉 → 版本共存 → 旧 Pod 不漂移 → 新 Pod 跟新版 → 失败
  拉取不影响既有版本，每步打印等价 curl。
- 额外专项核验（独立脚本，19/19 通过）：
  - 3 MiB 紧配额 + 双 Pod 钉住新旧两版本时，改指到 2.06 MiB 大镜像的重拉
    必然 `INSUFFICIENT_SPACE`，标签仍解析旧版、两个 Pod 均可启动；
  - 共享 base 层物理一份、被两个版本键引用；删除最后旧版 Pod 后 pin 释放；
  - 版本键形式 `repo@<hex>`、`repo@sha256:<hex>`、裸摘要三种引用解析均可用
    （开发中发现裸 hex 形式曾 500，已修复并回归）。

### 自测过程中发现并修复的问题（如实记录）

1. 版本化重构后 `ImageRecord.layer_digests` 误用未定义变量 `layers`，清退
   路径触发 NameError——由既有清退单测立即暴露，已修为 `self.layers`。
2. `repo@<hex>` 版本键经 HTTP 详情接口查询时，摘要解析器只认
   `sha256:` 前缀而抛 ValueError（500）——已让 `split_image_reference`
   接受裸 hex，单测/活体回归通过。
3. 跨仓库摘要改指（把 `demo-big` 的 manifest 挂到 `demo-app` 的新标签）
   初版只在本仓库 digest 目录查找导致 404——`retag` 增加全源 digest 搜索。
4. 镜像详情接口的引用解析只认 `repo@sha256:` 前缀：裸版本键 `repo@<hex>`
   会 500、裸摘要 `sha256:<hex>` 会被误当成标签而 404——已让
   `split_image_reference` 同时接受裸 hex 版本键与裸摘要，并新增
   `OciReferenceTests` 两个用例锁定四种引用形式（标签/版本键/带前缀摘要/
   裸摘要）的解析与 store 解析行为。
5. 旧测试/演示中若干断言仍以 `repo:tag` 字符串比对 `referenced_by`，已
   统一改为版本键语义；selftest 缺 `json` 导入、演示脚本 ruff 未用变量等
   静态问题均已清理，最终 ruff 零告警。

## 3. 交付文件清单（相对基线的改动面）

```
app/oci.py        引用拆分支持 repo@digest/裸 hex；新增 version_key 等
app/store.py      版本记录（内容寻址键）、tags.json 指针、旧记录迁移、
                  按版本 pin 的 LRU 清退与孤儿层对账
app/pods.py       Pod 不可变版本绑定、bound 摘要、旧 Pod 认领、按版本 pin
app/puller.py     版本化拉取：同 manifest 短路、先落盘后切指针、
                  previous_manifest_digest/already_cached/version_key 字段
app/registry.py   RegistrySource.retag 改指（含跨仓库摘要）+ 原子拷贝
app/api.py        版本化 images/pods 输出、tag_pointers、admin retag 路由
app/main.py       路由装配传入 registry source
scripts/demo.py   Scenario E 改指/绑定/失败保护演示（50 断言）
tests/test_unit.py   12 用例（含 4 个版本钉选/迁移用例）
tests/selftest.py   79 HTTP 断言（含同卷重启）+ 种子标签还原助手
docs/DEMO.md      新增第 7 节改指 curl 手册
docs/DELIVERY.md  本文件
README.md         语义、API、布局、自测说明同步
Dockerfile/docker-compose.yml/requirements.txt  未改行为，保留可启动
```

## 4. 还没做 / 环境限制（不夸大）

- **没有在本沙箱执行 `docker compose up`**：环境无 docker/podman 二进制、
  无 `/var/run/docker.sock`、无 root。已做替代验证：Compose YAML 可解析、
  端口/卷/healthcheck 结构核对，应用以与 CMD 相同的
  `python -m uvicorn app.main:app` 在真实端口完成全部测试（含杀进程重启）。
- 拉取器仍只对接**内置本地源**；外部 registry 的认证/TLS/重试/代理未实现，
  retag 也是内置源的演示管理端点（真实环境对应上游 mirror 的标签变更事件）。
- Pod 是**模拟记录**，不启动真实容器、不运行镜像内进程；未接 containerd/k8s。
- 服务无鉴权/TLS/多租户；单进程单节点，pull job 历史仅存内存（镜像版本、
  层文件、标签指针、Pod 记录均持久化，重启后缓存与绑定仍在）。
- 配额是逻辑字节预算（文件 `st_size`/manifest 声明尺寸），未注入真实
  ENOSPC 物理写满；与题目“字节限额”语义一致。
- 迁移器假设旧布局中每个 `repo:tag` 至多一份记录（旧模型本就如此）；若手工
  构造同键多文件等异常布局，以能解析的记录为准并记日志，不做特殊合并。
- 改动目前在工作区未提交 git（按约定未自行 commit）；需要时可按
  `fix: pin pods to immutable image versions across tag re-points` 提交。
