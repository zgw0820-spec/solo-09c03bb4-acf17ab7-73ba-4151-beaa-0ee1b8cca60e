# 演示请求手册（共享层 / 断传 / 锁 / 清退）

所有请求都打向 Compose 暴露的 `http://127.0.0.1:8080`。内置本地镜像源与缓存 API
在同一个 FastAPI 进程里，OCI 端点前缀为 `/v2`。

> 一键脚本（自动断言全部关键不变量）：
>
> ```bash
> docker compose up --build -d
> ./scripts/demo.sh            # 或: python3 scripts/demo.py
> ```
>
> 下面是可逐条粘贴的 `curl` 版本，便于人工观察。演示镜像的尺寸与
> `CACHE_QUOTA_BYTES=4194304`（4 MiB）是配套调过的，清退场景结果确定。

## 0. 健康检查与内置镜像源

```bash
curl -sS http://127.0.0.1:8080/health | python3 -m json.tool

# 内置 OCI registry 的目录、tag、manifest（响应头带 Docker-Content-Digest）
curl -sS http://127.0.0.1:8080/v2/_catalog | python3 -m json.tool
curl -sS http://127.0.0.1:8080/v2/demo-app/tags/list | python3 -m json.tool
curl -sS -D - http://127.0.0.1:8080/v2/demo-app/manifests/v1 -o /tmp/m1.json
python3 -m json.tool /tmp/m1.json

# 直接按 OCI 摘要拉层并校验 sha256（缓存拉取走的是同一条路径）
DIGEST=$(python3 -c "import json;print(json.load(open('/tmp/m1.json'))['layers'][0]['digest'])")
curl -sS http://127.0.0.1:8080/v2/demo-app/blobs/$DIGEST -o /tmp/layer.bin
echo "$DIGEST" | sed 's/sha256://' | tr -d '\n' | sha256sum
```

种子镜像：

| 引用 | 层构成（压缩后约） | 用途 |
|---|---|---|
| `demo-app:v1` | `base` 512 KiB + `app-v1` 256 KiB | 被 Pod 占用的基线镜像 |
| `demo-app:v2` | **同一个 `base`** + `app-v2` 384 KiB | 演示共享层复用 |
| `demo-extra:v1` | `extra-base` 640 KiB + `extra-app` 256 KiB | 空闲镜像，清退候选/保留对照 |
| `demo-big:v1` | 单条约 2.06 MiB | 触发配额清退 |
| `demo-slow:v1` | 1 MiB | 限速传输，演示单拉取锁期间的 Pod 操作 |
| `demo-broken:v1` | 1 MiB | 配合断传注入演示失败回滚 |

## 1. 初始占用与镜像列表

```bash
curl -sS http://127.0.0.1:8080/api/v1/usage | python3 -m json.tool
curl -sS http://127.0.0.1:8080/api/v1/images | python3 -m json.tool
```

## 2. 拉取 demo-app:v1，然后模拟 Pod 启动/停止

```bash
# 发起拉取（202 + job id，后台执行）
JOB=$(curl -sS -X POST http://127.0.0.1:8080/api/v1/images/pull \
  -H 'Content-Type: application/json' \
  -d '{"image":"demo-app:v1"}' \
  | python3 -c 'import sys,json;print(json.load(sys.stdin)["job"]["id"])')
echo "job=$JOB"

# 轮询直到 succeeded
curl -sS http://127.0.0.1:8080/api/v1/pulls/$JOB | python3 -m json.tool

# 用完整缓存镜像启动 Pod（未拉齐的镜像会返回 409 IMAGE_NOT_AVAILABLE）
curl -sS -X POST http://127.0.0.1:8080/api/v1/pods \
  -H 'Content-Type: application/json' \
  -d '{"name":"web-1","image":"demo-app:v1"}' | python3 -m json.tool

curl -sS -X POST http://127.0.0.1:8080/api/v1/pods/web-1/stop | python3 -m json.tool
curl -sS -X POST http://127.0.0.1:8080/api/v1/pods/web-1/start | python3 -m json.tool
curl -sS http://127.0.0.1:8080/api/v1/pods | python3 -m json.tool
```

## 3. 共享层：拉 v2，base 层按摘要复用、只落一份实际文件

```bash
JOB2=$(curl -sS -X POST http://127.0.0.1:8080/api/v1/images/pull \
  -H 'Content-Type: application/json' \
  -d '{"image":"demo-app:v2"}' \
  | python3 -c 'import sys,json;print(json.load(sys.stdin)["job"]["id"])')
curl -sS http://127.0.0.1:8080/api/v1/pulls/$JOB2 | python3 -m json.tool
# 关注: reused_layers 里是 v1/v2 共同的 base 摘要；new_layers 只有 app-v2

# 每层物理文件 + 被哪些镜像引用（base 的 referenced_by 同时含 v1、v2）
curl -sS http://127.0.0.1:8080/api/v1/layers | python3 -m json.tool
curl -sS http://127.0.0.1:8080/api/v1/usage | python3 -m json.tool
# layer_file_count == 3（base/app-v1/app-v2），base 只占一份字节
```

## 4. 同一时间只拉一个镜像；拉取期间操作已缓存镜像的 Pod

```bash
# 启动一个限速慢拉取（128 KiB/s，约 8 秒）
SLOW=$(curl -sS -X POST http://127.0.0.1:8080/api/v1/images/pull \
  -H 'Content-Type: application/json' \
  -d '{"image":"demo-slow:v1","throttle_bps":131072}' \
  | python3 -c 'import sys,json;print(json.load(sys.stdin)["job"]["id"])')

# 立刻再拉一个 -> 409 PULL_IN_PROGRESS，错误里带当前 active_job_id
curl -sS -i -X POST http://127.0.0.1:8080/api/v1/images/pull \
  -H 'Content-Type: application/json' \
  -d '{"image":"demo-app:v1"}'

# 慢拉取期间，对已缓存的 v1 再开一个 Pod、停/启 web-1，均应成功
curl -sS -X POST http://127.0.0.1:8080/api/v1/pods \
  -H 'Content-Type: application/json' \
  -d '{"name":"race-web","image":"demo-app:v1"}'
curl -sS -X POST http://127.0.0.1:8080/api/v1/pods/web-1/stop
curl -sS -X POST http://127.0.0.1:8080/api/v1/pods/web-1/start

# 观察进度（bytes_downloaded 增长；staging 字节计入限额）
curl -sS http://127.0.0.1:8080/api/v1/pulls/$SLOW | python3 -m json.tool
curl -sS http://127.0.0.1:8080/api/v1/usage | python3 -m json.tool
```

## 5. 断传：注入中途断连，失败后本次新层全部清理

```bash
# 清场，保证计数为 0（演示/测试辅助端点，Compose 已开启 ENABLE_RESET）
curl -sS -X POST http://127.0.0.1:8080/api/v1/admin/reset >/dev/null

# fault=abort-midstream：源端在发出 16384 字节后断开（Content-Length 声明 1 MiB）
BAD=$(curl -sS -X POST http://127.0.0.1:8080/api/v1/images/pull \
  -H 'Content-Type: application/json' \
  -d '{"image":"demo-broken:v1","fault":"abort-midstream","fault_after_bytes":16384}' \
  | python3 -c 'import sys,json;print(json.load(sys.stdin)["job"]["id"])')
curl -sS http://127.0.0.1:8080/api/v1/pulls/$BAD | python3 -m json.tool
# status=failed；error.code=DOWNLOAD_INTERRUPTED（或 DIGEST_MISMATCH），
# message 类似: peer closed connection without sending complete message body
#              (received 16384 bytes, expected 1049090)

# 失败后：占用归零、没有 .part 残留、镜像不可用、不能起 Pod
curl -sS http://127.0.0.1:8080/api/v1/usage | python3 -m json.tool
find data/cache/staging -name '*.part' 2>/dev/null   # 容器内: docker compose exec edge-image-cache find /data/cache/staging -name '*.part'
curl -sS http://127.0.0.1:8080/api/v1/images | python3 -m json.tool
curl -sS -i -X POST http://127.0.0.1:8080/api/v1/pods \
  -H 'Content-Type: application/json' \
  -d '{"image":"demo-broken:v1"}'                 # -> 409 IMAGE_NOT_AVAILABLE

# 去掉故障参数重试同一镜像 -> 成功（源镜像本身完好）
OK=$(curl -sS -X POST http://127.0.0.1:8080/api/v1/images/pull \
  -H 'Content-Type: application/json' -d '{"image":"demo-broken:v1"}' \
  | python3 -c 'import sys,json;print(json.load(sys.stdin)["job"]["id"])')
curl -sS http://127.0.0.1:8080/api/v1/pulls/$OK | python3 -m json.tool
```

也可以直接对内置源做断传实验（绕过缓存 API）：

```bash
BD=$(python3 -c "import json;print(json.load(open('/tmp/m1.json'))['layers'][0]['digest'])" 2>/dev/null)
# 取 demo-broken 的层摘要
curl -sS http://127.0.0.1:8080/v2/demo-broken/manifests/v1 | python3 -m json.tool
```

## 6. 配额不足时的清退：只清无 Pod 的镜像，共享层保留

```bash
curl -sS -X POST http://127.0.0.1:8080/api/v1/admin/reset >/dev/null

curl -sS -X POST http://127.0.0.1:8080/api/v1/images/pull -H 'Content-Type: application/json' \
  -d '{"image":"demo-app:v1"}' | python3 -m json.tool   # 等 job succeeded（自行轮询）
curl -sS -X POST http://127.0.0.1:8080/api/v1/pods -H 'Content-Type: application/json' \
  -d '{"name":"keeper","image":"demo-app:v1"}' >/dev/null   # v1 被 Pod 钉住
curl -sS -X POST http://127.0.0.1:8080/api/v1/images/pull -H 'Content-Type: application/json' \
  -d '{"image":"demo-app:v2"}' >/dev/null
curl -sS -X POST http://127.0.0.1:8080/api/v1/images/pull -H 'Content-Type: application/json' \
  -d '{"image":"demo-extra:v1"}' >/dev/null
# （上面三个 pull 都是异步的，请用 /api/v1/pulls/<id> 等各自 succeeded）

# 拉 2.06 MiB 的 demo-big：4 MiB 配额放不下，触发 LRU 清退
BIG=$(curl -sS -X POST http://127.0.0.1:8080/api/v1/images/pull \
  -H 'Content-Type: application/json' \
  -d '{"image":"demo-big:v1"}' \
  | python3 -c 'import sys,json;print(json.load(sys.stdin)["job"]["id"])')
curl -sS http://127.0.0.1:8080/api/v1/pulls/$BIG | python3 -m json.tool
# 预期 evictions 恰好是 [{"reference":"demo-app:v2", "freed_bytes":393532, ...}]
# 原因: v2 是最久未用且无 Pod 的镜像；其独占 app-v2 层被删，
#       与 keeper(v1) 共享的 base 层因引用计数保留。

curl -sS http://127.0.0.1:8080/api/v1/images | python3 -m json.tool
# 剩下: demo-app:v1（keeper 运行中）、demo-extra:v1、demo-big:v1
curl -sS http://127.0.0.1:8080/api/v1/layers | python3 -m json.tool
curl -sS http://127.0.0.1:8080/api/v1/usage | python3 -m json.tool  # used <= 4194304
curl -sS http://127.0.0.1:8080/api/v1/pods/keeper | python3 -m json.tool

# 被清退的 v2 不能再启动 Pod（空闲镜像不找回，需要时重新拉取即可）
curl -sS -i -X POST http://127.0.0.1:8080/api/v1/pods \
  -H 'Content-Type: application/json' -d '{"image":"demo-app:v2"}'
```

### 空间仍不够

把 `CACHE_QUOTA_BYTES` 调到极小（例如 `1`）再启动，拉任意镜像时清退完所有
无 Pod 镜像仍放不下，job 会以 `failed / INSUFFICIENT_SPACE` 结束，错误体含
`quota_bytes / used_bytes / needed_bytes / shortfall_bytes / evicted`。
`tests/test_unit.py::test_insufficient_space_job_fails_with_code` 覆盖该路径。
