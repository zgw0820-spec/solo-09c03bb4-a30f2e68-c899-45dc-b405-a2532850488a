# 巡检目标配置服务（免重启重读 ConfigMap）

备份巡检任务切换目标地址/超时时**不重启 Pod**：FastAPI 提供重读接口，
从同一个 Kubernetes ConfigMap 投射卷读取两份 JSON，校验通过后原子生效。

## 配置文件

两份 JSON 同处一个 ConfigMap、同一次投射到挂载根目录（默认
`/etc/inspection-config`）：

| 文件 | 内容 |
| --- | --- |
| `inspection-groups.json` | 各巡检组及其引用的目标 id 列表（`groups[].target_ids`） |
| `targets.json` | 目标 id -> 地址（`address`）与超时（`timeout_seconds`，秒，> 0） |

示例见 `manifests/configmap.yaml`。

## 一致性保证（对应需求逐条）

1. **同一次投射才一起生效**：挂载根下的 `..data` 是 kubelet 原子
   rename 的符号链接，服务先 `realpath(..data)` 定位当前真实版本目录，
   两份文件都只从该目录打开；同时校验根目录文件链接与 `..data` 指向
   同一版本，**两版文件混用直接拒绝**（卷换版并清理旧目录的瞬间不会
   读到跨版本组合）。
2. **两份文件都通过才生效**：JSON 解析、结构校验、超时取值、引用完整性
   （每个 `target_id` 都能在同一份投射的 targets 中找到）全部通过后，才在
   锁内一次性替换内存快照；任一步失败返回错误原因，**继续使用原配置**。
3. **并发重读防旧版覆盖**：锁内比较版本号（kubelet 的 `..时间戳` 目录名
   字典序即时间序），候选版本旧于现行版本时拒绝并返回 409；同版同内容
   重读为空操作。
4. **查询不等重读**：现行快照是不可变对象，`GET` 接口只做原子引用读取，
   不与重读争锁，重读进行中也立即返回现行版本号、地址与超时。

## API

| 方法/路径 | 说明 |
| --- | --- |
| `GET /health` | 进程存活检查，始终 200，附带 `status` 与当前版本（无配置时 `not_loaded`） |
| `GET /version` | 现行版本号、组/目标数量、内容哈希；无生效配置时 503 |
| `GET /groups` | 全部巡检组名称 |
| `GET /groups/{name}` | 按组返回**现行版本号**及各目标的地址、超时 |
| `POST /groups/batch` | 按序批量取多组任务：共享目标去重、按字节上限装箱、游标续取（见下） |
| `POST /admin/reload` | 重读投射卷并原子生效；失败返回 422（配置/挂载问题）或 409（旧版竞争），响应体含中文原因 |

交互式文档：服务启动后访问 `/docs`。

## 批量取组 `POST /groups/batch`

备份巡检调度器一次要准备多组任务，逐组查询会重复传输同一目标的地址和
超时。批量接口让调用方**按顺序提交组名单和每批成功响应的字节上限**，
服务端从一份生效快照取数，依次装入尽可能多的**完整组**。

### 请求

首批（建会话）：

```json
{
  "groups": ["db-inspection", "network-inspection", "cache-inspection"],
  "max_bytes": 400
}
```

续取（只带游标，沿用首批组名单）：

```json
{ "cursor": "上一批响应里的 next_cursor", "max_bytes": 10000 }
```

* `groups` 与 `cursor` 互斥：首批给 `groups`，续取只给 `cursor`；
  `max_bytes` 每批都要给，且为正整数。
* 字节按**实际发送的 UTF-8 JSON 正文**计算（紧凑分隔符、不转义非 ASCII）。

### 响应

```json
{
  "version": "..2026-11-27T00_00_14.300219000-Z",
  "groups": [
    {"group": "db-inspection", "target_ids": ["mysql-primary", "mysql-replica"]}
  ],
  "targets": {
    "mysql-primary": {"id": "mysql-primary", "address": "10.0.1.10:3306", "timeout_seconds": 3.0},
    "mysql-replica": {"id": "mysql-replica", "address": "10.0.1.11:3306", "timeout_seconds": 3.0}
  },
  "payload_bytes": 319,
  "body_bytes": 422,
  "next_cursor": "4a4194787c070a4fb57a8e46abffa2fe76b2",
  "done": false
}
```

* **保留逐组查询的响应格式**：`targets` 里每个目标仍是
  `{id, address, timeout_seconds}`；组内只给 `target_ids` 且**保留组内
  目标 ID 顺序**。
* **共享目标按 ID 只输出一份**地址/超时（顶层 `targets` 去重，按首次
  出现顺序排列），多组引用同一目标不再重复传输。
* `payload_bytes`：数据部分（version/groups/targets）的 UTF-8 字节数，
  装箱按它判定；`body_bytes`：整份响应正文的实际字节数（含信封字段），
  与线上响应 `Content-Length` 一致。
* 每批返回 `version`（取自当批快照）。还有剩余组时 `done=false` 并给
  `next_cursor`；取完后 `done=true`、`next_cursor=null`，会话随即销毁。

### 装箱与续取语义

1. **依次装完整组**：从首批名单的下一个待取组开始，能装几组装几组，
   绝不输出半组；装不下的组留给下一批。
2. **连第一组都装不下**：返回 `413 batch_oversize`，报出组名、该组所需
   字节数与当前上限，并附 `retry_cursor`；**调高 `max_bytes` 后用同一
   游标即可从原处续取**（会话起点不推进）。
3. **换卷冲突**：续取时若现行配置的**版本号或内容哈希**与首批快照不同，
   返回 `409 snapshot_changed`，提示丢弃游标从头取，避免混用两版数据。
4. **重读失败仍可续取**：坏投射导致 `/admin/reload` 失败时现行快照不变，
   版本号与哈希都没变，旧游标继续有效。
5. 未知/过期游标返回 `410 cursor_expired`（会话默认 TTL 1 小时）；
   首批名单里有不存在的组返回 `404 group_not_found`。

### 调用示例

```bash
# 首批：小上限分页
curl -s -X POST localhost:8000/groups/batch \
  -H 'Content-Type: application/json' \
  -d '{"groups":["db-inspection","network-inspection"],"max_bytes":400}'

# 续取（把 <cursor> 换成上一批的 next_cursor）
curl -s -X POST localhost:8000/groups/batch \
  -H 'Content-Type: application/json' \
  -d '{"cursor":"<cursor>","max_bytes":10000}'

# 一键演练：共享目标去重、超限重试、分页续取、换卷冲突、重读失败续取
./scripts/batch-demo.sh
```


## 用 Docker Compose 启动（单实例）

```bash
# 1) 先生成一份模拟投射卷
python3 scripts/kube_sim.py --root ./volumes/config init

# 2) 构建并启动
docker compose up -d --build
docker compose logs -f inspection-config

# 3) 调用示例
./scripts/api-examples.sh

# 4) 批量取组演练（共享目标去重 / 超限重试 / 换卷冲突）
./scripts/batch-demo.sh
```

> 容器内通过只读挂载 `./volumes/config` 读取模拟投射卷；批量接口是纯
> 应用层能力，无需额外端口或卷，compose 配置沿用上面的单服务定义即可。
> 若 `batch-demo.sh` 要打到容器，设置 `BASE_URL=http://localhost:8000`
> 并先用 `scripts/kube_sim.py` 在 `./volumes/config` 发布投射。

## 模拟 `..data` 链接切换（无需 Docker，可直接对本机进程演练）

`scripts/kube_sim.py` 按 kubelet 的真实方式管理投射卷：时间戳版本目录 +
相对符号链接 + 原子 rename 替换 `..data`：

```bash
# 一键端到端演练（自动起 uvicorn，跑完自动收尾）
PYTHON=$(which python3) ./scripts/e2e-demo.sh

# 或手动分步：
python3 scripts/kube_sim.py --root ./volumes/config init        # 发布 v1
curl -s -X POST localhost:8000/admin/reload                     # 首次加载
python3 scripts/kube_sim.py --root ./volumes/config publish v2  # 原子换版
curl -s -X POST localhost:8000/admin/reload                     # 免重启生效
python3 scripts/kube_sim.py --root ./volumes/config bad-swap    # 换入引用缺失版本
curl -s -X POST localhost:8000/admin/reload                     # 422 + 原因，旧配置保留
python3 scripts/kube_sim.py --root ./volumes/config prune       # 清理旧版本目录
python3 scripts/kube_sim.py --root ./volumes/config mixed-swap  # 制造两版文件混用
curl -s -X POST localhost:8000/admin/reload                     # 拒绝混用
python3 scripts/kube_sim.py --root ./volumes/config status
```

### API 调用示例

```bash
curl -s localhost:8000/health
curl -s localhost:8000/version
curl -s localhost:8000/groups/db-inspection | python3 -m json.tool
curl -s -X POST localhost:8000/admin/reload | python3 -m json.tool
```

按组查询响应示例：

```json
{
  "group": "db-inspection",
  "version": "..2026-11-27T00_00_14.300219000-Z",
  "targets": [
    {"id": "mysql-primary", "address": "10.0.1.10:3306", "timeout_seconds": 2.5},
    {"id": "mysql-replica",  "address": "10.0.1.11:3306", "timeout_seconds": 2.5}
  ]
}
```

## 部署到 Kubernetes

参考 `manifests/`：ConfigMap 以只读卷挂载到 `CONFIG_VOLUME_ROOT`。
更新 ConfigMap 后 kubelet 原子切换 `..data`（默认约 1 分钟内同步），
调用 `POST /admin/reload` 即可；也可设置 `CONFIG_WATCH_INTERVAL=2`
开启后台轮询自动重读。`livenessProbe` 用 `/health`，`readinessProbe`
用 `/version`（无生效配置时摘流但不重启）。

## 测试

```bash
pip install -r requirements.txt httpx pytest
python -m pytest          # 40 个用例：原子重读、引用完整性、混用拒绝、并发版本保护、
                          # 批量装箱/去重/字节计量/超限重试/游标续取/换卷冲突、API 状态码
```

## 设计边界

- **单实例**：现行版本与批量续取会话都保存在进程内存。多副本部署时每个
  Pod 各自持有快照和游标会话，续取请求需要回到建立会话的同一副本（前置
  粘性会话），或由外部存储承载游标；本项目不做跨副本协调。
- 版本新旧比较依赖 kubelet 时间戳目录名的字典序单调性；脱离 K8s 自行
  命名版本目录时需保持该约定。
- 未被任何巡检组引用的目标只产生 `warnings`，不阻止生效。
- 批量游标为不透明定宽串（36 位十六进制），服务端会话默认 TTL 1 小时，
  过期后需从头取；会话只存组名单、下一组下标与首批快照的版本/哈希，
  不缓存目标数据，续取始终读现行不可变快照。
