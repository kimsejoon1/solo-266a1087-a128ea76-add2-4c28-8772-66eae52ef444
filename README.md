# WAL Recovery Coverage Verifier & Commit Reconciliation

主库切换后，值班员用这个小服务做两件事：

1. **覆盖核查**：现有已核验基础备份 + 两处本地 WAL 归档，能把 PostgreSQL 沿
   目标时间线的分叉历史连续重放到哪个 LSN。
2. **提交对账**：把主库故障前已确认的订单（提交）按流水号登记进来，结合恢复
   轮次与重放进度，判定每笔提交是已纳入恢复、仍待重放，还是留在弃用分支上
   需交业务方补查。

## 提交对账（commit reconciliation）

主库故障后，部分已确认订单可能停在新主库不会重放的弃用分支（旁支、或祖先时间线
分叉点之后的提交）上。对账能力围绕**回执（receipt）—恢复轮次（round）—重放进度
（progress）**三类数据展开，结论随轮次和进度**实时推导**，不固化存储。

### 数据与判定规则

- **回执**：每笔已确认提交登记流水号、所在时间线、提交结束 LSN。同一流水号在
  同一位置补报只记一次（幂等，返回 `duplicate`）；同号但位置不同即冲突，整笔拒绝
  （HTTP 409），原回执保留。
- **恢复轮次**：开启时指定目标时间线与初始重放位置，并把当时目录中的分叉记录
  快照进轮次；之后即使 `/v1/reload` 重载目录，该轮次仍按开轮时的分叉记录判定。
  初始重放位置必须落在通往目标时间线的祖先路径上，否则拒绝开轮。
- **重放进度**：恢复程序按轮次上报（时间线 + LSN）。只接受**当前活动轮次**、
  位于目标分支上、且严格前移的进度；等点/回退（迟到上报）、不在目标分支、或上报
  到已停用轮次，一律拒绝（HTTP 409）。
- **结论推导**（针对当前活动轮次与当前进度）：
  - `business_review`（交业务方补查）：提交所在时间线不在目标祖先路径上
    （`side_branch` 旁支）；或在祖先时间线上、提交结束 LSN 到达/越过该时间线的
    分叉点（`ancestor_after_fork`，分叉点之后的字节属于已分叉分支）。
  - `recovered`（已纳入恢复）：提交在目标分支上保留，且重放位置沿目标路径已到达
    其提交结束点——目标时间线上看重放 LSN 是否到达提交结束 LSN；祖先时间线上则看重放
    是否已跨过分叉进入更深的时间线（或在同线已到达提交结束 LSN）。
  - `pending_replay`（仍待重放）：目标分支保留的提交，重放位置沿目标路径尚未到达
    其提交结束点（含开轮初始位置仍停在同一祖先时间线、还没走到该提交结束点的情形）。
- **改选目标**：开启新轮次即可；旧回执不重登，按新轮次的目标路径与进度重新判定；
  旧轮次停用，其进度上报被拒。
- **分页查询**：按结论可过滤，每页都注明所用 `round_id`、`progress_version` 与
  当前重放位置；查询可带 `progress_version`，进度推进后仍用旧版本号查询会被拒
  （HTTP 409，响应体给出新版本号/位置），即**进度上报成功后新查询必须用新进度**。
- **重启持久化**：回执、全部轮次（含分叉快照）与进度写入状态文件（原子替换），
  进程重启后原样恢复；结论基于持久化数据重新推导。

### 对账 API

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/v1/reconciliation/commits/register` | 分批登记提交（最多 1000 笔/批）；逐条返回 accepted/duplicate/conflict/invalid |
| GET  | `/v1/reconciliation/commits` | 按结论分页查询，带轮次与重放位置；`progress_version` 陈旧返回 409 |
| GET  | `/v1/reconciliation/commits/{serial}` | 单笔回执及其在当前轮次下的结论 |
| POST | `/v1/recovery-rounds` | 开启恢复轮次（目标时间线 + 初始重放位置，快照分叉记录） |
| GET  | `/v1/recovery-rounds` | 列出全部轮次及是否活动 |
| GET  | `/v1/recovery-rounds/active` | 当前活动轮次与最新进度 |
| POST | `/v1/recovery-rounds/{round_id}/progress` | 上报重放进度（仅前移、仅目标分支、仅活动轮次） |

状态文件默认在 `./state/reconcile-state.json`，可用 `STATE_DIR` / `STATE_FILE`
覆盖；Docker 部署使用独立的可写命名卷 `reconcile-state`（目录卷 `waldata` 只读）。

### 覆盖核查（原有能力）

FastAPI 接口接收目标时间线和目标 LSN，读取：

- 已核验基础备份的重放起点（`basebackups.json`，仅 `verified: true` 的可用）
- 时间线分叉记录（`timelines.json`，即各时间线的 parent / fork LSN）
- 两处本地 WAL 归档清单（`archive_a/manifest.json`、`archive_b/manifest.json`），
  清单注明每个文件的时间线、LSN 区间和 SHA-256

核查器从最合适的已核验基础备份出发，沿目标时间线的分叉链逐段走查：每一段都必须在
对应时间线上找到一份**实际 SHA-256 与清单相符**的归档文件（两处归档可混用，一处副本
损坏时自动换另一处）。返回所用基础备份、经核实的最远位置、按重放顺序排列的归档文件
（带来源归档与字节数）以及本次实际读取的归档字节数；够不到目标时标明断点和原因。

## 目录结构

```
app/
  pgwal.py         # LSN 解析/格式化、PostgreSQL 段名规则（任意合法段大小）
  catalog.py       # 目录加载：基础备份、分叉记录、两处归档清单（含清单校验）
  verifier.py      # 覆盖核查：备份选择 + 沿分叉历史的覆盖走查 + SHA-256 核验
  reconcile.py     # 对账核心：回执/轮次/进度、分叉快照、结论推导、JSON 持久化
  reconcile_api.py # 对账 HTTP 路由（登记、分页查询、轮次、进度上报）
  main.py          # FastAPI 入口（覆盖核查 + 对账路由 + 生命周期/状态加载）
scripts/
  gen_demo_data.py     # 生成演示数据集（跨 4 条时间线、双归档、含坏副本与缺段）
  demo.sh              # 覆盖核查 API 演示（5 个场景）
  demo_reconcile.sh    # 对账 API 演示（跨分叉分类 + 迟到上报 + 改选目标 + 分页）
tests/               # pytest 自测：覆盖核查 + 对账领域逻辑 + 对账 API + 重启持久化
Dockerfile, docker-compose.yml, requirements*.txt, pytest.ini
```

## 运行

### Docker Compose（推荐）

```bash
docker compose up --build -d   # init-data 生成演示数据后退出，api 监听 8080
./scripts/demo.sh              # 跑 5 个覆盖核查演示场景
./scripts/demo_reconcile.sh    # 跑对账演示（跨分叉分类、迟到上报、改选目标）
```

`init-data` 是一次性服务：把演示目录（cluster/basebackups/timelines + 两个归档）写入
命名卷 `waldata`。对账状态（回执、轮次、进度）写入独立可写命名卷
`reconcile-state`，容器重启不丢；`docker compose down -v` 才会连同卷一起清除。
接入真实数据时，删掉 `init-data` 服务，把生产数据目录 bind mount 到 `/data`
（只读），把可写状态目录挂到 `/state`：

```yaml
    environment:
      DATA_DIR: /data
      STATE_DIR: /state
    volumes:
      - /srv/pg-backup-catalog:/data:ro
      - /srv/pg-reconcile-state:/state
```

### 本地运行

```bash
pip install -r requirements-dev.txt
python3 -I scripts/gen_demo_data.py data
DATA_DIR=data STATE_DIR=state uvicorn app.main:app --port 8080
./scripts/demo.sh http://localhost:8080
./scripts/demo_reconcile.sh http://localhost:8080
```

## API

| 方法 | 路径 | 说明 |
|---|---|---|
| GET  | `/healthz` | 健康检查（目录或状态文件异常时报 degraded） |
| GET  | `/v1/catalog` | 已加载的基础备份、分叉记录、两个归档的概况 |
| POST | `/v1/reload` | 重新从磁盘加载目录（不影响已开轮次的分叉快照） |
| POST | `/v1/recovery-check` | 覆盖核查，body: `{"target_timeline": 3, "target_lsn": "0/B80000"}` |
| POST | `/v1/reconciliation/commits/register` | 分批登记提交回执（幂等去重、冲突拒绝） |
| GET  | `/v1/reconciliation/commits` | 按结论分页查询（带轮次/进度，陈旧进度版本 409） |
| GET  | `/v1/reconciliation/commits/{serial}` | 单笔回执的结论 |
| POST | `/v1/recovery-rounds` | 开启恢复轮次（目标时间线 + 初始重放位置） |
| GET  | `/v1/recovery-rounds` / `/active` | 轮次列表 / 当前活动轮次 |
| POST | `/v1/recovery-rounds/{id}/progress` | 按轮次上报重放进度 |

`/v1/recovery-check` 响应要点：

- `reachable`：能否连续覆盖到目标
- `base_backup`：实际选用的已核验基础备份及其重放起点
- `verified_position`：经核实的最远位置（时间线 + LSN）
- `segments[]`：按重放顺序排列的归档文件，各带 `archive`（来源）、`sha256`、`bytes`
- `archives_bytes_read` / `total_bytes_read`：本次实际从各归档读取的字节数
  （含校验失败副本的读取量）
- `skipped_copies[]`：被跳过的坏副本（`file_missing` / `sha256_mismatch`）
- `break_point`：够不到目标时的断点（时间线、LSN、原因代码、说明）

断点原因代码：`no_base_backup`（没有已核验备份的重放起点落在目标祖先路径上）、
`segment_not_found`（两处归档清单都没有覆盖该位置的段）、`no_valid_copy`
（清单有记录但所有实体副本缺失或 SHA-256 不符）、`timeline_history_incomplete`
（分叉记录断链，目标时间线未知时返回 HTTP 404）。

## 核查逻辑

1. **分叉路径**：由目标时间线沿 parent 链回溯到根时间线，得到每段祖先时间线的
   LSN 责任区间 `[起始, 分叉点)`，目标时间线的区间终点即目标 LSN。
2. **选备份**：在已核验（`verified`）备份中，选重放起点落在上述某区间内且最靠后
   的一个；分叉点之后产生的"兄弟分支"备份（对目标而言已分叉）会被排除。
3. **走查**：从备份重放起点开始，在当前时间线上找清单中 `lsn_start <= pos < lsn_end`
   的段文件；同名文件两处归档可能都有，逐个读盘算 SHA-256，与**各自清单**里的摘要
   比对，第一份相符的即采用（来源、字节数计入结果），都不符则尝试下一组候选文件。
   祖先时间线上位置推进不超过分叉 LSN（分叉点之后的字节属于已分叉分支），到达分叉
   点即切到子时间线，直到覆盖目标 LSN 或走查中断。

## 数据格式

`cluster.json`：`{"wal_segment_size": 1048576}`（须为 1MB–1GB 的 2 的幂，演示用 1MiB，
生产通常 16MiB）。

`basebackups.json`：`{"base_backups": [{"id", "timeline", "replay_start_lsn",
"verified", "taken_at", "note"}]}`

`timelines.json`：`{"timelines": [{"timeline", "parent", "fork_lsn", "reason"}]}`，
根时间线 `parent`/`fork_lsn` 为 null。

`archive_*/manifest.json`：`{"archive_id", "files": [{"name", "timeline",
"lsn_start", "lsn_end", "sha256", "size"}]}`。加载时会校验：段名须与时间线 +
起始 LSN 按 PostgreSQL 规则推算的一致（不符的条目忽略并记入 warnings），
`lsn_end > lsn_start`，SHA-256 为 64 位小写十六进制。分叉点的部分段（copied
partial segment）用其实际 LSN 区间表示，因此天然支持非段对齐的分叉点。

## 演示数据集场景

`scripts/gen_demo_data.py` 生成：时间线 1 →（0/500A00 处分叉）→ 时间线 2 →
（0/A00800 处分叉）→ 时间线 3；另有时间线 4 在 0/600000 处从时间线 1 分叉
（脑裂旁支，不归档其 WAL，专供对账演示旁支判定）；两个已核验备份（TLI1、TLI2）
+ 一个未核验备份（TLI3，须被忽略）；archive_a 中 TLI2 第 7 段为坏副本
（archive_b 有好副本）；TLI3 的 0/C00000 段两处都缺失。`scripts/demo.sh`
依次演示：跨分叉可达（混用两处归档 + 坏副本回退）、从更早备份跨分叉可达、
缺段断点、无可用备份、未知时间线 404。

`scripts/demo_reconcile.sh` 演示对账全流程：开轮（目标 TLI3，初始 TLI2 0/700100）、
登记 6 笔覆盖各分支情形的提交、同号同位置补报去重与同号异位冲突拒绝、按结论分页、
进度前移与迟到/回退/越界拒绝、陈旧 `progress_version` 查询 409、到达提交结束点后
转为 recovered、改选 TLI2 开新轮后旧回执按新轮次重判、旧轮进度被拒。

## 已实现

- LSN 解析/格式化与 PostgreSQL 段名推算（任意合法段大小，含 4GB xlog-id 进位）
- 目录加载与清单校验（段名一致性、LSN 区间、SHA-256 格式、至少两处归档）
- 分叉路径回溯（含断链/成环检测）、已核验备份选择（排除未核验与已分叉分支）
- 沿分叉历史的连续覆盖走查：逐段读盘算 SHA-256 与清单比对，两处归档混用，
  坏副本/缺失副本自动跳过并记录，部分段（非对齐分叉点）支持
- 结果：所用备份、经核实最远位置、按重放顺序的段清单（来源 + 字节）、
  本次实际读取字节数（分归档 + 合计）、断点与原因代码
- FastAPI 覆盖核查接口（核查 / 目录查看 / 重载 / 健康检查）、Docker Compose
  一键启动、演示数据生成器与 5 场景覆盖核查演示脚本
- 提交对账：分批登记回执（同号同位置幂等去重、同号异位冲突拒绝、逐条结果）
- 恢复轮次：开轮指定目标时间线与初始重放位置，快照当时的分叉记录，之后不受
  目录重载影响；改选目标即开新轮，旧轮停用
- 进度上报：仅接受活动轮次、目标分支上、严格前移的（时间线, LSN）；迟到等点、
  回退、越界、旧轮上报一律拒绝
- 结论实时推导：旁支 / 祖先分叉点之后 → 业务补查；目标分支到达提交结束点 →
  已恢复，否则待重放；改选目标后旧回执按新轮次重判
- 分页查询带轮次与重放位置，`progress_version` 乐观校验，进度推进后旧版本号
  查询 409
- 回执 / 轮次 / 进度 / 分叉快照 JSON 原子落盘，进程重启后恢复；对账 API 演示
  （跨分叉分类 + 迟到上报 + 改选目标 + 分页）

## 已验证

- `pytest`：53 项全部通过（Python 3.11，FastAPI TestClient）——
  覆盖核查原 19 项（跨分叉可达且重放顺序正确、坏副本回退、双副本皆坏、缺段断点、
  备份选择、零 WAL、未知时间线 404、非法 LSN 422）；新增对账领域 20 项与对账
  API 14 项（幂等去重、冲突拒绝、开轮校验、分叉快照隔离、进度前移/迟到/越界拒绝、
  旁支与分叉后判定、到达提交结束点才恢复、改选重判、分页与陈旧进度 409、
  应用重启状态持久化）
- 本地 uvicorn 实跑 `scripts/demo.sh` 5 个覆盖核查场景与
  `scripts/demo_reconcile.sh` 全流程，HTTP 状态码与结论均与预期一致
- 真实进程重启验证：杀掉 uvicorn 后用同一 `STATE_DIR` 重启，回执、两轮次、
  进度与分叉快照完整恢复，去重仍生效，结论按新轮次正确重判
- `docker-compose.yml` 通过 YAML 解析检查；全部 Python 文件通过编译检查

## 未完成 / 限制

- 本环境无 Docker，`docker compose up` 未实际跑过；Compose 配置经静态检查，
  容器内命令（uvicorn、数据生成）与本地已验证路径相同，状态卷挂载方式与本地
  `STATE_DIR` 一致
- 清单即信任锚：若两处清单本身写错摘要，核查会报 `no_valid_copy`，但不会尝试
  "哪份清单对"；不与 PostgreSQL 实例对时（不解析 WAL 记录内容、不校验页校验和），
  覆盖性结论以清单 + 文件摘要为准
- 对账的时间线/分叉同样以 `timelines.json` 为准，不直接解析 PostgreSQL
  `.history` 文件；提交位置由上报方负责，服务只做去重、冲突与分支判定
- 状态文件为单文件 JSON（写时临时文件 + 原子替换，进程内加锁），面向单实例
  内网运维场景，未做多副本并发写或水平扩容
- 未做认证/授权与限流，仅限内网运维使用；归档目录以只读挂载、状态目录可写为前提
- 走查按"最远覆盖优先"选候选段，不优化跨归档读取总量
