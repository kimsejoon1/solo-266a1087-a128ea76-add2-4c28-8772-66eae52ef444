# WAL Recovery Coverage Verifier

主库切换后，值班员用这个小服务核查：**现有已核验基础备份 + 两处本地 WAL 归档，能把
PostgreSQL 沿目标时间线的分叉历史连续重放到哪个 LSN。**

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
  pgwal.py       # LSN 解析/格式化、PostgreSQL 段名规则（任意合法段大小）
  catalog.py     # 目录加载：基础备份、分叉记录、两处归档清单（含清单校验）
  verifier.py    # 核心：备份选择 + 沿分叉历史的覆盖走查 + SHA-256 核验
  main.py        # FastAPI 接口
scripts/
  gen_demo_data.py  # 生成演示数据集（跨 3 条时间线、双归档、含坏副本与缺段）
  demo.sh           # API 演示（5 个场景）
tests/           # pytest 自测：跨分叉、坏副本、缺段、备份选择、API
Dockerfile, docker-compose.yml, requirements*.txt, pytest.ini
```

## 运行

### Docker Compose（推荐）

```bash
docker compose up --build -d   # init-data 生成演示数据后退出，api 监听 8080
./scripts/demo.sh              # 跑 5 个演示场景
```

`init-data` 是一次性服务：把演示目录（cluster/basebackups/timelines + 两个归档）写入
命名卷 `waldata`。接入真实数据时，删掉 `init-data` 服务，把生产数据目录 bind mount
到 `/data` 即可：

```yaml
    volumes:
      - /srv/pg-backup-catalog:/data:ro
```

### 本地运行

```bash
pip install -r requirements-dev.txt
python3 -I scripts/gen_demo_data.py data
DATA_DIR=data uvicorn app.main:app --port 8080
./scripts/demo.sh http://localhost:8080
```

## API

| 方法 | 路径 | 说明 |
|---|---|---|
| GET  | `/healthz` | 健康检查（目录未加载时报 degraded） |
| GET  | `/v1/catalog` | 已加载的基础备份、分叉记录、两个归档的概况 |
| POST | `/v1/reload` | 重新从磁盘加载目录（归档更新后调用） |
| POST | `/v1/recovery-check` | 主核查接口，body: `{"target_timeline": 3, "target_lsn": "0/B80000"}` |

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
（0/A00800 处分叉）→ 时间线 3；两个已核验备份（TLI1、TLI2）+ 一个未核验备份
（TLI3，须被忽略）；archive_a 中 TLI2 第 7 段为坏副本（archive_b 有好副本）；
TLI3 的 0/C00000 段两处都缺失。`scripts/demo.sh` 依次演示：跨分叉可达（混用两处
归档 + 坏副本回退）、从更早备份跨分叉可达、缺段断点、无可用备份、未知时间线 404。

## 已实现

- LSN 解析/格式化与 PostgreSQL 段名推算（任意合法段大小，含 4GB xlog-id 进位）
- 目录加载与清单校验（段名一致性、LSN 区间、SHA-256 格式、至少两处归档）
- 分叉路径回溯（含断链/成环检测）、已核验备份选择（排除未核验与已分叉分支）
- 沿分叉历史的连续覆盖走查：逐段读盘算 SHA-256 与清单比对，两处归档混用，
  坏副本/缺失副本自动跳过并记录，部分段（非对齐分叉点）支持
- 结果：所用备份、经核实最远位置、按重放顺序的段清单（来源 + 字节）、
  本次实际读取字节数（分归档 + 合计）、断点与原因代码
- FastAPI 接口（核查 / 目录查看 / 重载 / 健康检查）、Docker Compose 一键启动、
  演示数据生成器与 5 场景演示脚本

## 已验证

- `pytest`：19 项全部通过（Python 3.11，FastAPI TestClient）——
  跨分叉可达且重放顺序正确、坏副本回退到另一归档、双副本皆坏报 `no_valid_copy`、
  缺段报 `segment_not_found` 且断点位置正确、备份选择（最新已核验 / 忽略未核验 /
  排除分叉后分支）、目标等于重放起点零 WAL、未知时间线 404、非法 LSN 422
- 本地 uvicorn 实跑 `scripts/demo.sh` 5 个场景，响应与预期一致（含混用两处归档、
  坏副本 `sha256_mismatch` 记录、字节数统计）
- `docker-compose.yml` 通过 YAML 解析检查；全部 Python 文件通过编译检查

## 未完成 / 限制

- 本环境无 Docker，`docker compose up` 未实际跑过；Compose 配置经静态检查，
  容器内命令（uvicorn、数据生成）与本地已验证路径相同
- 清单即信任锚：若两处清单本身写错摘要，核查会报 `no_valid_copy`，但不会尝试
  "哪份清单对"；不与 PostgreSQL 实例对时（不解析 WAL 记录内容、不校验页校验和），
  覆盖性结论以清单 + 文件摘要为准
- 未做认证/授权与限流，仅限内网运维使用；归档目录以只读挂载为前提
- 时间线分叉记录用 JSON 表达，未直接解析 PostgreSQL `.history` 文件（需转换导入）
- 走查按"最远覆盖优先"选候选段，不优化跨归档读取总量
