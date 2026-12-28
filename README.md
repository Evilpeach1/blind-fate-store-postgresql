# blind-fate-store-postgresql

这是 Blind Fate 生态中的 PostgreSQL 存储插件。它让不同进程或主机上的 [Blind Fate](https://github.com/Evilpeach1/Blind-Fate) 写入**同一个 PostgreSQL 可写主库**。每条流的批次由数据库排出提交先后，互不相干的流可并发。宿主保留原有 `Plugin`、`Sample`、`Gap`、`Result` 和 `Runtime`。支持 Python 3.12 / 3.13，**最低 PostgreSQL 17**（使用 [MERGE … RETURNING](https://www.postgresql.org/docs/17/sql-merge.html) 和内置 PL/pgSQL），不需要额外扩展。旧服务端在初始化前即被拒绝。

**许可证：**[MIT](LICENSE) · [Blind Fate 生态全景](https://github.com/Evilpeach1/Blind-Fate/blob/main/docs/ecosystem.md)

## 版本说明

**对外版本为 `blind-fate-store-postgresql 0.1.1 · P1`**

| 编号 | 在本插件中的含义 |
| --- | --- |
| `0.1.1` | PostgreSQL 插件的安装版本。此版更新了内核依赖范围，保留原有调用方式。 |
| `P1` | Blind Fate 插件接口的发行标记。本插件使用其中的 Runtime 存储接口，实现 `Store`、`BatchStore` 和 `VerifiedStore`。 |
| 格式 6 | PostgreSQL 日志的持久格式。0.1.1 沿用此格式。 |

内核发行说明可以把内核版本、模块接口 `V` 和插件接口 `P` 并列展示。安装时仍使用各包自己的版本号。本插件只使用存储接口。是否能与具体内核版本一起安装并安全重开旧日志，以本页的组合表和实测结果为准。升级校验或事件接口本身无需改动 PostgreSQL 插件。

## 安装与版本选择

本插件 0.1.1 支持 Windows CPython 3.12 和 3.13 上的以下组合。直接使用 Runtime 只需内核和 psycopg，表中的 SDK、hooks 和 Bridge 供使用 `connect()` 的宿主选配。

| Blind Fate | SDK | hooks | Bridge |
| --- | --- | --- | --- |
| 0.4.3 | 2.0.0 | 1.1.0 | 2.1.0 |
| 0.4.4 | 2.0.1 | 1.1.1 | 2.1.1 |

独立仓库的 0.1.0 固定在内核 0.4.3。Bridge 2.1.1 要求内核至少为 0.4.4，升级宿主时请同时更新存储插件。0.1.1 保留格式 6，无需迁表。升级或回退前先停写、备份，在副本上用相同的流路径、配置和规则重放，核对检查点与原请求回执。

在本仓库根目录的干净虚拟环境里安装当前源码。以下命令从上游 Git 标签取得依赖，使用旧组合时将 `v0.4.4` 换成 `v0.4.3`。离线安装时可用相应的本地 wheel 路径替换引号内的 Git 依赖。

```powershell
python -m pip install . "blind-fate @ git+https://github.com/Evilpeach1/Blind-Fate.git@v0.4.4"
python -m pip check
```

| 接入点 | 适用场景 | 落后与断线 |
| --- | --- | --- |
| `Client(plugin, path, *, dsn, limits=...)` | 多写者，希望重发同一批次能拿回原结果 | 使用 `request_id`，冲突限次重开，确认丢失时重新查回执 |
| `Runtime(plugin, path, store_factory=store_factory(dsn))` | 只需条件提交，由应用决定冲突处理 | 失败后重开并核对进度；没有请求回执，不可推测是否已提交 |
| `PostgreSQLStore(path, identity, *, dsn)` | 存储契约、迁移核验等底层用途 | 实现 `Store`、`BatchStore`、`VerifiedStore`，不解释业务字节，不能代替 Runtime 校验规则 |

`Client` 是应用侧的同步封装，不是 SDK 插件入口。`accept`、`accept_many`、`close` 沿用 Runtime 名称和返回类型；`request_id` 借鉴 [AIP-155](https://google.aip.dev/155) 的请求标识语义，并非 Google RPC 实现。连接参数 `dsn` 交给 [psycopg 3 / libpq](https://www.psycopg.org/psycopg3/docs/api/connections.html)。

## 部署

Python 标准库没有 PostgreSQL 驱动，除内核外本包只要求 `psycopg>=3.2.2,<4`。宿主选择驱动实现：有系统 libpq 时可用默认实现；希望使用随包分发的客户端库时显式安装 `"psycopg[binary]"`。这不会安装或启动 PostgreSQL 服务器。两个应用必须连接**同一数据库、同一 schema**，不能各自用独立主库。

1. 建立专用数据库或使用已有数据库。示例假设 `demo` 是已有账户，执行以下 SQL 的管理员有建 schema 权限。演示和生产必须分开。

   ```sql
   CREATE SCHEMA counter_demo AUTHORIZATION demo;
   ```

2. 设置连接参数。`search_path` 必须只指定一个已存在、可用的专用 schema，建议用小写标识符。拒绝空路径、默认 `"$user", public`、`public`、多项和缺失 schema，不会改用另一份日志。服务端和客户端编码均须为 UTF8，`fsync=on`、`synchronous_commit` 不为 `off`；不可关闭外键或触发器。建议启用数据页校验和与常规备份。

   ```powershell
   $env:DATABASE_URL = "host=127.0.0.1 port=5432 dbname=demo user=demo connect_timeout=5 options='-c search_path=counter_demo -c lock_timeout=5s -c statement_timeout=30s'"
   ```

   这是本机示例。远程连接应按部署要求设置 `sslmode=verify-full`、根证书、服务名和凭据管理，勿把密码固化进源码、日志或命令行。示例脚本使用 `DATABASE_URL`；库本身要求显式传入非空 `dsn`。`Limits` 约束 worker 的启动和执行，**不是**网络、锁或事务的总超时。网络失联检测、数据库超时和调用方总预算需另行配置。

3. 首次打开时，schema 所有者用目标应用的 `Runtime` 或 `Client` 初始化。四张表、原生外键和日志只追加约束在同一事务内建立。并发首次建表使用事务级 advisory lock；正常写入不持有全局锁。仅将 schema 的创建权限授给受信任的部署账户。

   生产环境可把已建好的存储交给已有应用角色 `app_writer`。以下授权在**完成初始化后**由所有者执行；应用不需要建表、更新日志、删除记录或修改 schema 的权限。

   ```sql
   GRANT USAGE ON SCHEMA counter_demo TO app_writer;
   GRANT SELECT ON counter_demo.blind_fate_store_meta TO app_writer;
   GRANT SELECT, INSERT ON counter_demo.blind_fate_store_tip,
       counter_demo.blind_fate_store_log,
       counter_demo.blind_fate_store_request TO app_writer;
   GRANT UPDATE (n, snapshot, revision, seal)
       ON counter_demo.blind_fate_store_tip TO app_writer;
   ```

   这是受信任应用之间的协作模型，不把不同租户的写者互相隔离。不要在插件表上加业务触发器、重写规则、行过滤、自动清理或外部写入。

## 逻辑流与请求

`Path` **决定逻辑流**，不是装饰参数，也不是本地文件。取 `path.as_posix()`，按大小写区分，UTF-8 长度 1–1024 字节；使用相对路径，不允许锚点、`..`、冒号、残留反斜线、空白路径或 NUL。统一使用 `Path("meters/line-1")` 一类名字，不能加入各主机的工作目录。配置和非默认值预算参与身份绑定。不同路径可以有相同的 `EventId`，下游需按 `(stream, EventId)` 去重。

在可导入模块中执行下列宿主函数；Windows 的程序入口用 `if __name__ == "__main__":` 保护。`plugin` 由应用创建或由 bridge 的 `connect` 返回。`request_id` 是调用方为一批输入**只生成一次并事先保存**的非零 `uuid.UUID`，例如 `uuid4()`。重启后从宿主的待发记录拿回原 UUID 和输入，不要在重试函数里重建。

```python
from pathlib import Path
from blind_fate_store_postgresql import Client


def send(plugin, dsn, items, request_id):
    with Client(plugin, Path("meters/line-1"), dsn=dsn) as client:
        return client.accept_many(items, request_id=request_id)
```

- 每个写者长期复用自己的 `Client`，内部独占一个 Runtime、数据库连接和 worker。单实例一次只允许一次提交或关闭；重入为 `BusyError`。并行请创建多个实例。关闭不封存逻辑流。
- `accept(item, *, request_id)` 等价于单项 `accept_many((item,), ...)` 后取第一项。一个批次是 1–32 个 `Sample` / `Gap` 构成的元组，输入总字节和规范结果总字节各限 64 MiB。批次保持顺序、整体成功或整体回滚。新业务请求必须换 UUID。
- 同流同 ID 同输入，返回原始位置和原结果，不重新提交。指纹覆盖源、序号、采样时间、原始 bytes、Gap 和批次顺序；解码值相同但原字节不同也不是重试。回执不另存原始 payload。相同 ID 不同输入抛 `ValueError`。
- 数据库只顺序分配日志 offset，不替应用分配、重排或重写 `Sample.sequence`。写者 B 的高序号先提交时，A 的晚到输入可能提交 `old_sequence` 拒绝记录。业务强制源顺序时，先按流排序、分区或指定上游单写者。检查每个 `Result.status`：拒绝、Gap 与解码失败可以是已提交的处理结果，规则失败不提交。

## 失败时怎么做

| 现象 | 行为和下一步 |
| --- | --- |
| `StaleWriterError` | 这次条件写未成功，但另一写者可能已提交同一请求。Client 最多尝试 3 次，发现落后和条件写失败共用此预算。最后一次冲突后只重连查回执，不做第 4 次写入。若仍冲突，由调用方限时退避，保留原 ID 和输入。直接用 Runtime 时需关闭并重开后自行核对。 |
| `StorageError`、确认丢失 | Client 在提交路径上断开旧实例，最多重连查一次回执。存在且通过校验才返回原结果；缺失或查询失败不会自动再写。若对账时连接或 worker 启动失败，仍抛原存储错误，并保留对账失败的原因。没有回执不等于确定未提交。 |
| `FormatError` | 历史、身份、格式或回执不一致。停止写入，保留原库，用独立备份核验，不要重置 offset。 |
| `WorkerLostError` | 当前计算未提交。若查询回执后、规则执行期间另一写者推进了流，且 Runtime 成功替换 worker，Client 会按已落后处理。进度未变、超时（`DeadlineError`）或替换失败时，不自动重复计算。其他写者仍可能成功，请按原 ID 和输入对账。 |
| `ValueError` / `InvalidError` | 先检查 UUID、不可变输入、批次长度和使用方式。相同 ID 不应绑定另一批数据。 |

多写者下，失败或落后重试可能重复执行纯计算。不要把支付、文件写入、HTTP 或发信放进规则。本插件不保证外部副作用只执行一次，不提供跨流事务、调度、分布式租约、多主、复制、故障转移或数据库高可用。主备切换后是否丢失确认数据由数据库部署与复制策略决定。

## 持久格式 6 与恢复

- `blind_fate_store_meta` 保存独立的 PostgreSQL 格式号。`tip`、`log`、`request` 三表使用相同的 `blind_fate_store_` 前缀。启动时检查表、元数据、主键、流名唯一性、外键列映射与只追加触发器；缺失或版本不符时不自动修补。不是整份 DDL 的逐字比对。未发布的格式 1–5 不可原地打开；不要直接改版本号。当前无自动升级器。
- [READ COMMITTED](https://www.postgresql.org/docs/17/transaction-iso.html) 下，读取和写入都核对流名、内部 ID 和配置身份。条件更新还比对旧 offset、版本、快照摘要和封印。同一条[数据修改语句](https://www.postgresql.org/docs/17/queries-with.html#QUERIES-WITH-MODIFYING)写入有序日志、摘要、快照、可选回执。数据库用 `RETURNING` 对比实际写入与预期值，条数或字段不符则整批回滚。这不代表支持自定义触发器。回执关联首末行，首行反向关联回执，不能单独删掉已提交的回执。常规 SQL 修改、删除或清空日志会被拒绝。回执与日志同寿命。
- 读取时固定 offset、快照、旧 revision 和摘要。每行用 SHA-256 链核验规范结果和首行请求标识；流头绑定历史摘要、位置、版本与快照。所有规则都检查读到的记录，不能凭最终状态相等认定历史未变。只有 `VersionedRules` 的非空 revision 与已核验版本相同，才可跳过规则重算。版本变化或无版本时完整重放，只有下次成功提交才更新版本。版本必须反映实际语义，不能复用旧版本号部署不同行为。
- 启动仍然是 O(n) 读取。运行中的写入者在成功提交后维护进程内稀疏摘要锚点，跨批次累计，每 64 条或 4 MiB 建一个。完整历史读取从 offset 0 顺序核验到固定 tip。局部页在单个只读 `REPEATABLE READ` 事务中核验到下一个已知锚点，随后关闭事务再交付结果。分页最多 256 条、4 MiB 结果正文，单条超限时独占一页；迭代器不会跨 `yield` 持有事务。锚点不持久化，重开后仍需完整扫描建立。检测到受损的历史摘要后，不能在当前连接继续追加。正常提交不重读全部旧页；未读取的介质损坏可能要到读回或重开才发现。摘要用于一致性检查，不提供来源认证或抵抗有权重写整库的管理员。

### 备份与恢复演练

备份时使用 `pg_dump` 的完整专用 schema（结构、数据、序列、函数、触发器和外键），不要单独复制日志、请求表或仅恢复数据。先准备**另一空白验证库**和必要角色，核对目标，绝不把还原命令指向在线源库。下例从插件根目录执行，`$python` 指向已装驱动的解释器。示例用本机密码文件或其他外部凭据来源，连接串里不写口令。

```powershell
$env:SOURCE_DB  = "host=127.0.0.1 dbname=demo user=demo options='-c search_path=counter_demo'"
$env:RESTORE_DB = "host=127.0.0.1 dbname=demo_restore user=demo options='-c search_path=counter_demo'"
pg_dump --dbname=$env:SOURCE_DB --schema=counter_demo --format=custom --file=counter_demo.dump
if ($LASTEXITCODE) { throw "pg_dump failed" }
pg_restore --dbname=$env:RESTORE_DB --exit-on-error --single-transaction counter_demo.dump
if ($LASTEXITCODE) { throw "pg_restore failed" }
& $python -I -B -X utf8 .\tools\verify_backup.py
if ($LASTEXITCODE) { throw "backup verification failed" }
```

离线逐行比较要求从备份开始到比对结束两份数据都不再变化；若源库持续接受新写入，应改用与备份同一时点的隔离副本作参照。[verify_backup.py](tools/verify_backup.py) 用两个只读事务按逻辑流比较格式 6 四表数据，忽略数据库自动分配的行 ID。两端都应显式指定库名和唯一的 `search_path`。退出码 `0` 表示数据相同，`1` 指出差异表、流和 offset，`2` 表示配置、结构或查询失败。它验证比较所需的 `tip.id` / `tip.stream` 唯一键并拒绝相关表的继承关系，使用 PostgreSQL cluster system identifier、database OID 和 schema OID 判定两端是否选中同一目标；主机别名和端口不参与身份。保留相同 system identifier 的物理克隆、且数据库和 schema OID 也相同时，会被判为同一目标。工具不重算摘要、不执行规则，也不能证明完整 DDL、所有约束、权限、序列或恢复来源正确。两个只读快照分别固定，不是同一全局时点。

在隔离库中核对格式、完整重放、快照规范字节、旧请求重提和继续写入；确认后再切换应用。若源库与目标库角色不一致，需由管理员规划所有权和授权。升级未发布的旧格式时，保留只读原库及原实现，先制定离线导出、回执映射和字节级验证方案，不能通过删除回执或重新喂入全量输入冒充等价迁移。

## 开发测试

在 PostgreSQL 17 测试实例上执行。每项测试都创建自己的随机 schema，并在结束后清理。只使用可丢弃的测试数据库：

```powershell
py -3.12 -m venv .venv
$python = ".\.venv\Scripts\python.exe"
& $python -m pip install -e . -r requirements-dev.txt "blind-fate @ git+https://github.com/Evilpeach1/Blind-Fate.git@v0.4.4"
$env:BLIND_FATE_TEST_POSTGRESQL_DSN = "host=127.0.0.1 port=5432 dbname=blind_fate_test user=postgres"
& $python -B -m pytest -q tests -rs
& $python -B -m ruff check blind_fate_store_postgresql tools tests
& $python -B -m ruff format --check blind_fate_store_postgresql tools tests
& $python -B -m mypy --strict --explicit-package-bases blind_fate_store_postgresql tools tests
```
