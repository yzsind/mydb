# 发布审计复核、修复与验证记录

基线为 `71037c53`，对应 `REPORT.md`，编号不采用 LEDGER.md。全部运行在本机 macOS arm64；MySQL 对照为独立初始化的 8.0.46（4938），未连接远程测试机。临时数据、二进制、原始输出和日志统一位于 `/tmp/mydb/release-audit-20261204/`。实施顺序见 [FIX-PLAN.md](FIX-PLAN.md)。共复核 52 个编号项和 C2/C3/C5 三个候选：34 项完成修复或加固，21 项判为当前不存在、误报、未证实或保留设计差异；34 项中包含未找到 SQL 触发输入的防御性加固，不能统称为 34 个实测 bug。

## 判定口径

报告不是当前源码的替代品。只有可达、违反正确性/安全/资源所有权契约的问题需要修复；有清晰错误的资源限制、有效且一致的扩展能力、展示宽度差异不自动等于 bug。报告中的代码推断、误报和旧版本现象分别保留说明，不作为本轮已复现项计数。

## 逐项结论

| # | 当前判定与处理 | 依据与验证入口 |
|---|---|---|
| 1 | 确认并修复 | 65 个 SET 声明含重复，KEY 分区 INSERT 修复前断连；补充位索引边界，与其他 SET 掩码路径一致；SQL 回归及真实协议验收。 |
| 2 | 确认并修复 | 修复前真实 ROW 复制被 FLUSH STATUS 停止，后续行未到达。按 AST 白名单识别本地维护语句；保留 relay/GTID 提交边界，applier 跳过本地副作用；继续拒绝 statement DML。真实复制覆盖 FLUSH STATUS、FLUSH TABLES 和后续行。 |
| 3 | 确认并修复 | checkpoint 先同步 binlog，再发布 manifest，最后才允许 WAL 回收；同类要求补到恢复、DDL、轮转、purge 发布点。缺失 binlog 的故障注入确保 manifest 不推进。保留已持久化文件损坏时的 fail-stop，不执行报告建议的静默降低位点。 |
| 4 | 确认并修复 | busy/info/prepared 的 processlist 与 prepared P_S 快照复用凭据识别；memo 也缓存凭据敏感性。确定性模块测试覆盖三个入口；标记文本不会回显口令。 |
| 5 | 确认并修复 | 修复前第二条 JSON 路径大小写不同的 UPDATE 错误写入 state=22。保留标识符大小写共享的结构哈希，另外混入未抽取字符串、绑定值和 LIKE 转义字符的精确值；避免以整个 AST 保留大小写造成缓存性能退化。 |
| 6 | 确认并修复 | CALL 头包从 `01 02` 改为 `02 01`，先 column_count，再 metadata_follows；真实协商 OPTIONAL_RESULTSET_METADATA 验证。 |
| 7 | 部分成立，修复真实缺口 | 普通 CREATE TABLE 原本通过 DDL 存储事务等待半同步，报告“全部 DDL 都不等待”不成立。真实缺口为写 binlog 但未进入存储事务的 fallback DDL，例如 CREATE DATABASE IF NOT EXISTS；补充发布后 ACK 等待，且不持 COMMIT_GATE 等待。binlog-only API 同步补齐。 |
| 8 | 确认并修复 | FIN/SHUT_WR 不再等价于 KILL CONNECTION；真实 RST/传输错误继续取消。明文及 TLS 各 6 次 COMMIT 半关闭均检查落库和 OK 响应；RST 取消长计算和释放事务锁仍保留回归。 |
| 9 | 当前已不存在 | 修改前全量 13,359 项通过、69 项跳过；不再改动原报告已修复的 undo/参数预算用例。query attributes 的 64 项资源上限与 prepared placeholders 的 65535 项协议上限是不同预算，不能混同。 |
| 10 | 保留扩展 | mydb 的 FROM_UNIXTIME 使用已明确实现的扩展 UTC 日期域；超出 MySQL 3001 年截止点但仍可表示的日期不需降级成 NULL。 |
| 11 | 保留扩展 | UNIX_TIMESTAMP 与扩展时间域保持互逆和一致；不人为对有效日期返回 0。 |
| 12 | 保留更一致语义 | INSERT() 按 Unicode 字符位置处理；不复刻 MySQL 实测中的字节位置/字符边界混合行为。已用 MySQL 8.0.46 对照。 |
| 13 | 保留资源边界 | 节点预算限制 AST 放大，错误明确；不能用 max_allowed_packet 的字节上限取代语法树内存上限。大批导入继续使用 LOAD DATA 或分批 INSERT。 |
| 14 | 确认并修复 | 启动采样失败与真实 free=0 分离；未知空间仍保守限制写入，但不删除已分配恢复 reserve。构造函数注入 None/Some(0) 验证保留/释放两种行为。 |
| 15 | 确认并修复 | dir_lock 注册表按仓库已有模式恢复 poisoned mutex；注入 panic 后实际重新开关目录锁。 |
| 16 | 报告所述 INNER 路径不成立 | 当前匹配账本只用于 OUTER/SEMI/ANTI，INNER 不建立该账本。未复现报告所述倾斜 FK INNER JOIN 失败；不取消统一内存上限。超大 OUTER/SEMI/ANTI 匹配状态仍有显式资源限制，本轮不声称消除了这一限制。 |
| 17 | 确认并修复 | GRAPH_TABLE 行数据转成 Batch 时，通过 ScopedCharge::split 转移既有预留，生命周期随 Batch；不再在 Batch 仍存活时释放 charge。 |
| 18 | 当前已明确拒绝 | 当前解析器对 base-table/view 引用列别名列表返回清晰 1235；没有报告所述接受后丢弃。增加守卫回归，未额外开放新语法。 |
| 19 | 确认并修复 | 通用记录扫描器识别 CRLF 时复用转义边界判断；覆盖无 enclosure/有 enclosure、1–11 字节缓冲边界，结果一致。 |
| 20 | 确认隔离缺陷，纠正修复方向 | MySQL 通用 keyring UDF 要求全局 EXECUTE 和 CURRENT_USER 归属隔离，而非报告建议的 KEYRING_SERVICE_READ/WRITE。采用有效 SQL 用户命名空间；授权用户不能读取/删除 root 的同名密钥，且可以创建自己的同名密钥。definer 上下文沿用有效身份。 |
| 21 | 确认并修复 | BackgroundProcessGuard 同时释放 sessions 与 reserved_thread_ids，锁顺序与前台注销一致；直接验证 ID 预留释放。 |
| 22 | 确认并修复 | 普通 EXPLAIN 进入 Com_explain，EXPLAIN FOR CONNECTION 进入 Com_explain_other；文本与 AST 分类均覆盖。 |
| 23 | 确认并修复 | catalog() 不再因 poisoned read lock 连续 panic；注入未修改 catalog 的写锁 panic 后读取快照。没有宣称可恢复任意 catalog 数据损坏。 |
| 24 | 保留快照设计 | tables/routines 的大对象已通过 Arc 共享，报告“整库深拷贝”不准确；读锁内取得一致快照是现有并发契约。无具体可复现超时或死锁，不以去掉一致性换取速度。 |
| 25 | 保留 collation 语义 | FULLTEXT stopword 比较尊重索引的 case-sensitive/binary collation；不将显式大小写敏感比较暗改成大小写不敏感。已补充产品差异说明。 |
| 26 | 保留安全 fail-stop | 失败/丢弃的 binlog reservation 会留下文件位置和提交顺序缺口；恢复需要协调 WAL、binlog 和发布前缀。重启可修复不意味着可以在线直接清除错误后继续写；报告未给出安全在线修复协议。 |
| 27 | 误报 | sync_binlog=N 的官方定义就是 N 个 binary log commit groups；默认 1 和其他值的现有计数不需改成事务数。 |
| 28 | 确认并修复 | SET/DO 子查询锁效果纳入 replica 守卫；只读事务单独区分 FOR UPDATE 与 FOR SHARE，避免把允许的共享锁也禁用。 |
| 29 | 确认并修复 | WITH CTE 同时合并 writes_data 与 replica_forbidden；nextval 等副作用不会因置于 CTE 中消失。 |
| 30 | 确认并修复 | 修正 MySQL dialect 的 identifier continuation，@ 形成 token 边界；SELECT@x、SELECT@@version、@@session.sql_mode 回归通过。随后发现诊断区仍依赖 SELECT 后空格，真实复现 SELECT@@warning_count 返回 0 而带空格返回 1；改为 token 识别诊断变量，并覆盖括号、注释、error_count 和字符串字面量反例。 |
| 31 | 保留表达式类型域 | YEAR 的普通表达式使用可覆盖全部返回值的 INT 类型；含聚合等上下文也可能为 BIGINT。返回值域未损失，不为完全相同的连接器对象类强制所有路径扩宽。 |
| 32 | 当前不成立，报告 oracle 也不准确 | 当前 mydb JSON 表达式已有 BLOB 标志（16/17）；本轮独立 MySQL 返回 flags=128，而非报告的 31。未按错误偏移或错误 oracle 修改协议。 |
| 33 | 保留显示宽度差异 | 实测 COUNT/ABS/CASE 的 length 与 MySQL 有差异，但值与已声明的表达式类型可正确解码；length 是域/显示宽度估计，不照抄 MySQL 内部合并宽度。 |
| 34 | 确认并修复 | HASH/LINEAR HASH 使用 YEAR 逻辑年份；YEAR(120) 与整数 2020 路由一致，YEAR(0) 仍为 0。KEY 字段原始字节编码保持其协议语义。 |
| 35 | 确认并加固 | 未完成 DeferredCommit 被丢弃时共享数据库 quarantine 状态；不再仅打印日志后继续执行。故障注入实际丢弃已发布提交并验证后续事务报 fail-stop。 |
| 36 | 加固并验证 | 三类 COMPILE thread-local 标志改为 RAII，注入 panic 与嵌套 scope 验证恢复；没有声称找到可由 SQL 触发的编译 panic。 |
| 37 | 确认并修复 | NULL bitmap 优先于 SEND_LONG_DATA；测试同时覆盖 BLOB/VAR_STRING，真实二进制 INSERT 验证写入 NULL。 |
| 38 | 确认并修复 | UNTIL 设置 SQL stop 而非 master stop；真实复制验证 IO=Yes、SQL=No、行数停在 5，恢复 SQL 后应用第 6 行。 |
| 39 | 确认并修复 | START 在 IO/SQL 均已退出时重放 reclaim intent，恢复文件与偏移、清除旧 writer/sync 状态；保留仍有工作线程时不做恢复的互斥要求。注入 intent 后直接 START SQL_THREAD 验证。 |
| 40 | 不增加错误断言 | 现有替换注册测试明确验证旧 signal Drop 不删除新唤醒 token；同一 txn 的注册替换是已覆盖的生命周期。报告建议的 debug_assert 会破坏这一契约，已撤回。 |
| 41 | 加固并验证 | routine 接收器保留原语句 cancel token，在 worker 移走 SessionContext 后仍可使用；结果写入复用先注册通知再检查 generation 的公共取消等待，避免丢唤醒。现有 backpressure CALL/KILL 回归覆盖。 |
| 42 | 确认并修复 | 自身 KILL QUERY 返回 1317，错误终止本次多语句批次；下一独立命令仍可执行。更新原来期待错误 OK 的测试。 |
| 43 | 确认并修复 | 大镜像写入前落盘 staging ownership；GC 在排他 lease 下计划/回收已证明归属的操作目录。GC_PENDING 保留归属证明，删除后故障可幂等重试；无归属的任意目录保持不动。 |
| 44 | 保留覆盖水位语义 | Target::Time 的 seal 同时承载恢复时钟/请求覆盖水位；Report.actual_source_record_time 已单独表示真实记录时间。不能将覆盖截止点等同于最后一条数据记录；本轮不改变该语义。 |
| 45 | 确认并修复 | 在物理采样锁下清空旧 fast allowance 后重新采样，阻止旧额度被并发消耗后又被 store 覆盖。 |
| 46 | 确认并修复 | 继续串行 reclaim，但等待后台 writeback 时释放 admission mutex，等待结束后重获；不放宽逻辑/物理上限。 |
| 47 | 确认并修复 | 逻辑预留成功后才消耗物理 headroom；物理拒绝时撤回已申请的逻辑/分类/缓冲计数。逻辑失败不再抽干 allowance。 |
| 48 | 确认别名缺陷并修复 | 行别名只暴露 INSERT 指定列；在求值/冲突判定前验证引用，冲突与无冲突均报 1054。VALUES(未指定列) 与行别名不是同一语义，没有按报告一并禁用 VALUES() 的默认值行为。 |
| 49 | 保留有效扩展 | 实测 AUTO_INCREMENT 生成列分别得到 (1,2)、(2,3)、(9,10)，BEFORE 修改 id=30 后生成列为 31；支持正确求值比 MySQL 一律禁止更强。 |
| 50 | 保留一致扩展 | DEFAULT(generated) 作为重新计算生成列的请求，不绕过生成表达式，也不能写任意值；实测 UPDATE 后仍满足 g=a+1。 |
| 51 | 保留一致 NEW 行语义 | 后续 BEFORE trigger 读取最新 NEW 基础列所计算的生成值；实测 mydb trace=12，MySQL trace=2，不回退到旧镜像。 |
| 52 | 保留正确求值 | 同一触发器测试中 mydb 列引用 DEFAULT 得到 3，MySQL 得到 NULL；不模仿丢弃有效默认表达式的行为。 |
| C2 | 实测确认并修复 | 独立 MySQL 对首包 compressed seq=42 和续包 0→9 都返回 packets out of order；mydb 校验独立 compressed counter 和命令重置。客户端方向的测试解码器显式指定其预期初始序号，不误把响应序号当请求 0。 |
| C3 | 确认静默丢弃并修复 | cached-types 同时携带额外 query attributes 而没有新名字/类型时明确报协议错误；不再消费后静默丢失属性。 |
| C5 | 未证实为需改的 bug | KILL QUERY 定位当前语句，而非给未来语句留下粘滞取消。报告本身也记录 MySQL 空闲 KILL 不影响下一查询；特殊收尾时序未提供可重复反例，不按推测改动 generation 基线。 |

## 实测证据

- 修改前全库基线：`baseline-nextest.log`，13,359 passed、69 skipped。
- 首批失败回归：`repro-nextest.log`，13 个新增测试全部失败；首轮修复后 13 项通过，视图项改为当前明确拒绝的守卫。
- 协议探针：[verify_fixes.py](repro/verify_fixes.py)。同一断言集最终扩展为 9 项，修改前 9 项失败（`before-results.json`）；修改后 9 项通过（`final-protocol.json`），半关闭覆盖 plain/TLS 各 6 次。PyMySQL 的 SSLSocket.shutdown 会清除其 TLS 解码器，探针使用 socket.socket.shutdown 保留读侧 TLS 状态，避免把测试器自身错误当服务端错误。
- 真实复制：[verify_replication.py](repro/verify_replication.py)。`replication-before.json` 记录 IO=No、旧错误、行数 1；`replication-after.json` 记录 FLUSH 后追平、UNTIL 时 IO=Yes/SQL=No、重新 START SQL_THREAD 后行数 6。最后使用同一验收二进制、全新 replica 数据目录再次运行，`replication-final-v2.json` 同样通过。
- 半同步细分：`semi-sync-fallback.json`。超时设 200ms 时，未修改实例的 CREATE DATABASE IF NOT EXISTS 约 8ms、DROP IF EXISTS 约 41ms；修改后分别约 209ms、245ms。普通 CREATE TABLE 在两端均约 226–229ms，故不能认定原报告的全部 DDL 结论成立。
- 保留扩展：`retained-differences.json`、`retained-trigger-default.json`、`metadata-comparison.json`，包含双端真实结果。
- 对照规则：[MySQL binary log](https://dev.mysql.com/doc/refman/8.0/en/binary-log.html)、[keyring UDF](https://dev.mysql.com/doc/refman/8.0/en/keyring-functions-general-purpose.html)。

## 最终验收

已完成以下本机验收，中间失败日志保留用于审计：

| 验收 | 实际结果 | 原始证据 |
|---|---|---|
| 全库 nextest | 13,386 passed，69 skipped，248.715s | `final-nextest.log` |
| 复制、协议、备份等定向回归 | 199 passed | `acceptance-targeted.log` |
| 追加诊断区边界回归 | 102 passed；随后已纳入最终全库测试 | `diagnostic-tests.log` |
| 格式、差异、构建、帮助入口 | `cargo fmt --check`、`git diff --check`、`cargo build`、`cargo run -- --help` 均成功；构建仍有既有 undo dead_code warning | `run-help-final.log`、`build-final-check.log` |
| 真实 TCP/二进制协议 | 9/9 passed，包括 plain/TLS 半关闭共 12/12 提交及 OK 响应 | `final-protocol.json` |
| 真实 MySQL ROW/FULL 复制 | FLUSH 不阻塞、UNTIL 接收继续、重新 START SQL 后追平 | `replication-final-v2.json` |
| sync_binlog=0 checkpoint 后强制终止及恢复 | 12,000 行，SUM(id)=71,994,000；位点 1,056,977 和 GTID 1–44 与终止前一致；最终二进制再次打开数据仍一致 | `durability-before-restart.json`、`durability-after-restart.json`、`durability-final-v2.json` |
| Keyring 账户隔离 | 仅全局 EXECUTE 用户不能读取/删除 root 密钥，可以持有自己的同名密钥；root 原值保留 | `keyring-before.json`、`keyring-live.json` |
| prepared P_S 凭据脱敏 | 返回 `[redacted credential statement]` | `prepared-pfs-redaction.json` |
| 真实压缩客户端 | MySQL CLI zlib、zstd 均成功执行连续 SELECT | `mysql-zlib.txt`、`mysql-zstd.txt` |

运行命令：

```bash
cargo nextest run --override-version-check --no-fail-fast
cargo fmt --check
git diff --check
cargo build
cargo run -- --help
python3 docs-internal/release-audit-20261203/repro/verify_fixes.py --port 4947 --output /tmp/mydb/release-audit-20261204/final-protocol.json
python3 docs-internal/release-audit-20261203/repro/verify_replication.py --port 4941 --source-port 4938 --output /tmp/mydb/release-audit-20261204/replication-final-v2.json
```

协议/最终复制/恢复/性能验收使用独立副本 `mydb-final-v2`，SHA-256 为 `73b20bd7458b7c3f0257a253fbfb20ee5bd51971682be8a3c7852abf0f56c1a8`；之后只修正了两处代码注释，没有行为变更。验收不覆盖 Linux 运行时；Linux 的 peer monitor 分支尚需 Linux 环境补充验证。69 个跳过项不计入通过数。

### 性能复测

使用未修改编译配置的 debug 二进制，同机、独立数据目录、两端均 `MYDB_AUTO_PARAMETERIZE=all`，交替先后顺序，单连接主键点读和自动提交单行 UPDATE。最终空闲复测每端 7 轮，每轮预热 100 次，再测 3,000 次读或 1,000 次更新，检查更新结果为 7,700。原始值保存在 `performance-quiet-v2.json`，脚本为临时目录的 `perf_quiet_v2.py`。

| 每操作耗时中位数 | 修改前 | 修改后 | 差异 |
|---|---:|---:|---:|
| 主键点读 | 72.920 µs | 72.561 µs | −0.49% |
| 自动提交单行更新 | 142.127 µs | 144.300 µs | +1.53%（+2.17 µs） |

前一轮 3 轮实测也保留在 `performance-final.json`：点读 −4.6%，更新 +4.24%，其中一轮更新有 541.7 µs 异常长尾。以上是有限的本机 debug 微基准；点读未见明显退化，更新存在小幅额外成本，不据此保证所有类型、复杂 SQL 或并发负载零回归。没有修改 Cargo 编译配置，也没有做基准专用分支。

### 验证边界

强制终止进程不等价于真实掉电。binlog 持久顺序同时由源码审查和缺失目标文件的确定性故障注入验证；没有把人为截断已 fsync 的文件当作“可恢复未落盘尾部”，损坏后的 fail-stop 继续保留。#36/#41 是防御性加固及回归验证，没有虚构 SQL 可触发的 panic 或已命中的丢唤醒时序。#16/#24/C5 等未证实项没有被写成已修复。

本次启动的 4937、4938、4941、4942、4947 临时实例已正常 SHUTDOWN，并确认端口不再监听；其他现有实例未操作。证据与数据保留在 `/tmp/mydb/release-audit-20261204/`，清理结果见 `cleanup.json`。

## PR CI 后续修正

PR #237 的提交 `e0f8f0ab` 中，三个 Linux 全量分片有两个通过；第 2 分片仅 MCP 隔离测试 `audit_other_key_cannot_inspect_cancel_or_close_live_work` 失败：请求状态实际为 `accepted`，测试却期待 `running`。本机单独运行同样复现，见 `ci-mcp-repro.log`。

源码中 processlist 在分类与准入前就公布 SQL，不能用 SQL 已出现在 processlist 作为“已开始执行”的同步条件。测试改用已有 `wait_running` 等待请求本身进入运行态，保留跨密钥 get/cancel/close 必须 NOT_FOUND、原会话不能关闭、原请求仍在运行等所有安全断言；不改产品请求生命周期。

修正后 MCP 模块 27 项全部通过（`ci-mcp-fixed.log`），该失败用例连续 30/30 轮通过（`ci-mcp-stress.log`）。实际命令：

```bash
cargo nextest run --override-version-check --no-fail-fast 'mcp::'
cargo nextest run --override-version-check --no-fail-fast --stress-count 30 audit_other_key_cannot_inspect_cancel_or_close_live_work
```
