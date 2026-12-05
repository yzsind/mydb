# 发布审计复核与修复计划

基线：71037c53。全部复现、故障注入和测试仅使用本机；临时文件位于 `/tmp/mydb/release-audit-20261204/`。编号采用 REPORT.md（与 LEDGER.md 不同）。

## 判定与验收原则

先检查实际可达路径，再用 SQL、协议或模块级故障注入复现。报告中的“代码确认”不等于本轮已复现。对安全、数据一致性、持久化和资源生命周期问题补充针对性回归；兼容差异结合 mydb 的通用设计决定，不机械复刻 MySQL 限制或异常行为。保留故障后的安全停写，禁止通过降低持久化要求消除报错。

## 实施顺序

1. 建立全库 nextest 基线；独立启动 mydb 实例并保存修复前探针结果。
2. 先处理 #1–8：SET 分区、ROW 复制语句分类、checkpoint 持久顺序、凭据脱敏、计划缓存、CALL 元数据、半同步和传输半关闭。
3. 按模块复核 #9–52 与 C2/C3/C5，补充失败回归后修复确认为缺陷的路径；为保留差异记录具体理由。
4. 运行模块回归和全库 nextest、构建、真实协议/复制/重启验收；检查典型路径性能及资源释放。
5. 在本目录记录每项判定、修复位置、实际执行命令与结果。未复现、未覆盖和失败项目如实列出。

## 逐项复核计划（已执行）

| 报告编号 | 复现与测试重点 |
|---|---|
| 1 | 65 个声明 SET 成员含重复，KEY 分区插入及查询 |
| 2 | ROW/FULL QUERY_EVENT 中 FLUSH 语句的白名单及位点推进；继续拒绝语句式 DML |
| 3 | sync_binlog=0 checkpoint 前必须同步 binlog，再发布 manifest，再裁剪 WAL |
| 4 | busy、动态 info、prepare 三条 processlist 路径以及 I_S/P_S |
| 5 | 含大小写敏感常量的 auto-param AST 指纹与 DML 缓存复用 |
| 6 | CALL text/binary，OPTIONAL_RESULTSET_METADATA 开关、metadata NONE/FULL |
| 7 | DDL/binlog-only 提交半同步 ACK 与超时 |
| 8 | 已发送 COMMIT 后 SHUT_WR、持续查询取消、EOF 清理 |
| 9 | 当前全量 nextest，与原报告三处失败逐个核对 |
| 10–13 | 时间上界、字符位置与节点预算的设计意图和错误语义 |
| 14–17 | 磁盘采样失败、锁中毒、倾斜连接匹配记账、GRAPH_TABLE 批次生命周期 |
| 18–20 | 视图列别名、LOAD DATA CRLF 转义、keyring 动态权限 |
| 21–27 | 后台 ID 回收、EXPLAIN 计数、catalog 锁策略、停用词、WAL 失败与 sync_binlog 计数语义 |
| 28–30 | SET/DO 锁子查询、CTE 写副作用、SELECT 紧邻变量 |
| 31–34 | YEAR/JSON/表达式元数据、YEAR 分区逻辑值 |
| 35–37 | DeferredCommit 丢弃、编译 thread-local 恢复、长数据与 NULL 优先级 |
| 38–43 | UNTIL 两线程生命周期、relay reclaim 重试、行锁等待者、CALL 取消、自杀查询、备份 staging |
| 44–47 | PITR 实际时间、物理 allowance 并发与失败回收、admission 锁内等待 |
| 48–52 | ODKU 列绑定及生成列、DEFAULT、触发器的有效扩展行为 |
| C2/C3/C5 | 压缩序号、cached types 的 query attributes、取消信号时序；避免按推测改动 |

## 完成状态

已完成逐项判定、确认项修复/加固、针对性回归、全库测试、真实协议/复制与恢复验收。最终全库 13,386 项通过，69 项跳过。判定理由、实际命令、证据、性能数据和验证边界见 [VERIFICATION.md](VERIFICATION.md)。保留设计差异已同步到产品兼容性文档。
