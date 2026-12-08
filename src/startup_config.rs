//! MySQL-style, explicit single-file startup configuration.
//!
//! The server only reads an option file when `--config PATH` is present.  The
//! resolved values live in a process-local read-only overlay; the OS
//! environment is never mutated, which is important because `RESTART`
//! re-executes the server and must re-read a possibly changed file.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::fs;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use crate::engine::sysvar::meta::DataType;
use crate::engine::sysvar::value::SysVarValue;

pub const DEFAULT_PORT: u16 = 8738;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError {
    message: String,
}

impl ConfigError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ConfigError {}

#[derive(Debug, Clone)]
pub struct StartupSysVarAssignment {
    pub name: String,
    pub value: SysVarValue,
    pub source_path: Option<PathBuf>,
    pub apply: bool,
}

#[derive(Debug, Clone)]
pub struct StartupConfig {
    pub config_path: Option<PathBuf>,
    pub warnings: Vec<String>,
    pub sysvars: Vec<StartupSysVarAssignment>,
    pub help: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Group {
    Mysqld,
    Wb,
    Ignored,
}

#[derive(Debug, Clone)]
struct Entry {
    group: Group,
    key: String,
    value: String,
    line: usize,
}

#[derive(Debug, Clone, Copy)]
enum OptionKind {
    Bool,
    U16,
    U32,
    U64,
    U64Range(u64, u64),
    Bytes,
    BytesRange(u64, u64),
    Mebibytes,
    NonNegativeFloat,
    LogOutput,
    IpAddr,
    SocketAddr,
    String,
    NonEmpty,
    Enum(&'static [&'static str]),
    Removed(&'static str),
}

#[derive(Debug, Clone, Copy)]
struct OptionSpec {
    name: &'static str,
    env: &'static str,
    kind: OptionKind,
    aliases: &'static [&'static str],
    cli: bool,
    sensitive: bool,
}

macro_rules! spec {
    (cli, $name:literal, $env:literal, $kind:expr) => {
        OptionSpec {
            cli: true,
            ..spec!($name, $env, $kind)
        }
    };
    ($name:literal, $env:literal, $kind:expr) => {
        OptionSpec {
            name: $name,
            env: $env,
            kind: $kind,
            aliases: &[],
            cli: false,
            sensitive: false,
        }
    };
}

// Deliberately explicit: adding a new WB_* variable elsewhere does not make
// it a supported option-file setting.  Registered GLOBAL sysvars are handled
// separately below, using their registry metadata as the whitelist.
static OPTION_SPECS: &[OptionSpec] = &[
    spec!(
        "workload_priority_enabled",
        "WB_WORKLOAD_PRIORITY_ENABLED",
        OptionKind::Bool
    ),
    spec!(
        "workload_high_cost_limit",
        "WB_WORKLOAD_HIGH_COST_LIMIT",
        OptionKind::NonNegativeFloat
    ),
    spec!(
        "workload_normal_cost_limit",
        "WB_WORKLOAD_NORMAL_COST_LIMIT",
        OptionKind::NonNegativeFloat
    ),
    spec!(
        "startup_log_detail",
        "WB_STARTUP_LOG_DETAIL",
        OptionKind::Enum(&["summary", "debug"])
    ),
    spec!(cli, "mcp_enabled", "WB_MCP_ENABLED", OptionKind::Bool),
    spec!(
        cli,
        "mcp_max_inflight",
        "WB_MCP_MAX_INFLIGHT",
        OptionKind::U64Range(1, 1073741824)
    ),
    spec!(
        cli,
        "mcp_max_result_rows",
        "WB_MCP_MAX_RESULT_ROWS",
        OptionKind::U64Range(1, 1073741824)
    ),
    spec!(
        cli,
        "mcp_max_result_bytes",
        "WB_MCP_MAX_RESULT_BYTES",
        OptionKind::U64Range(8192, 1073741824)
    ),
    spec!(
        cli,
        "mcp_allowed_origins",
        "WB_MCP_ALLOWED_ORIGINS",
        OptionKind::String
    ),
    spec!(cli, "rest_enabled", "WB_REST_ENABLED", OptionKind::Bool),
    spec!(cli, "rest_host", "WB_REST_HOST", OptionKind::IpAddr),
    spec!(cli, "rest_port", "WB_REST_PORT", OptionKind::U16),
    spec!(
        cli,
        "rest_tls_mode",
        "WB_REST_TLS_MODE",
        OptionKind::Enum(&["required", "disabled"])
    ),
    spec!(
        cli,
        "rest_loopback_http_addr",
        "WB_REST_LOOPBACK_HTTP_ADDR",
        OptionKind::SocketAddr
    ),
    spec!(
        cli,
        "rest_ssl_cert",
        "WB_REST_SSL_CERT",
        OptionKind::NonEmpty
    ),
    spec!(cli, "rest_ssl_key", "WB_REST_SSL_KEY", OptionKind::NonEmpty),
    spec!(
        cli,
        "rest_previous_keys_file",
        "WB_REST_PREVIOUS_KEYS_FILE",
        OptionKind::NonEmpty
    ),
    spec!(
        cli,
        "rest_max_connections",
        "WB_REST_MAX_CONNECTIONS",
        OptionKind::U64Range(1, 1073741824)
    ),
    spec!(
        cli,
        "rest_max_sessions",
        "WB_REST_MAX_SESSIONS",
        OptionKind::U64Range(1, 1073741824)
    ),
    spec!(
        cli,
        "rest_max_sessions_per_key",
        "WB_REST_MAX_SESSIONS_PER_KEY",
        OptionKind::U64Range(1, 1073741824)
    ),
    spec!(
        cli,
        "rest_max_inflight",
        "WB_REST_MAX_INFLIGHT",
        OptionKind::U64Range(1, 1073741824)
    ),
    spec!(
        cli,
        "rest_max_request_bytes",
        "WB_REST_MAX_REQUEST_BYTES",
        OptionKind::U64Range(1, 1073741824)
    ),
    spec!(
        cli,
        "rest_max_header_bytes",
        "WB_REST_MAX_HEADER_BYTES",
        OptionKind::U64Range(1, 1073741824)
    ),
    spec!(
        cli,
        "rest_max_json_response_bytes",
        "WB_REST_MAX_JSON_RESPONSE_BYTES",
        OptionKind::U64Range(1, 1073741824)
    ),
    spec!(
        cli,
        "rest_memory_limit_mb",
        "WB_REST_MEMORY_LIMIT_MB",
        OptionKind::U64Range(1, 1073741824)
    ),
    spec!(
        cli,
        "rest_default_timeout_ms",
        "WB_REST_DEFAULT_TIMEOUT_MS",
        OptionKind::U64Range(1, 1073741824)
    ),
    spec!(
        cli,
        "rest_max_timeout_ms",
        "WB_REST_MAX_TIMEOUT_MS",
        OptionKind::U64Range(1, 1073741824)
    ),
    spec!(
        cli,
        "rest_session_idle_timeout_ms",
        "WB_REST_SESSION_IDLE_TIMEOUT_MS",
        OptionKind::U64Range(1, 1073741824)
    ),
    spec!(
        cli,
        "rest_transaction_idle_timeout_ms",
        "WB_REST_TRANSACTION_IDLE_TIMEOUT_MS",
        OptionKind::U64Range(1, 1073741824)
    ),
    spec!(cli, "http_enabled", "WB_HTTP_ENABLED", OptionKind::Bool),
    spec!(
        cli,
        "http_local_config",
        "WB_HTTP_LOCAL_CONFIG",
        OptionKind::String
    ),
    spec!(
        cli,
        "http_max_inflight",
        "WB_HTTP_MAX_INFLIGHT",
        OptionKind::U64Range(1, 256)
    ),
    spec!(
        cli,
        "http_max_queue",
        "WB_HTTP_MAX_QUEUE",
        OptionKind::U64Range(1, 4096)
    ),
    spec!(
        cli,
        "http_memory_limit_mb",
        "WB_HTTP_MEMORY_LIMIT_MB",
        OptionKind::U64Range(1, 65536)
    ),
    spec!(
        "http_max_request_bytes",
        "WB_HTTP_MAX_REQUEST_BYTES",
        OptionKind::U64Range(1, 67108864)
    ),
    spec!(
        "http_max_response_bytes",
        "WB_HTTP_MAX_RESPONSE_BYTES",
        OptionKind::U64Range(1, 67108864)
    ),
    spec!(
        "http_max_header_bytes",
        "WB_HTTP_MAX_HEADER_BYTES",
        OptionKind::U64Range(1, 1048576)
    ),
    spec!(
        "http_max_calls_per_statement",
        "WB_HTTP_MAX_CALLS_PER_STATEMENT",
        OptionKind::U64Range(1, 1000000)
    ),
    spec!("ai_enabled", "WB_AI_ENABLED", OptionKind::Bool),
    spec!("ai_local_config", "WB_AI_LOCAL_CONFIG", OptionKind::String),
    spec!(
        "ai_max_inflight",
        "WB_AI_MAX_INFLIGHT",
        OptionKind::U64Range(1, 256)
    ),
    spec!(
        "ai_max_queue",
        "WB_AI_MAX_QUEUE",
        OptionKind::U64Range(1, 4096)
    ),
    spec!(
        "ai_memory_limit_mb",
        "WB_AI_MEMORY_LIMIT_MB",
        OptionKind::U64Range(1, 65536)
    ),
    spec!(cli, "init_connect", "WB_INIT_CONNECT", OptionKind::String),
    OptionSpec {
        name: "host",
        env: "WB_HOST",
        kind: OptionKind::IpAddr,
        aliases: &["bind_address"],
        cli: true,
        sensitive: false,
    },
    spec!(cli, "port", "WB_PORT", OptionKind::U64Range(1, 65535)),
    OptionSpec {
        name: "data_dir",
        env: "WB_DATA_DIR",
        kind: OptionKind::NonEmpty,
        aliases: &["datadir"],
        cli: true,
        sensitive: false,
    },
    spec!(cli, "slow_sql_ms", "WB_SLOW_SQL_MS", OptionKind::U64),
    OptionSpec {
        name: "ssl_cert",
        env: "WB_SSL_CERT",
        kind: OptionKind::NonEmpty,
        aliases: &["ssl_certificate"],
        cli: true,
        sensitive: false,
    },
    OptionSpec {
        name: "ssl_key",
        env: "WB_SSL_KEY",
        kind: OptionKind::NonEmpty,
        aliases: &[],
        cli: true,
        sensitive: true,
    },
    spec!("ssl_ca", "WB_SSL_CA", OptionKind::NonEmpty),
    spec!(
        cli,
        "ssl_mode",
        "WB_SSL_MODE",
        OptionKind::Enum(&[
            "auto", "on", "enabled", "enable", "disabled", "disable", "off", "0", "false",
        ])
    ),
    spec!(cli, "general_log", "WB_GENERAL_LOG", OptionKind::Bool),
    spec!(
        cli,
        "general_log_file",
        "WB_GENERAL_LOG_FILE",
        OptionKind::NonEmpty
    ),
    spec!(cli, "slow_query_log", "WB_SLOW_QUERY_LOG", OptionKind::Bool),
    spec!(
        cli,
        "slow_query_log_file",
        "WB_SLOW_QUERY_LOG_FILE",
        OptionKind::NonEmpty
    ),
    spec!(cli, "log_output", "WB_LOG_OUTPUT", OptionKind::LogOutput),
    spec!(
        cli,
        "long_query_time",
        "WB_LONG_QUERY_TIME",
        OptionKind::NonNegativeFloat
    ),
    spec!(
        cli,
        "min_examined_row_limit",
        "WB_MIN_EXAMINED_ROW_LIMIT",
        OptionKind::U64
    ),
    spec!(
        cli,
        "log_slow_admin_statements",
        "WB_LOG_SLOW_ADMIN_STATEMENTS",
        OptionKind::Bool
    ),
    spec!(
        cli,
        "log_queries_not_using_indexes",
        "WB_LOG_QUERIES_NOT_USING_INDEXES",
        OptionKind::Bool
    ),
    spec!(cli, "log_error", "WB_LOG_ERROR", OptionKind::NonEmpty),
    spec!(
        cli,
        "log_error_verbosity",
        "WB_LOG_ERROR_VERBOSITY",
        OptionKind::U64Range(1, 3)
    ),
    spec!(
        cli,
        "log_timestamps",
        "WB_LOG_TIMESTAMPS",
        OptionKind::Enum(&["UTC", "SYSTEM"])
    ),
    spec!(cli, "log_bin", "WB_LOG_BIN", OptionKind::Bool),
    spec!(cli, "server_id", "WB_SERVER_ID", OptionKind::U32),
    spec!(cli, "server_uuid", "WB_SERVER_UUID", OptionKind::NonEmpty),
    spec!(
        cli,
        "binlog_base_name",
        "WB_BINLOG_BASE_NAME",
        OptionKind::NonEmpty
    ),
    spec!(
        cli,
        "binlog_checksum",
        "WB_BINLOG_CHECKSUM",
        OptionKind::Enum(&["CRC32", "NONE", "OFF"])
    ),
    spec!(
        cli,
        "binlog_retention_hours",
        "WB_BINLOG_RETENTION_HOURS",
        OptionKind::U64
    ),
    spec!(
        cli,
        "binlog_retention_bytes",
        "WB_BINLOG_RETENTION_BYTES",
        OptionKind::Bytes
    ),
    spec!(
        cli,
        "log_replica_updates",
        "WB_LOG_REPLICA_UPDATES",
        OptionKind::Bool
    ),
    spec!(cli, "sync_binlog", "WB_SYNC_BINLOG", OptionKind::U64),
    spec!(
        cli,
        "binlog_rotate_bytes",
        "WB_BINLOG_ROTATE_BYTES",
        OptionKind::Bytes
    ),
    OptionSpec {
        name: "tokio_workers",
        env: "WB_TOKIO_WORKERS",
        kind: OptionKind::U64Range(1, 1024),
        aliases: &[],
        cli: false,
        sensitive: false,
    },
    OptionSpec {
        name: "tokio_affinity",
        env: "WB_TOKIO_AFFINITY",
        kind: OptionKind::Enum(&["auto", "off"]),
        aliases: &[],
        cli: false,
        sensitive: false,
    },
    OptionSpec {
        name: "event_workers",
        env: "WB_EVENT_WORKERS",
        kind: OptionKind::U64Range(1, 32),
        aliases: &[],
        cli: false,
        sensitive: false,
    },
    OptionSpec {
        name: "thread_qos",
        env: "WB_THREAD_QOS",
        kind: OptionKind::Enum(&["interactive", "initiated"]),
        aliases: &[],
        cli: false,
        sensitive: false,
    },
    spec!(
        "durability",
        "WB_DURABILITY",
        OptionKind::Enum(&["strict", "relaxed", "memory"])
    ),
    spec!("redo_enabled", "WB_REDO_ENABLED", OptionKind::Bool),
    OptionSpec {
        name: "zone_map_enabled",
        env: "WB_ZONE_MAP_ENABLED",
        aliases: &["wb_zone_map_enabled"],
        kind: OptionKind::Bool,
        cli: false,
        sensitive: false,
    },
    OptionSpec {
        name: "wal_sync_method",
        env: "WB_WAL_SYNC_METHOD",
        kind: OptionKind::Enum(&["fdatasync", "fsync", "fullfsync", "barrierfsync", "nosync"]),
        aliases: &["wb_wal_sync_method"],
        cli: false,
        sensitive: false,
    },
    OptionSpec {
        name: "wal_write_buffer_bytes",
        env: "WB_WAL_WRITE_BUFFER_BYTES",
        kind: OptionKind::BytesRange(0, crate::wal::MAX_WAL_WRITE_BUFFER_BYTES),
        aliases: &["wb_wal_write_buffer_bytes"],
        cli: false,
        sensitive: false,
    },
    OptionSpec {
        name: "wal_segment_bytes",
        env: "WB_WAL_SEGMENT_BYTES",
        kind: OptionKind::Bytes,
        aliases: &["wb_wal_segment_bytes"],
        cli: false,
        sensitive: false,
    },
    spec!(
        "disk_recovery_reserve_bytes",
        "WB_DISK_RECOVERY_RESERVE_BYTES",
        OptionKind::Bytes
    ),
    spec!(
        "disk_write_min_free_bytes",
        "WB_DISK_WRITE_MIN_FREE_BYTES",
        OptionKind::Bytes
    ),
    spec!(
        "checkpoint_interval_ms",
        "WB_CHECKPOINT_INTERVAL_MS",
        OptionKind::U64
    ),
    OptionSpec {
        name: "checkpoint_wal_bytes",
        env: "WB_CHECKPOINT_WAL_BYTES",
        kind: OptionKind::Bytes,
        aliases: &["wb_checkpoint_wal_bytes"],
        cli: false,
        sensitive: false,
    },
    spec!("lock_wait_ms", "WB_LOCK_WAIT_MS", OptionKind::U64),
    OptionSpec {
        name: "group_commit_us",
        env: "WB_GROUP_COMMIT_US",
        kind: OptionKind::U64,
        aliases: &["wb_group_commit_us"],
        cli: false,
        sensitive: false,
    },
    OptionSpec {
        name: "group_commit_adaptive",
        env: "WB_GROUP_COMMIT_ADAPTIVE",
        kind: OptionKind::Bool,
        aliases: &["wb_group_commit_adaptive"],
        cli: false,
        sensitive: false,
    },
    OptionSpec {
        name: "memory_target",
        env: "WB_MEMORY_TARGET",
        kind: OptionKind::Mebibytes,
        aliases: &["wb_memory_target_mb"],
        cli: false,
        sensitive: false,
    },
    OptionSpec {
        name: "executor_memory_target",
        env: "WB_EXECUTOR_MEMORY_TARGET",
        kind: OptionKind::Mebibytes,
        aliases: &["wb_executor_memory_target_mb"],
        cli: false,
        sensitive: false,
    },
    spec!(
        "executor_memory_pct",
        "WB_EXECUTOR_MEMORY_PCT",
        OptionKind::U64Range(1, 100)
    ),
    OptionSpec {
        name: "buffer_pool_pages",
        env: "WB_BUFFER_POOL_PAGES",
        kind: OptionKind::U64,
        aliases: &["wb_buffer_pool_pages"],
        cli: false,
        sensitive: false,
    },
    spec!(
        "buffer_pool_pct",
        "WB_BUFFER_POOL_PCT",
        OptionKind::U64Range(1, 100)
    ),
    spec!(
        "buffer_pool_io_threads",
        "WB_BUFFER_POOL_IO_THREADS",
        OptionKind::U64
    ),
    spec!(
        "buffer_pool_decoded_cache",
        "WB_BUFFER_POOL_DECODED_CACHE",
        OptionKind::Removed("decoded cache has been removed")
    ),
    spec!(
        "buffer_pool_decoded_cache_max_pct",
        "WB_BUFFER_POOL_DECODED_CACHE_MAX_PCT",
        OptionKind::Removed("decoded cache has been removed")
    ),
    OptionSpec {
        name: "buffer_pool_prefetch_pages",
        env: "WB_BUFFER_POOL_PREFETCH_PAGES",
        kind: OptionKind::U64,
        aliases: &["wb_buffer_pool_prefetch_pages"],
        cli: false,
        sensitive: false,
    },
    OptionSpec {
        name: "buffer_pool_small_scan_pct",
        env: "WB_BUFFER_POOL_SMALL_SCAN_PCT",
        kind: OptionKind::U64Range(0, 100),
        aliases: &["wb_buffer_pool_small_scan_pct"],
        cli: false,
        sensitive: false,
    },
    spec!(
        "buffer_pool_file_cache_max",
        "WB_BUFFER_POOL_FILE_CACHE_MAX",
        OptionKind::U64
    ),
    OptionSpec {
        name: "undo_retention_ms",
        env: "WB_UNDO_RETENTION_MS",
        kind: OptionKind::U64,
        aliases: &["wb_undo_retention_ms"],
        cli: false,
        sensitive: false,
    },
    OptionSpec {
        name: "recyclebin",
        env: "WB_RECYCLEBIN",
        kind: OptionKind::Bool,
        aliases: &["wb_recyclebin"],
        cli: false,
        sensitive: false,
    },
    OptionSpec {
        name: "recyclebin_retention_seconds",
        env: "WB_RECYCLEBIN_RETENTION_SECONDS",
        kind: OptionKind::U64Range(1, 31_536_000),
        aliases: &["wb_recyclebin_retention_seconds"],
        cli: false,
        sensitive: false,
    },
    OptionSpec {
        name: "recyclebin_min_free_pct",
        env: "WB_RECYCLEBIN_MIN_FREE_PCT",
        kind: OptionKind::U64Range(0, 89),
        aliases: &["wb_recyclebin_min_free_pct"],
        cli: false,
        sensitive: false,
    },
    OptionSpec {
        name: "recyclebin_target_free_pct",
        env: "WB_RECYCLEBIN_TARGET_FREE_PCT",
        kind: OptionKind::U64Range(1, 90),
        aliases: &["wb_recyclebin_target_free_pct"],
        cli: false,
        sensitive: false,
    },
    OptionSpec {
        name: "recyclebin_gc_interval_ms",
        env: "WB_RECYCLEBIN_GC_INTERVAL_MS",
        kind: OptionKind::U64Range(1000, 3_600_000),
        aliases: &["wb_recyclebin_gc_interval_ms"],
        cli: false,
        sensitive: false,
    },
    OptionSpec {
        name: "undo_segment_bytes",
        env: "WB_UNDO_SEGMENT_BYTES",
        kind: OptionKind::Bytes,
        aliases: &["wb_undo_segment_bytes"],
        cli: false,
        sensitive: false,
    },
    OptionSpec {
        name: "undo_purge_interval_ms",
        env: "WB_UNDO_PURGE_INTERVAL_MS",
        kind: OptionKind::U64,
        aliases: &["wb_undo_purge_interval_ms"],
        cli: false,
        sensitive: false,
    },
    OptionSpec {
        name: "undo_purge_batch_records",
        env: "WB_UNDO_PURGE_BATCH_RECORDS",
        kind: OptionKind::U64Range(1, u64::MAX),
        aliases: &["wb_undo_purge_batch_records"],
        cli: false,
        sensitive: false,
    },
    OptionSpec {
        name: "undo_tablespace_max_bytes",
        env: "WB_UNDO_TABLESPACE_MAX_BYTES",
        kind: OptionKind::Bytes,
        aliases: &["wb_undo_tablespace_max_bytes"],
        cli: false,
        sensitive: false,
    },
    spec!(
        "undo_mem_soft_limit",
        "WB_UNDO_MEM_SOFT_LIMIT",
        OptionKind::Bytes
    ),
    OptionSpec {
        name: "undo_txn_max_bytes",
        env: "WB_UNDO_TXN_MAX_BYTES",
        kind: OptionKind::Bytes,
        aliases: &["wb_undo_txn_max_bytes"],
        cli: false,
        sensitive: false,
    },
    OptionSpec {
        name: "undo_retention_guarantee",
        env: "WB_UNDO_RETENTION_GUARANTEE",
        kind: OptionKind::Bool,
        aliases: &["wb_undo_retention_guarantee"],
        cli: false,
        sensitive: false,
    },
    spec!("parallel_degree", "WB_PARALLEL_DEGREE", OptionKind::U64),
    spec!(
        "parallel_threshold_rows",
        "WB_PARALLEL_THRESHOLD_ROWS",
        OptionKind::U64
    ),
    spec!(
        "parallel_min_pages",
        "WB_PARALLEL_MIN_PAGES",
        OptionKind::U64
    ),
    spec!("parallel_disable", "WB_PARALLEL_DISABLE", OptionKind::Bool),
    spec!(
        "vectorized",
        "WB_VECTORIZED",
        OptionKind::Enum(&["off", "on", "auto"])
    ),
    spec!("plan_cache", "WB_PLAN_CACHE", OptionKind::Bool),
    spec!("hnsw_query_memo", "WB_HNSW_QUERY_MEMO", OptionKind::Bool),
    OptionSpec {
        name: "query_mem_limit_mb",
        env: "WB_QUERY_MEM_LIMIT_MB",
        kind: OptionKind::Mebibytes,
        aliases: &["wb_query_mem_limit_mb"],
        cli: false,
        sensitive: false,
    },
    spec!(
        "query_mem_quota_pct",
        "WB_QUERY_MEM_QUOTA_PCT",
        OptionKind::U64Range(1, 100)
    ),
    OptionSpec {
        name: "process_mem_limit_mb",
        env: "WB_PROCESS_MEM_LIMIT_MB",
        kind: OptionKind::Mebibytes,
        aliases: &["wb_process_mem_limit_mb"],
        cli: false,
        sensitive: false,
    },
    OptionSpec {
        name: "idle_memory_reclaim",
        env: "WB_IDLE_MEMORY_RECLAIM",
        kind: OptionKind::Bool,
        aliases: &["wb_idle_memory_reclaim"],
        cli: false,
        sensitive: false,
    },
    spec!(
        "session_temp_table_limit",
        "WB_SESSION_TEMP_TABLE_LIMIT",
        OptionKind::U64
    ),
    spec!(
        "session_temp_storage_limit_bytes",
        "WB_SESSION_TEMP_STORAGE_LIMIT",
        OptionKind::U64
    ),
    spec!(
        "session_temp_undo_limit_bytes",
        "WB_SESSION_TEMP_UNDO_LIMIT",
        OptionKind::U64
    ),
    spec!(
        "temp_disk_limit_bytes",
        "WB_TEMP_DISK_LIMIT",
        OptionKind::U64
    ),
    spec!(
        "temp_file_limit_per_query_bytes",
        "WB_TEMP_FILE_LIMIT_PER_QUERY",
        OptionKind::U64
    ),
    spec!(
        "temp_disk_reserve_pct",
        "WB_TEMP_DISK_RESERVE_PCT",
        OptionKind::U64Range(0, 90)
    ),
    spec!(
        "work_area_oversubscribe_pct",
        "WB_WORK_AREA_OVERSUBSCRIBE_PCT",
        OptionKind::U64Range(100, 100_000)
    ),
    OptionSpec {
        name: "hash_join_mem_limit_mb",
        env: "WB_HASH_JOIN_MEM_LIMIT_MB",
        kind: OptionKind::Mebibytes,
        aliases: &["wb_hash_join_mem_limit_mb"],
        cli: false,
        sensitive: false,
    },
    spec!(
        "hash_join_grace_partitions",
        "WB_HASH_JOIN_GRACE_PARTITIONS",
        OptionKind::U64Range(2, 256)
    ),
    spec!(
        "hash_join_grace_max_depth",
        "WB_HASH_JOIN_GRACE_MAX_DEPTH",
        OptionKind::U64Range(1, 8)
    ),
    spec!(
        "hash_join_parallelism",
        "WB_HASH_JOIN_PARALLELISM",
        OptionKind::U64Range(1, 64)
    ),
    spec!(
        "hash_join_work_area",
        "WB_HASH_JOIN_WORK_AREA",
        OptionKind::Bool
    ),
    spec!(
        "hash_join_fallback",
        "WB_HASH_JOIN_FALLBACK",
        OptionKind::Enum(&["chunked", "error"])
    ),
    spec!(
        "vector_storage",
        "WB_VECTOR_STORAGE",
        OptionKind::Enum(&["paged", "memory"])
    ),
    spec!(
        "max_connections",
        "WB_MAX_CONNECTIONS",
        OptionKind::U64Range(1, 1_000_000)
    ),
    spec!(
        "max_allowed_packet",
        "WB_MAX_ALLOWED_PACKET",
        OptionKind::BytesRange(1024, 1024 * 1024 * 1024)
    ),
    spec!("open_files_limit", "WB_OPEN_FILES_LIMIT", OptionKind::U64),
    spec!("listen_backlog", "WB_LISTEN_BACKLOG", OptionKind::U64),
    spec!("handshake_timeout", "WB_HANDSHAKE_TIMEOUT", OptionKind::U64),
    OptionSpec {
        name: "root_password",
        env: "WB_ROOT_PASSWORD",
        kind: OptionKind::String,
        aliases: &[],
        cli: false,
        sensitive: true,
    },
    spec!(
        "default_auth_plugin",
        "WB_DEFAULT_AUTH_PLUGIN",
        OptionKind::Enum(&[
            "caching_sha2_password",
            "mysql_native_password",
            "sha256_password"
        ])
    ),
    spec!(
        "repl_source_host",
        "WB_REPL_SOURCE_HOST",
        OptionKind::NonEmpty
    ),
    spec!("repl_source_port", "WB_REPL_SOURCE_PORT", OptionKind::U16),
    spec!("repl_user", "WB_REPL_USER", OptionKind::NonEmpty),
    OptionSpec {
        name: "repl_password",
        env: "WB_REPL_PASSWORD",
        kind: OptionKind::String,
        aliases: &[],
        cli: false,
        sensitive: true,
    },
    spec!(
        "repl_source_log_file",
        "WB_REPL_SOURCE_LOG_FILE",
        OptionKind::String
    ),
    spec!(
        "repl_source_log_pos",
        "WB_REPL_SOURCE_LOG_POS",
        OptionKind::U64
    ),
    spec!("repl_server_id", "WB_REPL_SERVER_ID", OptionKind::U32),
    spec!(
        "repl_auto_position",
        "WB_REPL_AUTO_POSITION",
        OptionKind::Bool
    ),
    spec!(
        "repl_connect_retry_ms",
        "WB_REPL_CONNECT_RETRY_MS",
        OptionKind::U64
    ),
    spec!(
        "repl_relay_sync_txns",
        "WB_REPL_RELAY_SYNC_TXNS",
        OptionKind::U64Range(1, 1_000_000)
    ),
    spec!(
        "repl_relay_sync_interval_ms",
        "WB_REPL_RELAY_SYNC_INTERVAL_MS",
        OptionKind::U64Range(1, 60_000)
    ),
    spec!(
        "repl_progress_sync_txns",
        "WB_REPL_PROGRESS_SYNC_TXNS",
        OptionKind::U64Range(1, 1_000_000)
    ),
    spec!(
        "repl_progress_sync_interval_ms",
        "WB_REPL_PROGRESS_SYNC_INTERVAL_MS",
        OptionKind::U64Range(1, 60_000)
    ),
    spec!(
        "repl_apply_batch_txns",
        "WB_REPL_APPLY_BATCH_TXNS",
        OptionKind::U64Range(1, 1_000_000)
    ),
    spec!(
        "repl_apply_batch_bytes",
        "WB_REPL_APPLY_BATCH_BYTES",
        OptionKind::BytesRange(1, 1_099_511_627_776)
    ),
    spec!("repl_do_db", "WB_REPL_DO_DB", OptionKind::String),
    spec!("repl_ignore_db", "WB_REPL_IGNORE_DB", OptionKind::String),
    spec!("repl_channel", "WB_REPL_CHANNEL", OptionKind::String),
    spec!(
        "repl_ssl_mode",
        "WB_REPL_SSL_MODE",
        OptionKind::Enum(&[
            "DISABLED",
            "PREFERRED",
            "REQUIRED",
            "VERIFY_CA",
            "VERIFY_IDENTITY"
        ])
    ),
    spec!("repl_ssl_ca", "WB_REPL_SSL_CA", OptionKind::NonEmpty),
    spec!("repl_ssl_cert", "WB_REPL_SSL_CERT", OptionKind::NonEmpty),
    OptionSpec {
        name: "repl_ssl_key",
        env: "WB_REPL_SSL_KEY",
        kind: OptionKind::NonEmpty,
        aliases: &[],
        cli: false,
        sensitive: true,
    },
    spec!("repl_ssl_cipher", "WB_REPL_SSL_CIPHER", OptionKind::String),
    spec!("repl_auto_start", "WB_REPL_AUTO_START", OptionKind::Bool),
    spec!(
        "repl_require_secure_transport",
        "WB_REPL_REQUIRE_SECURE_TRANSPORT",
        OptionKind::Bool
    ),
    spec!(
        "repl_mode",
        "WB_REPL_MODE",
        OptionKind::Enum(&[
            "async",
            "asynchronous",
            "semi_sync",
            "semisync",
            "semi-sync"
        ])
    ),
    spec!(
        "role",
        "WB_ROLE",
        OptionKind::Enum(&[
            "standalone",
            "auto",
            "master",
            "primary",
            "replica",
            "secondary",
            "slave"
        ])
    ),
    spec!(
        "sequence_sync_policy",
        "WB_SEQUENCE_SYNC_POLICY",
        OptionKind::Enum(&["local", "remote_apply"])
    ),
    spec!(
        "sequence_sync_replicas",
        "WB_SEQUENCE_SYNC_REPLICAS",
        OptionKind::NonEmpty
    ),
    spec!(
        "sequence_wal_batch",
        "WB_SEQUENCE_WAL_BATCH",
        OptionKind::U64Range(1, i64::MAX as u64)
    ),
    spec!("repl_bind_host", "WB_REPL_BIND_HOST", OptionKind::NonEmpty),
    spec!(
        "repl_master_host",
        "WB_REPL_MASTER_HOST",
        OptionKind::NonEmpty
    ),
    spec!("repl_master_port", "WB_REPL_MASTER_PORT", OptionKind::U16),
    spec!("repl_port", "WB_REPL_PORT", OptionKind::U16),
    spec!(
        "repl_semi_sync_timeout_ms",
        "WB_REPL_SEMI_SYNC_TIMEOUT_MS",
        OptionKind::U64
    ),
    spec!(
        "repl_semi_sync_wait_count",
        "WB_REPL_SEMI_SYNC_WAIT_COUNT",
        OptionKind::U64
    ),
    spec!("repl_heartbeat_ms", "WB_REPL_HEARTBEAT_MS", OptionKind::U64),
    spec!("repl_reconnect_ms", "WB_REPL_RECONNECT_MS", OptionKind::U64),
    spec!("repl_chunk_bytes", "WB_REPL_CHUNK_BYTES", OptionKind::Bytes),
    spec!(
        "repl_slot_timeout_ms",
        "WB_REPL_SLOT_TIMEOUT_MS",
        OptionKind::U64
    ),
    spec!(
        "repl_max_inflight_bytes",
        "WB_REPL_MAX_INFLIGHT_BYTES",
        OptionKind::Bytes
    ),
    spec!(
        "repl_max_retained_bytes",
        "WB_REPL_MAX_RETAINED_BYTES",
        OptionKind::Bytes
    ),
    spec!(
        "repl_tls_mode",
        "WB_REPL_TLS_MODE",
        OptionKind::Enum(&["auto", "disabled", "verify_identity"])
    ),
    spec!("repl_tls_ca", "WB_REPL_TLS_CA", OptionKind::NonEmpty),
    spec!("repl_tls_cert", "WB_REPL_TLS_CERT", OptionKind::NonEmpty),
    OptionSpec {
        name: "repl_tls_key",
        env: "WB_REPL_TLS_KEY",
        kind: OptionKind::NonEmpty,
        aliases: &[],
        cli: false,
        sensitive: true,
    },
    spec!(
        "repl_tls_server_name",
        "WB_REPL_TLS_SERVER_NAME",
        OptionKind::NonEmpty
    ),
    spec!(
        "repl_max_connections",
        "WB_REPL_MAX_CONNECTIONS",
        OptionKind::U64
    ),
    spec!(
        "repl_max_base_backups",
        "WB_REPL_MAX_BASE_BACKUPS",
        OptionKind::U64
    ),
    spec!(
        "repl_apply_queue_bytes",
        "WB_REPL_APPLY_QUEUE_BYTES",
        OptionKind::Bytes
    ),
    spec!(
        "repl_bootstrap_max_attempts",
        "WB_REPL_BOOTSTRAP_MAX_ATTEMPTS",
        OptionKind::U32
    ),
    spec!(
        "repl_base_backup_drain_ms",
        "WB_REPL_BASE_BACKUP_DRAIN_MS",
        OptionKind::U64
    ),
    spec!(
        "repl_base_backup_disk_reserve_pct",
        "WB_REPL_BASE_BACKUP_DISK_RESERVE_PCT",
        OptionKind::U64
    ),
    spec!(
        cli,
        "backup_repository",
        "WB_BACKUP_REPOSITORY",
        OptionKind::NonEmpty
    ),
    spec!(cli, "base", "WB_BACKUP_BASE", OptionKind::NonEmpty),
    spec!(
        cli,
        "runtime_dir",
        "WB_BACKUP_RUNTIME_DIR",
        OptionKind::NonEmpty
    ),
    spec!(
        "backup_workers",
        "WB_BACKUP_WORKERS",
        OptionKind::U64Range(1, 8)
    ),
    spec!(
        "backup_queue_capacity",
        "WB_BACKUP_QUEUE_CAPACITY",
        OptionKind::U64Range(1, 256)
    ),
    spec!(
        "backup_copy_threads",
        "WB_BACKUP_COPY_THREADS",
        OptionKind::U64Range(1, 64)
    ),
    spec!(
        "backup_open_files",
        "WB_BACKUP_OPEN_FILES",
        OptionKind::U64Range(16, 4096)
    ),
    spec!(
        "backup_bandwidth_bytes_per_sec",
        "WB_BACKUP_BANDWIDTH_BYTES_PER_SEC",
        OptionKind::U64
    ),
    spec!(
        "backup_chunk_memory_bytes",
        "WB_BACKUP_CHUNK_MEMORY_BYTES",
        OptionKind::U64Range(8 << 20, 1 << 30)
    ),
    spec!(
        "backup_spool_limit_bytes",
        "WB_BACKUP_SPOOL_LIMIT_BYTES",
        OptionKind::U64Range(4 << 20, u64::MAX)
    ),
    spec!(
        "backup_foreground_commit_target_us",
        "WB_BACKUP_FOREGROUND_COMMIT_TARGET_US",
        OptionKind::U64Range(0, 60_000_000)
    ),
    spec!(
        "backup_freeze_budget_ms",
        "WB_BACKUP_FREEZE_BUDGET_MS",
        OptionKind::U64Range(1, 30000)
    ),
    spec!(
        "object_store_config",
        "WB_OBJECT_STORE_CONFIG",
        OptionKind::NonEmpty
    ),
    spec!(
        "backup_remote_spool_dir",
        "WB_BACKUP_REMOTE_SPOOL_DIR",
        OptionKind::NonEmpty
    ),
    OptionSpec {
        name: "backup_key_file",
        env: "WB_BACKUP_KEY_FILE",
        kind: OptionKind::NonEmpty,
        aliases: &[],
        cli: false,
        sensitive: true,
    },
];

static STARTUP_ENVIRONMENT: OnceLock<HashMap<std::ffi::OsString, std::ffi::OsString>> =
    OnceLock::new();

fn startup_environment(
    environment: impl IntoIterator<Item = (std::ffi::OsString, std::ffi::OsString)>,
    overrides: &BTreeMap<String, String>,
) -> HashMap<std::ffi::OsString, std::ffi::OsString> {
    let mut snapshot = environment
        .into_iter()
        .filter(|(key, _)| key.to_str().is_some_and(|key| key.starts_with("WB_")))
        .collect::<HashMap<_, _>>();
    snapshot.extend(
        overrides
            .iter()
            .map(|(key, value)| (key.into(), value.into())),
    );
    snapshot
}

/// Read a stable startup option without mutating the OS environment.
pub fn var(key: &str) -> Result<String, std::env::VarError> {
    if let Some(snapshot) = STARTUP_ENVIRONMENT.get().filter(|_| key.starts_with("WB_")) {
        return snapshot
            .get(std::ffi::OsStr::new(key))
            .ok_or(std::env::VarError::NotPresent)
            .and_then(|value| {
                value
                    .to_str()
                    .map(str::to_owned)
                    .ok_or_else(|| std::env::VarError::NotUnicode(value.clone()))
            });
    }
    std::env::var(key)
}

pub fn var_os(key: &str) -> Option<std::ffi::OsString> {
    if let Some(snapshot) = STARTUP_ENVIRONMENT.get().filter(|_| key.starts_with("WB_")) {
        return snapshot.get(std::ffi::OsStr::new(key)).cloned();
    }
    std::env::var_os(key)
}

/// Parse CLI + the optional file, validate all supported options, and install
/// the immutable startup overlay. Must run before any worker thread starts.
pub fn bootstrap(args: &[String]) -> Result<StartupConfig, ConfigError> {
    let (config_path, help) = scan_config_path(args)?;
    reject_legacy_environment(std::env::vars_os().map(|(key, _)| key))?;
    let entries = match &config_path {
        Some(path) => read_option_file(path)?,
        None => Vec::new(),
    };
    let env = snapshot_environment()?;
    if std::env::var_os("WB_HNSW_QUANTIZE").is_some() {
        return Err(ConfigError::new(
            "WB_HNSW_QUANTIZE was removed; use WITH (quantization=sq8) on each vector index",
        ));
    }
    let mut resolved = resolve_fixed_entries(&entries, &env).map_err(|err| match &config_path {
        Some(path) => ConfigError::new(format!("{}: {err}", path.display())),
        None => err,
    })?;
    apply_cli(args, &mut resolved)?;
    validate_cross_options(&resolved, &env)?;

    // Environment options are process-start configuration too, including
    // absent experimental knobs. Retain their snapshot rather than taking
    // libc's environment lock on each executor capability check. Library
    // callers without bootstrap and thread-local test overrides stay dynamic.
    STARTUP_ENVIRONMENT
        .set(startup_environment(std::env::vars_os(), &resolved))
        .map_err(|_| ConfigError::new("startup configuration was initialized more than once"))?;

    let (mut sysvars, warnings) =
        resolve_sysvar_entries(&entries, &resolved, &env, config_path.as_deref())?;
    let cli_names = args
        .iter()
        .filter_map(|arg| arg.strip_prefix("--"))
        .filter_map(|arg| find_spec(arg.split('=').next().unwrap_or(arg)))
        .map(|(spec, _)| spec.name)
        .collect::<std::collections::HashSet<_>>();
    sysvars.retain(|assignment| assignment.apply || !cli_names.contains(assignment.name.as_str()));
    Ok(StartupConfig {
        config_path,
        warnings,
        sysvars,
        help,
    })
}

fn reject_legacy_environment(
    keys: impl IntoIterator<Item = std::ffi::OsString>,
) -> Result<(), ConfigError> {
    for key in keys {
        if let Some(suffix) = key.to_str().and_then(|key| key.strip_prefix("MYDB_")) {
            return Err(ConfigError::new(format!(
                "environment variable MYDB_{suffix} is no longer supported; use WB_{suffix}"
            )));
        }
    }
    Ok(())
}

fn snapshot_environment() -> Result<BTreeMap<String, String>, ConfigError> {
    let mut env = BTreeMap::new();
    for spec in OPTION_SPECS {
        let Some(raw) = std::env::var_os(spec.env) else {
            continue;
        };
        let value = raw.into_string().map_err(|_| {
            ConfigError::new(format!(
                "environment variable {} is not valid UTF-8",
                spec.env
            ))
        })?;
        env.insert(spec.env.to_string(), value);
    }
    Ok(env)
}

fn scan_config_path(args: &[String]) -> Result<(Option<PathBuf>, bool), ConfigError> {
    let mut path = None;
    let mut help = false;
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        if arg == "--help" || arg == "-h" {
            help = true;
        } else if arg == "--config" {
            let value = args
                .get(i + 1)
                .ok_or_else(|| ConfigError::new("--config requires a file path"))?;
            if value.starts_with("--") {
                return Err(ConfigError::new("--config requires a file path"));
            }
            set_config_path(&mut path, value)?;
            i += 1;
        } else if let Some(value) = arg.strip_prefix("--config=") {
            set_config_path(&mut path, value)?;
        }
        i += 1;
    }
    Ok((path, help))
}

fn set_config_path(target: &mut Option<PathBuf>, raw: &str) -> Result<(), ConfigError> {
    if target.is_some() {
        return Err(ConfigError::new("--config may be specified only once"));
    }
    if raw.is_empty() {
        return Err(ConfigError::new("--config requires a non-empty file path"));
    }
    *target = Some(PathBuf::from(raw));
    Ok(())
}

fn read_option_file(path: &Path) -> Result<Vec<Entry>, ConfigError> {
    let metadata = fs::metadata(path).map_err(|err| {
        ConfigError::new(format!(
            "cannot access configuration file {}: {err}",
            path.display()
        ))
    })?;
    if !metadata.is_file() {
        return Err(ConfigError::new(format!(
            "configuration path {} is not a regular file",
            path.display()
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o022 != 0 {
            return Err(ConfigError::new(format!(
                "configuration file {} is writable by group or others",
                path.display()
            )));
        }
    }
    let bytes = fs::read(path).map_err(|err| {
        ConfigError::new(format!(
            "cannot read configuration file {}: {err}",
            path.display()
        ))
    })?;
    parse_option_file(&bytes, path)
}

fn parse_option_file(bytes: &[u8], path: &Path) -> Result<Vec<Entry>, ConfigError> {
    let text = std::str::from_utf8(bytes).map_err(|err| {
        ConfigError::new(format!(
            "{} is not valid UTF-8 at byte {}",
            path.display(),
            err.valid_up_to()
        ))
    })?;
    let mut group = None;
    let mut entries = Vec::new();
    for (idx, raw_line) in text.lines().enumerate() {
        let line_no = idx + 1;
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if line.starts_with('!') {
            return Err(at(path, line_no, "include directives are not supported"));
        }
        if line.starts_with('[') {
            if !line.ends_with(']') {
                return Err(at(path, line_no, "unterminated option group"));
            }
            let name = line[1..line.len() - 1].trim().to_ascii_lowercase();
            if name.is_empty() {
                return Err(at(path, line_no, "empty option group"));
            }
            group = Some(match name.as_str() {
                "mysqld" => Group::Mysqld,
                "wodenbase" => Group::Wb,
                "mydb" => {
                    return Err(at(
                        path,
                        line_no,
                        "[mydb] is no longer supported; use [wodenbase]",
                    ))
                }
                _ => Group::Ignored,
            });
            continue;
        }
        let Some(current_group) = group else {
            return Err(at(path, line_no, "option appears before any group"));
        };
        if current_group == Group::Ignored {
            continue;
        }
        let (raw_key, raw_value) = split_assignment(line)?;
        let key = normalize_key(raw_key);
        if key.is_empty() {
            return Err(at(path, line_no, "empty option name"));
        }
        let value = parse_value(raw_value).map_err(|message| at(path, line_no, message))?;
        entries.push(Entry {
            group: current_group,
            key,
            value,
            line: line_no,
        });
    }
    Ok(entries)
}

fn split_assignment(line: &str) -> Result<(&str, &str), ConfigError> {
    if let Some(eq) = line.find('=') {
        Ok((line[..eq].trim(), line[eq + 1..].trim()))
    } else {
        Ok((line.trim(), "ON"))
    }
}

fn parse_value(raw: &str) -> Result<String, &'static str> {
    let mut out = String::new();
    let mut quote = None;
    let mut escaped = false;
    for ch in raw.chars() {
        if escaped {
            match ch {
                'b' => out.push('\u{0008}'),
                't' => out.push('\t'),
                'n' => out.push('\n'),
                'r' => out.push('\r'),
                's' => out.push(' '),
                '\\' | '\'' | '"' => out.push(ch),
                other => {
                    out.push('\\');
                    out.push(other);
                }
            }
            escaped = false;
            continue;
        }
        if ch == '\\' {
            escaped = true;
            continue;
        }
        match quote {
            Some(q) if ch == q => quote = None,
            Some(_) => out.push(ch),
            None if ch == '\'' || ch == '"' => quote = Some(ch),
            None if ch == '#' || ch == ';' => break,
            None => out.push(ch),
        }
    }
    if escaped {
        out.push('\\');
    }
    if quote.is_some() {
        return Err("unterminated quoted value");
    }
    Ok(out.trim().to_string())
}

fn resolve_fixed_entries(
    entries: &[Entry],
    env: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>, ConfigError> {
    let mut file_values: HashMap<&'static str, (&Entry, String)> = HashMap::new();
    for wanted_group in [Group::Mysqld, Group::Wb] {
        for entry in entries.iter().filter(|entry| entry.group == wanted_group) {
            let Some((spec, inverted)) = find_spec(&entry.key) else {
                continue;
            };
            let raw = if inverted {
                invert_bool(&entry.value).ok_or_else(|| {
                    ConfigError::new(format!("invalid boolean value for {}", spec.name))
                })?
            } else {
                entry.value.clone()
            };
            let value = validate_spec(spec, &raw)
                .map_err(|message| ConfigError::new(format!("line {}: {message}", entry.line)))?;
            file_values.insert(spec.env, (entry, value));
        }
    }
    let mut resolved = BTreeMap::new();
    for (env_name, (_, value)) in file_values {
        if !env.contains_key(env_name) {
            resolved.insert(env_name.to_string(), value);
        }
    }
    // Environment values override the file and use the same normalized
    // overlay consumed by all downstream parsers.
    for spec in OPTION_SPECS {
        if let Some(raw) = env.get(spec.env) {
            let value = validate_spec(spec, raw).map_err(ConfigError::new)?;
            resolved.insert(spec.env.to_string(), value);
        }
    }
    Ok(resolved)
}

fn apply_cli(args: &[String], resolved: &mut BTreeMap<String, String>) -> Result<(), ConfigError> {
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        if arg == "--help" || arg == "-h" {
            i += 1;
            continue;
        }
        if arg == "--config" {
            i += 2;
            continue;
        }
        if arg.starts_with("--config=") {
            i += 1;
            continue;
        }
        let Some(long) = arg.strip_prefix("--") else {
            return Err(ConfigError::new(format!(
                "unexpected positional argument: {arg}"
            )));
        };
        let (key_raw, inline_value) = match long.split_once('=') {
            Some((key, value)) => (key, Some(value)),
            None => (long, None),
        };
        let key = normalize_key(key_raw);
        let Some((spec, inverted)) = find_spec(&key).filter(|(spec, _)| spec.cli) else {
            return Err(ConfigError::new(format!("unknown argument: --{key_raw}")));
        };
        let raw = if matches!(spec.kind, OptionKind::Bool) && inline_value.is_none() {
            if let Some(value) = args.get(i + 1).filter(|v| parse_bool(v).is_some()) {
                i += 1;
                value.clone()
            } else {
                "ON".to_string()
            }
        } else if let Some(value) = inline_value {
            value.to_string()
        } else {
            let value = args
                .get(i + 1)
                .ok_or_else(|| ConfigError::new(format!("--{} requires a value", key_raw)))?;
            if value.starts_with("--") {
                return Err(ConfigError::new(format!("--{} requires a value", key_raw)));
            }
            i += 1;
            value.clone()
        };
        let raw = if inverted {
            invert_bool(&raw)
                .ok_or_else(|| ConfigError::new(format!("invalid boolean value for --{key_raw}")))?
        } else {
            raw
        };
        let value = validate_spec(spec, &raw).map_err(ConfigError::new)?;
        resolved.insert(spec.env.to_string(), value);
        i += 1;
    }
    Ok(())
}

fn validate_cross_options(
    resolved: &BTreeMap<String, String>,
    env: &BTreeMap<String, String>,
) -> Result<(), ConfigError> {
    let effective = |name: &str| resolved.get(name).or_else(|| env.get(name));
    let workload_number = |name: &str, default| -> Result<f64, ConfigError> {
        effective(name)
            .map(|raw| {
                raw.parse::<f64>()
                    .ok()
                    .filter(|n| n.is_finite() && *n >= 0.0)
                    .ok_or_else(|| {
                        ConfigError::new(format!("{name} must be finite and non-negative"))
                    })
            })
            .unwrap_or(Ok(default))
    };
    let high = workload_number("WB_WORKLOAD_HIGH_COST_LIMIT", 100.0)?;
    let normal = workload_number("WB_WORKLOAD_NORMAL_COST_LIMIT", 10_000.0)?;
    if high >= normal {
        return Err(ConfigError::new(
            "workload_high_cost_limit must be less than workload_normal_cost_limit",
        ));
    }
    let cert = effective("WB_SSL_CERT");
    let key = effective("WB_SSL_KEY");
    if cert.is_some() != key.is_some() {
        return Err(ConfigError::new(
            "ssl_cert and ssl_key must be configured together",
        ));
    }
    let disabled = effective("WB_SSL_MODE")
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "disabled" | "disable" | "off" | "0" | "false"
            )
        })
        .unwrap_or(false);
    if disabled && cert.is_some() {
        return Err(ConfigError::new(
            "ssl_mode=disabled cannot be combined with ssl_cert/ssl_key",
        ));
    }
    let repl_ca = effective("WB_REPL_TLS_CA");
    let repl_cert = effective("WB_REPL_TLS_CERT");
    let repl_key = effective("WB_REPL_TLS_KEY");
    let repl_count = usize::from(repl_ca.is_some())
        + usize::from(repl_cert.is_some())
        + usize::from(repl_key.is_some());
    if repl_count != 0 && repl_count != 3 {
        return Err(ConfigError::new(
            "repl_tls_ca, repl_tls_cert and repl_tls_key must be configured together",
        ));
    }
    Ok(())
}

fn resolve_sysvar_entries(
    entries: &[Entry],
    fixed: &BTreeMap<String, String>,
    env: &BTreeMap<String, String>,
    path: Option<&Path>,
) -> Result<(Vec<StartupSysVarAssignment>, Vec<String>), ConfigError> {
    let registry = crate::engine::sysvar::registry();
    let mut selected: HashMap<String, (&Entry, SysVarValue)> = HashMap::new();
    let mut provenance = HashMap::new();
    let mut warnings = Vec::new();
    for wanted_group in [Group::Mysqld, Group::Wb] {
        for entry in entries.iter().filter(|entry| entry.group == wanted_group) {
            if let Some((spec, _)) = find_spec(&entry.key) {
                if !env.contains_key(spec.env) {
                    if let Some(var) = registry.get(spec.name) {
                        provenance.insert(
                            var.def.name.to_string(),
                            StartupSysVarAssignment {
                                name: var.def.name.into(),
                                value: SysVarValue::String(entry.value.clone()),
                                source_path: path.map(Path::to_path_buf),
                                apply: false,
                            },
                        );
                    }
                }
                continue;
            }
            // A registered `wb_foo` variable may be written either by its
            // formal sysvar name or by the option-file spelling obtained from
            // `WB_FOO` (`foo`).  The registry lookup is the whitelist: this
            // does not expose arbitrary WB_* debug/fault environment knobs.
            let prefixed_name = format!("wb_{}", entry.key);
            let Some(var) = registry
                .get(&entry.key)
                .or_else(|| registry.get(&prefixed_name))
            else {
                let location = path
                    .map(|p| format!("{}:{}", p.display(), entry.line))
                    .unwrap_or_else(|| format!("line {}", entry.line));
                if entry.group == Group::Wb {
                    return Err(ConfigError::new(format!(
                        "{location}: unknown option '{}' in [wodenbase]",
                        entry.key
                    )));
                }
                warnings.push(format!(
                    "{location}: ignoring unsupported [mysqld] option '{}'",
                    entry.key
                ));
                continue;
            };
            if !var.def.scope.allows_global() || var.write.is_none() {
                let location = path
                    .map(|p| format!("{}:{}", p.display(), entry.line))
                    .unwrap_or_else(|| format!("line {}", entry.line));
                let message = format!(
                    "option '{}' cannot be assigned at server startup",
                    entry.key
                );
                if entry.group == Group::Wb {
                    return Err(ConfigError::new(format!("{location}: {message}")));
                }
                warnings.push(format!("{location}: ignoring {message}"));
                continue;
            }
            let raw = normalize_sysvar_bool(&var.def.data_type, &entry.value);
            let coerced = var
                .def
                .data_type
                .coerce(var.def.name, SysVarValue::String(raw))
                .map_err(|err| {
                    let value = if is_sensitive(&entry.key) {
                        "<redacted>"
                    } else {
                        &entry.value
                    };
                    ConfigError::new(format!(
                        "line {}: invalid value {value:?} for '{}': {}",
                        entry.line,
                        entry.key,
                        err.message()
                    ))
                })?;
            selected.insert(var.def.name.to_string(), (entry, coerced));
        }
    }
    let mut assignments = Vec::new();
    for (name, (_entry, value)) in selected {
        if let Some(env_name) = sysvar_env_name(&name) {
            if env.contains_key(&env_name)
                || fixed.contains_key(&env_name)
                || std::env::var_os(&env_name).is_some()
            {
                continue;
            }
        }
        assignments.push(StartupSysVarAssignment {
            name,
            value,
            source_path: path.map(Path::to_path_buf),
            apply: true,
        });
    }
    assignments.extend(provenance.into_values());
    assignments.sort_by(|a, b| a.name.cmp(&b.name));
    Ok((assignments, warnings))
}

fn find_spec(key: &str) -> Option<(&'static OptionSpec, bool)> {
    let normalized = normalize_key(key);
    for spec in OPTION_SPECS {
        if normalized == spec.name || spec.aliases.iter().any(|alias| normalized == *alias) {
            return Some((spec, false));
        }
        if matches!(spec.kind, OptionKind::Bool)
            && normalized.strip_prefix("skip_") == Some(spec.name)
        {
            return Some((spec, true));
        }
    }
    None
}

fn validate_spec(spec: &OptionSpec, raw: &str) -> Result<String, String> {
    let invalid = |detail: &str| {
        let shown = if spec.sensitive { "<redacted>" } else { raw };
        format!("invalid value {shown:?} for '{}': {detail}", spec.name)
    };
    match spec.kind {
        OptionKind::Bool => parse_bool(raw)
            .map(|value| if value { "ON" } else { "OFF" }.to_string())
            .ok_or_else(|| invalid("expected ON/OFF, TRUE/FALSE, YES/NO, or 1/0")),
        OptionKind::U16 => raw
            .trim()
            .parse::<u16>()
            .map(|value| value.to_string())
            .map_err(|_| invalid("expected an unsigned 16-bit integer")),
        OptionKind::U32 => raw
            .trim()
            .parse::<u32>()
            .map(|value| value.to_string())
            .map_err(|_| invalid("expected an unsigned 32-bit integer")),
        OptionKind::U64 => raw
            .trim()
            .parse::<u64>()
            .map(|value| value.to_string())
            .map_err(|_| invalid("expected an unsigned integer")),
        OptionKind::U64Range(min, max) => raw
            .trim()
            .parse::<u64>()
            .map_err(|_| invalid("expected an unsigned integer"))
            .and_then(|value| {
                if (min..=max).contains(&value) {
                    Ok(value.to_string())
                } else {
                    Err(invalid(&format!("expected a value in {min}..={max}")))
                }
            }),
        OptionKind::Bytes => parse_scaled_u64(raw, 1)
            .map(|value| value.to_string())
            .ok_or_else(|| invalid("expected bytes with optional K/M/G/T suffix")),
        OptionKind::BytesRange(min, max) => parse_scaled_u64(raw, 1)
            .ok_or_else(|| invalid("expected bytes with optional K/M/G/T suffix"))
            .and_then(|value| {
                if (min..=max).contains(&value) {
                    Ok(value.to_string())
                } else {
                    Err(invalid(&format!("expected a byte size in {min}..={max}")))
                }
            }),
        OptionKind::Mebibytes => parse_scaled_u64(raw, 1024 * 1024)
            .filter(|bytes| bytes % (1024 * 1024) == 0)
            .map(|bytes| (bytes / (1024 * 1024)).to_string())
            .ok_or_else(|| invalid("expected a whole number of MiB or a K/M/G/T size")),
        OptionKind::NonNegativeFloat => raw
            .trim()
            .parse::<f64>()
            .ok()
            .filter(|value| value.is_finite() && *value >= 0.0)
            .map(|_| raw.trim().to_string())
            .ok_or_else(|| invalid("expected a non-negative finite number")),
        OptionKind::LogOutput => {
            let mut file = false;
            let mut table = false;
            let items = raw
                .split(',')
                .map(str::trim)
                .filter(|item| !item.is_empty())
                .collect::<Vec<_>>();
            if items.len() == 1 && items[0].eq_ignore_ascii_case("NONE") {
                return Ok("NONE".to_string());
            }
            for item in items {
                if item.eq_ignore_ascii_case("FILE") {
                    file = true;
                } else if item.eq_ignore_ascii_case("TABLE") {
                    table = true;
                } else {
                    return Err(invalid("expected FILE, TABLE, FILE,TABLE, or NONE"));
                }
            }
            match (file, table) {
                (true, true) => Ok("FILE,TABLE".to_string()),
                (true, false) => Ok("FILE".to_string()),
                (false, true) => Ok("TABLE".to_string()),
                (false, false) => Err(invalid("value must not be empty")),
            }
        }
        OptionKind::IpAddr => raw
            .trim()
            .parse::<IpAddr>()
            .map(|value| value.to_string())
            .map_err(|_| invalid("expected an IP address")),
        OptionKind::SocketAddr => raw
            .trim()
            .parse::<SocketAddr>()
            .map(|value| value.to_string())
            .map_err(|_| invalid("expected an IPv4:port or [IPv6]:port address")),
        OptionKind::String => Ok(raw.to_string()),
        OptionKind::NonEmpty if raw.is_empty() => Err(invalid("value must not be empty")),
        OptionKind::NonEmpty => Ok(raw.to_string()),
        OptionKind::Enum(values) => values
            .iter()
            .find(|candidate| candidate.eq_ignore_ascii_case(raw.trim()))
            .map(|value| (*value).to_string())
            .ok_or_else(|| invalid(&format!("expected one of {}", values.join(", ")))),
        OptionKind::Removed(message) => {
            Err(format!("option '{}' is invalid: {message}", spec.name))
        }
    }
}

pub(crate) fn parse_scaled_u64(raw: &str, bare_unit: u64) -> Option<u64> {
    let trimmed = raw.trim();
    let (number, multiplier) = match trimmed.as_bytes().last().copied() {
        Some(b'k' | b'K') => (&trimmed[..trimmed.len() - 1], 1024_u64),
        Some(b'm' | b'M') => (&trimmed[..trimmed.len() - 1], 1024_u64.pow(2)),
        Some(b'g' | b'G') => (&trimmed[..trimmed.len() - 1], 1024_u64.pow(3)),
        Some(b't' | b'T') => (&trimmed[..trimmed.len() - 1], 1024_u64.pow(4)),
        _ => (trimmed, bare_unit),
    };
    number.trim().parse::<u64>().ok()?.checked_mul(multiplier)
}

fn parse_bool(raw: &str) -> Option<bool> {
    crate::util::env::parse_bool(raw)
}

fn invert_bool(raw: &str) -> Option<String> {
    parse_bool(raw).map(|value| if value { "OFF" } else { "ON" }.to_string())
}

fn normalize_sysvar_bool(data_type: &DataType, raw: &str) -> String {
    if matches!(data_type, DataType::Bool) {
        if let Some(value) = parse_bool(raw) {
            return if value { "ON" } else { "OFF" }.to_string();
        }
    }
    raw.to_string()
}

fn sysvar_env_name(name: &str) -> Option<String> {
    let suffix = name.strip_prefix("wb_")?;
    Some(format!(
        "WB_{}",
        suffix.replace('.', "_").to_ascii_uppercase()
    ))
}

fn is_sensitive(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    name.contains("password") || name.contains("secret") || name.ends_with("_key")
}

fn normalize_key(raw: &str) -> String {
    raw.trim()
        .chars()
        .map(|ch| match ch {
            '-' => '_',
            other => other.to_ascii_lowercase(),
        })
        .collect()
}

fn at(path: &Path, line: usize, message: impl fmt::Display) -> ConfigError {
    ConfigError::new(format!("{}:{line}: {message}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_product_configuration_is_rejected_explicitly() {
        for group in ["mydb", "MYDB", "MyDb"] {
            let error = parse(format!("[{group}]\nport=3307\n").as_bytes()).unwrap_err();
            assert!(error.to_string().contains("use [wodenbase]"));
        }
        let error = reject_legacy_environment(["MYDB_ROOT_PASSWORD".into()]).unwrap_err();
        assert!(error.to_string().contains("use WB_ROOT_PASSWORD"));
        reject_legacy_environment(["WB_ROOT_PASSWORD".into(), "MYSQL_PWD".into()]).unwrap();
    }

    #[test]
    fn workload_cost_options_validate_individually_and_together() {
        for key in ["workload_high_cost_limit", "workload_normal_cost_limit"] {
            let spec = OPTION_SPECS.iter().find(|spec| spec.name == key).unwrap();
            for value in ["NaN", "inf", "-1", "bad"] {
                assert!(validate_spec(spec, value).is_err(), "{key}={value}");
            }
            for value in ["0", "100", "10000.25"] {
                assert!(validate_spec(spec, value).is_ok());
            }
        }
        for (high, normal, valid) in [
            ("0", "1", true),
            ("100", "10000", true),
            ("100", "100", false),
            ("101", "100", false),
        ] {
            let values = BTreeMap::from([
                ("WB_WORKLOAD_HIGH_COST_LIMIT".to_string(), high.to_string()),
                (
                    "WB_WORKLOAD_NORMAL_COST_LIMIT".to_string(),
                    normal.to_string(),
                ),
            ]);
            assert_eq!(
                validate_cross_options(&values, &BTreeMap::new()).is_ok(),
                valid
            );
        }
    }

    #[test]
    fn release_audit_20261203_tcp_port_rejects_zero_in_config_and_environment() {
        let entries = parse(b"[wodenbase]\nport=0\n").unwrap();
        assert!(resolve_fixed_entries(&entries, &BTreeMap::new()).is_err());
        assert!(
            resolve_fixed_entries(&[], &BTreeMap::from([("WB_PORT".into(), "0".into())])).is_err()
        );
        for port in ["1", "65535"] {
            assert!(resolve_fixed_entries(
                &parse(format!("[wodenbase]\nport={port}\n").as_bytes()).unwrap(),
                &BTreeMap::new()
            )
            .is_ok());
        }
    }

    fn parse(text: &[u8]) -> Result<Vec<Entry>, ConfigError> {
        parse_option_file(text, Path::new("test.cnf"))
    }

    #[test]
    fn parses_groups_quotes_comments_and_escapes() {
        let entries = parse(
            br#"
                [mysqld]
                port = 3307 # comment
                general-log
                log-error = "logs/my # error.log"
                [client]
                password=ignored
                [wodenbase]
                data-dir = 'var\sdata'
            "#,
        )
        .unwrap();
        assert_eq!(entries.len(), 4);
        assert_eq!(entries[0].key, "port");
        assert_eq!(entries[0].value, "3307");
        assert_eq!(entries[1].value, "ON");
        assert_eq!(entries[2].value, "logs/my # error.log");
        assert_eq!(entries[3].key, "data_dir");
        assert_eq!(entries[3].value, "var data");
    }

    #[test]
    fn wal_write_buffer_config_accepts_alias_and_validates_size() {
        for name in ["wal_write_buffer_bytes", "wb_wal_write_buffer_bytes"] {
            let entries = parse(format!("[wodenbase]\n{name}=2M\n").as_bytes()).unwrap();
            let resolved = resolve_fixed_entries(&entries, &BTreeMap::new()).unwrap();
            assert_eq!(
                resolved
                    .get("WB_WAL_WRITE_BUFFER_BYTES")
                    .map(String::as_str),
                Some("2097152")
            );
            let env = BTreeMap::from([("WB_WAL_WRITE_BUFFER_BYTES".to_owned(), "4096".to_owned())]);
            assert_eq!(
                resolve_fixed_entries(&entries, &env).unwrap()["WB_WAL_WRITE_BUFFER_BYTES"],
                "4096"
            );
        }
        for raw in ["-1", "2G", "abc"] {
            let entries =
                parse(format!("[wodenbase]\nwal_write_buffer_bytes={raw}\n").as_bytes()).unwrap();
            assert!(resolve_fixed_entries(&entries, &BTreeMap::new()).is_err());
        }
    }

    #[test]
    fn rejects_invalid_utf8_and_include() {
        assert!(parse(&[0xff]).unwrap_err().to_string().contains("UTF-8"));
        let err = parse(b"[wodenbase]\n!include other.cnf\n").unwrap_err();
        assert!(err.to_string().contains("include directives"));
    }

    #[test]
    fn wb_group_wins_regardless_of_textual_order() {
        let entries = parse(b"[wodenbase]\nport=4406\n[mysqld]\nport=3307\n").unwrap();
        let resolved = resolve_fixed_entries(&entries, &BTreeMap::new()).unwrap();
        assert_eq!(resolved.get("WB_PORT").map(String::as_str), Some("4406"));
    }

    #[test]
    fn environment_wins_over_file() {
        let entries = parse(b"[wodenbase]\nport=4406\n").unwrap();
        let env = BTreeMap::from([("WB_PORT".to_string(), "5506".to_string())]);
        let resolved = resolve_fixed_entries(&entries, &env).unwrap();
        assert_eq!(resolved["WB_PORT"], "5506");
    }

    #[test]
    fn startup_snapshot_retains_environment_absence_and_cli_precedence() {
        use std::ffi::{OsStr, OsString};
        let snapshot = startup_environment(
            [
                (OsString::from("WB_PORT"), OsString::from("5506")),
                (OsString::from("WB_INLJ_BATCH"), OsString::from("off")),
                (OsString::from("PATH"), OsString::from("unrelated")),
            ],
            &BTreeMap::from([("WB_PORT".into(), "6606".into())]),
        );
        assert_eq!(
            snapshot.get(OsStr::new("WB_PORT")),
            Some(&OsString::from("6606"))
        );
        assert_eq!(
            snapshot.get(OsStr::new("WB_INLJ_BATCH")),
            Some(&OsString::from("off"))
        );
        assert!(!snapshot.contains_key(OsStr::new("WB_UNSET_OPTION")));
        assert!(!snapshot.contains_key(OsStr::new("PATH")));
        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStringExt;
            let raw = OsString::from_vec(vec![0xff]);
            let snapshot = startup_environment(
                [(OsString::from("WB_OPAQUE_PATH"), raw.clone())],
                &BTreeMap::new(),
            );
            assert_eq!(snapshot.get(OsStr::new("WB_OPAQUE_PATH")), Some(&raw));
        }
    }

    #[test]
    fn spill_governance_options_validate_and_environment_wins() {
        let entries = parse(
            b"[wodenbase]\ntemp_disk_limit_bytes=1048576\ntemp_file_limit_per_query_bytes=65536\ntemp_disk_reserve_pct=25\nwork_area_oversubscribe_pct=150\n",
        )
        .unwrap();
        let resolved = resolve_fixed_entries(&entries, &BTreeMap::new()).unwrap();
        assert_eq!(
            resolved.get("WB_TEMP_DISK_LIMIT").map(String::as_str),
            Some("1048576")
        );
        assert_eq!(
            resolved
                .get("WB_TEMP_FILE_LIMIT_PER_QUERY")
                .map(String::as_str),
            Some("65536")
        );
        assert_eq!(
            resolved.get("WB_TEMP_DISK_RESERVE_PCT").map(String::as_str),
            Some("25")
        );
        assert_eq!(
            resolved
                .get("WB_WORK_AREA_OVERSUBSCRIBE_PCT")
                .map(String::as_str),
            Some("150")
        );

        let env = BTreeMap::from([("WB_TEMP_DISK_LIMIT".to_string(), "2048".to_string())]);
        let resolved = resolve_fixed_entries(&entries, &env).unwrap();
        assert_eq!(resolved["WB_TEMP_DISK_LIMIT"], "2048");

        let bad = parse(b"[wodenbase]\ntemp_disk_reserve_pct=91\n").unwrap();
        assert!(resolve_fixed_entries(&bad, &BTreeMap::new()).is_err());
    }

    #[test]
    fn cli_wins_and_missing_values_are_rejected() {
        let mut resolved = BTreeMap::from([("WB_PORT".to_string(), "3307".to_string())]);
        apply_cli(&["--port=4406".to_string()], &mut resolved).unwrap();
        assert_eq!(resolved.get("WB_PORT").map(String::as_str), Some("4406"));

        let err = apply_cli(
            &["--port".to_string(), "--host".to_string()],
            &mut BTreeMap::new(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("--port requires a value"));
        assert!(scan_config_path(&["--config".into(), "--port".into()]).is_err());
    }

    #[test]
    fn zone_map_global_switch_configuration() {
        let entries =
            parse(b"[wodenbase]\nwb_zone_map_enabled=off\n[mysqld]\nzone_map_enabled=on\n")
                .unwrap();
        let resolved = resolve_fixed_entries(&entries, &BTreeMap::new()).unwrap();
        assert_eq!(resolved["WB_ZONE_MAP_ENABLED"], "OFF");
        let env = BTreeMap::from([("WB_ZONE_MAP_ENABLED".into(), "yes".into())]);
        assert_eq!(
            resolve_fixed_entries(&entries, &env).unwrap()["WB_ZONE_MAP_ENABLED"],
            "ON"
        );
        let env = BTreeMap::from([("WB_ZONE_MAP_ENABLED".into(), "invalid".into())]);
        assert!(resolve_fixed_entries(&entries, &env).is_err());
        let invalid = parse(b"[wodenbase]\nzone_map_enabled=invalid\n").unwrap();
        assert!(resolve_fixed_entries(&invalid, &BTreeMap::new()).is_err());
    }

    #[test]
    fn size_and_boolean_values_are_canonicalized() {
        let memo = find_spec("hnsw_query_memo").unwrap().0;
        assert_eq!(validate_spec(memo, "off").unwrap(), "OFF");
        assert!(validate_spec(memo, "invalid").is_err());
        let max_packet = find_spec("max-allowed-packet").unwrap().0;
        assert_eq!(validate_spec(max_packet, "128M").unwrap(), "134217728");
        let general = find_spec("general_log").unwrap().0;
        assert_eq!(validate_spec(general, "yes").unwrap(), "ON");
        let plan_cache = find_spec("plan_cache").unwrap().0;
        assert_eq!(validate_spec(plan_cache, "off").unwrap(), "OFF");
        assert!(validate_spec(plan_cache, "maybe").is_err());
        assert_eq!(invert_bool("yes").as_deref(), Some("OFF"));

        let redo = find_spec("redo_enabled").unwrap().0;
        assert_eq!(redo.env, "WB_REDO_ENABLED");
        assert_eq!(validate_spec(redo, "off").unwrap(), "OFF");
        assert!(validate_spec(redo, "unsafe").is_err());
    }

    #[test]
    fn removed_decoded_cache_options_are_fatal() {
        for option in [
            "buffer_pool_decoded_cache=auto",
            "buffer_pool_decoded_cache_max_pct=25",
        ] {
            let entries = parse(format!("[wodenbase]\n{option}\n").as_bytes()).unwrap();
            let err = resolve_fixed_entries(&entries, &BTreeMap::new()).unwrap_err();
            assert!(err.to_string().contains("decoded cache has been removed"));
        }
        for env_name in [
            "WB_BUFFER_POOL_DECODED_CACHE",
            "WB_BUFFER_POOL_DECODED_CACHE_MAX_PCT",
        ] {
            let env = BTreeMap::from([(env_name.to_string(), "1".to_string())]);
            let err = resolve_fixed_entries(&[], &env).unwrap_err();
            assert!(err.to_string().contains("decoded cache has been removed"));
        }
    }

    #[test]
    fn small_scan_pct_startup_option_accepts_boundaries() {
        for pct in [0, 2, 100] {
            let expected = pct.to_string();
            let entries =
                parse(format!("[wodenbase]\nbuffer_pool_small_scan_pct={pct}\n").as_bytes())
                    .unwrap();
            let resolved = resolve_fixed_entries(&entries, &BTreeMap::new()).unwrap();
            assert_eq!(
                resolved
                    .get("WB_BUFFER_POOL_SMALL_SCAN_PCT")
                    .map(String::as_str),
                Some(expected.as_str())
            );
        }
        let entries = parse(b"[wodenbase]\nbuffer_pool_small_scan_pct=101\n").unwrap();
        assert!(resolve_fixed_entries(&entries, &BTreeMap::new()).is_err());
    }

    #[test]
    fn file_cache_limit_is_a_stable_startup_option() {
        for limit in [0, 1024] {
            let expected = limit.to_string();
            let entries =
                parse(format!("[wodenbase]\nbuffer_pool_file_cache_max={limit}\n").as_bytes())
                    .unwrap();
            let resolved = resolve_fixed_entries(&entries, &BTreeMap::new()).unwrap();
            assert_eq!(
                resolved
                    .get("WB_BUFFER_POOL_FILE_CACHE_MAX")
                    .map(String::as_str),
                Some(expected.as_str())
            );
        }
    }

    #[test]
    fn hash_join_startup_options_validate_low_memory_bounds() {
        let entries = parse(
            b"[wodenbase]\n\
              hash_join_mem_limit_mb=0\n\
              hash_join_grace_partitions=256\n\
              hash_join_grace_max_depth=8\n\
              hash_join_parallelism=64\n\
              hash_join_work_area=on\n\
              hash_join_fallback=chunked\n",
        )
        .unwrap();
        let resolved = resolve_fixed_entries(&entries, &BTreeMap::new()).unwrap();
        assert_eq!(resolved["WB_HASH_JOIN_MEM_LIMIT_MB"], "0");
        assert_eq!(resolved["WB_HASH_JOIN_GRACE_PARTITIONS"], "256");
        assert_eq!(resolved["WB_HASH_JOIN_GRACE_MAX_DEPTH"], "8");
        assert_eq!(resolved["WB_HASH_JOIN_PARALLELISM"], "64");
        assert_eq!(resolved["WB_HASH_JOIN_WORK_AREA"], "ON");

        for invalid in [
            "hash_join_grace_partitions=1",
            "hash_join_grace_partitions=257",
            "hash_join_grace_max_depth=0",
            "hash_join_grace_max_depth=9",
            "hash_join_parallelism=0",
            "hash_join_parallelism=65",
        ] {
            let text = format!("[wodenbase]\n{invalid}\n");
            let entries = parse(text.as_bytes()).unwrap();
            assert!(
                resolve_fixed_entries(&entries, &BTreeMap::new()).is_err(),
                "invalid option should fail: {invalid}"
            );
        }
    }

    #[test]
    fn errors_include_source_line() {
        let entries = parse(b"[wodenbase]\nport=70000\n").unwrap();
        let err = resolve_fixed_entries(&entries, &BTreeMap::new()).unwrap_err();
        assert!(err.to_string().contains("line 2"), "{err}");
    }

    #[test]
    fn wb_unknown_is_fatal_but_mysqld_unknown_warns() {
        let strict = parse(b"[wodenbase]\ndebug_magic=1\n").unwrap();
        let err = resolve_sysvar_entries(
            &strict,
            &BTreeMap::new(),
            &BTreeMap::new(),
            Some(Path::new("test.cnf")),
        )
        .unwrap_err();
        assert!(err.to_string().contains("test.cnf:2"));

        let compatible = parse(b"[mysqld]\ninnodb_fake_option=1\n").unwrap();
        let (_, warnings) = resolve_sysvar_entries(
            &compatible,
            &BTreeMap::new(),
            &BTreeMap::new(),
            Some(Path::new("test.cnf")),
        )
        .unwrap();
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].contains("test.cnf:2"));
    }

    #[test]
    fn deadlock_detect_option_file_aliases_share_one_setting() {
        for name in [
            "innodb_deadlock_detect",
            "wb_deadlock_detect",
            "deadlock-detect",
        ] {
            let entries = parse(format!("[wodenbase]\n{name}=OFF\n").as_bytes()).unwrap();
            let (assignments, warnings) = resolve_sysvar_entries(
                &entries,
                &BTreeMap::new(),
                &BTreeMap::new(),
                Some(Path::new("test.cnf")),
            )
            .unwrap();
            assert!(warnings.is_empty());
            assert_eq!(assignments.len(), 1);
            assert_eq!(assignments[0].name, "innodb_deadlock_detect");
            assert_eq!(assignments[0].value.to_display_string(), "OFF");
        }
        let entries =
            parse(b"[wodenbase]\nwb_deadlock_detect=ON\n[mysqld]\ninnodb_deadlock_detect=OFF\n")
                .unwrap();
        let (assignments, warnings) = resolve_sysvar_entries(
            &entries,
            &BTreeMap::new(),
            &BTreeMap::new(),
            Some(Path::new("test.cnf")),
        )
        .unwrap();
        assert!(warnings.is_empty());
        assert_eq!(assignments.len(), 1);
        assert_eq!(assignments[0].value.to_display_string(), "ON");
        let entries = parse(b"[wodenbase]\nwb_deadlock_detect=invalid\n").unwrap();
        assert!(
            resolve_sysvar_entries(&entries, &BTreeMap::new(), &BTreeMap::new(), None).is_err()
        );
    }

    #[test]
    fn accepts_registered_global_sysvar() {
        let entries = parse(b"[wodenbase]\nread_only=ON\n").unwrap();
        let (assignments, warnings) = resolve_sysvar_entries(
            &entries,
            &BTreeMap::new(),
            &BTreeMap::new(),
            Some(Path::new("test.cnf")),
        )
        .unwrap();
        assert!(warnings.is_empty());
        assert_eq!(assignments.len(), 1);
        assert_eq!(assignments[0].name, "read_only");
        assert_eq!(assignments[0].value.to_display_string(), "ON");
    }

    #[test]
    fn init_connect_startup_file_env_and_cli_precedence() {
        let entries = parse(b"[mysqld]\ninit-connect=\"SET @a='x;y'; SELECT @a\"\n[wodenbase]\ninit_connect='SET @a=2'\n").unwrap();
        let mut env = BTreeMap::new();
        let mut resolved = resolve_fixed_entries(&entries, &env).unwrap();
        assert_eq!(resolved["WB_INIT_CONNECT"], "SET @a=2");
        env.insert("WB_INIT_CONNECT".into(), "SET @a=3".into());
        resolved = resolve_fixed_entries(&entries, &env).unwrap();
        // Environment values override the file in the normalized overlay.
        assert_eq!(resolved["WB_INIT_CONNECT"], "SET @a=3");
        apply_cli(
            &["--init-connect=SET @a=4; SELECT @a".into()],
            &mut resolved,
        )
        .unwrap();
        assert_eq!(resolved["WB_INIT_CONNECT"], "SET @a=4; SELECT @a");
        apply_cli(&["--init_connect".into(), String::new()], &mut resolved).unwrap();
        assert_eq!(resolved["WB_INIT_CONNECT"], "");
        assert!(apply_cli(&["--init-connect".into()], &mut resolved).is_err());
    }

    #[test]
    fn accepts_show_gipk_metadata_visibility_sysvar() {
        let name = "show_gipk_in_create_table_and_information_schema";
        for spelling in [name.to_string(), name.replace('_', "-")] {
            let entries = parse(format!("[wodenbase]\n{spelling}=OFF\n").as_bytes()).unwrap();
            let (assignments, warnings) = resolve_sysvar_entries(
                &entries,
                &BTreeMap::new(),
                &BTreeMap::new(),
                Some(Path::new("test.cnf")),
            )
            .unwrap();
            assert!(warnings.is_empty());
            assert_eq!(assignments.len(), 1);
            assert_eq!(assignments[0].name, name);
            assert_eq!(assignments[0].value, SysVarValue::Bool(false));
        }
    }

    #[test]
    fn sensitive_values_are_redacted() {
        let password = find_spec("root_password").unwrap().0;
        assert_eq!(validate_spec(password, "anything").unwrap(), "anything");
        let key = find_spec("ssl_key").unwrap().0;
        let err = validate_spec(key, "").unwrap_err();
        assert!(err.contains("<redacted>"));
        assert!(!err.contains("\"\""));
    }

    #[test]
    fn tls_pair_is_validated_before_startup() {
        let resolved = BTreeMap::from([("WB_SSL_CERT".to_string(), "server.pem".to_string())]);
        let err = validate_cross_options(&resolved, &BTreeMap::new()).unwrap_err();
        assert!(err.to_string().contains("configured together"));
        assert!(!err.to_string().contains("server.pem"));
    }

    #[cfg(unix)]
    #[test]
    fn rejects_group_writable_config_file() {
        use std::io::Write;
        use std::os::unix::fs::PermissionsExt;

        let mut file = tempfile::NamedTempFile::new().unwrap();
        writeln!(file, "[wodenbase]\nport=3307").unwrap();
        fs::set_permissions(file.path(), fs::Permissions::from_mode(0o660)).unwrap();
        let err = read_option_file(file.path()).unwrap_err();
        assert!(err.to_string().contains("writable by group or others"));
    }
}

#[cfg(test)]
mod release1202_tests {
    use super::*;
    #[test]
    fn release1202_environment_overlay_retains_normalized_values() {
        let env = BTreeMap::from([
            ("WB_HOST".into(), " 127.0.0.1 ".into()),
            ("WB_PORT".into(), " 55347 ".into()),
            ("WB_MAX_ALLOWED_PACKET".into(), "32M".into()),
            ("WB_REST_ENABLED".into(), "yes".into()),
            ("WB_REST_TLS_MODE".into(), "DISABLED".into()),
        ]);
        let values = resolve_fixed_entries(&[], &env).unwrap();
        assert_eq!(values["WB_HOST"], "127.0.0.1");
        assert_eq!(values["WB_PORT"], "55347");
        assert_eq!(values["WB_MAX_ALLOWED_PACKET"], "33554432");
        assert_eq!(values["WB_REST_ENABLED"], "ON");
        assert_eq!(values["WB_REST_TLS_MODE"], "disabled");
    }
}
