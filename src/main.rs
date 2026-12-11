use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use wodenbase::binlog::BinlogConfig;
use wodenbase::engine::{QueryLogConfig, SessionRegistry, StorageQueryEngine};
use wodenbase::mysql::server::{
    configure_open_files_limit, load_or_generate_tls_acceptor, MysqlServer,
};
use wodenbase::startup_config::{self, StartupConfig};
use wodenbase::util::logging::{log_message, log_startup_debug};

// Default fast global allocator. The macOS/system allocator spends ~10% of
// query-thread CPU in malloc/free on the high-churn OLTP path; mimalloc's
// per-thread sharded free lists cut that sharply. The `fast-alloc` feature can
// be disabled with --no-default-features to use the platform fallback allocator.
#[cfg(feature = "fast-alloc")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[cfg(all(target_os = "linux", not(feature = "fast-alloc")))]
#[global_allocator]
static GLOBAL: wodenbase::util::mapped_alloc::MappedSystem =
    wodenbase::util::mapped_alloc::MappedSystem;

/// Text banner printed with the product identity before server initialization.
const WB_BANNER: &str = r#"
   ██╗    ██╗  ██████╗  ██████╗  ███████╗ ███╗   ██╗ ██████╗   █████╗  ███████╗ ███████╗
   ██║    ██║ ██╔═══██╗ ██╔══██╗ ██╔════╝ ████╗  ██║ ██╔══██╗ ██╔══██╗ ██╔════╝ ██╔════╝
   ██║ █╗ ██║ ██║   ██║ ██║  ██║ █████╗   ██╔██╗ ██║ ██████╔╝ ███████║ ███████╗ █████╗
   ██║███╗██║ ██║   ██║ ██║  ██║ ██╔══╝   ██║╚██╗██║ ██╔══██╗ ██╔══██║ ╚════██║ ██╔══╝
   ╚███╔███╔╝ ╚██████╔╝ ██████╔╝ ███████╗ ██║ ╚████║ ██████╔╝ ██║  ██║ ███████║ ███████╗
    ╚══╝╚══╝   ╚═════╝  ╚═════╝  ╚══════╝ ╚═╝  ╚═══╝ ╚═════╝  ╚═╝  ╚═╝ ╚══════╝ ╚══════╝
   high-performance database.
"#;

fn main() -> std::io::Result<()> {
    let startup_started = Instant::now();
    let mut args = std::env::args_os().skip(1);
    let first_arg = args.next();
    if first_arg.as_deref() == Some(std::ffi::OsStr::new("admin")) {
        // SAFETY: early dispatch precedes configuration and thread creation.
        std::process::exit(unsafe { wodenbase::admin::cli_main(args.collect()) });
    }
    if first_arg.is_some_and(|arg| arg == "backup") {
        let Ok(args) = args.map(std::ffi::OsString::into_string).collect() else {
            eprintln!("wodenbase-backup: arguments must be valid UTF-8");
            std::process::exit(1);
        };
        if let Err(err) = wodenbase::backup::cli_main(args) {
            eprintln!("wodenbase-backup: {} ({})", err.message(), err.sql_state());
            if let Some(detail) = err.diagnostic_detail() {
                eprintln!("  {detail}");
            }
            std::process::exit(1);
        }
        return Ok(());
    }
    wodenbase::util::system_memory::configure_allocator_page_policy();
    wodenbase::engine::initialize_server_status_clock();
    // Snapshot argv / exe path up front so a later `RESTART` can re-exec
    // the exact same invocation.
    wodenbase::mysql::shutdown::cache_launch_args();
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if args.first().is_some_and(|arg| arg == "--seal-worker") {
        if args.len() != 4 || args[2] != "--operation" {
            return Err(std::io::Error::other(
                "--seal-worker requires a directory and --operation ID",
            ));
        }
        return wodenbase::backup::native::prepare_directory_checked(
            std::path::Path::new(&args[1]),
            &args[3],
        )
        .map_err(startup_error);
    }
    // Informational commands must remain available even with a broken config.
    if args.iter().any(|arg| arg == "--help" || arg == "-h") {
        print_help();
        return Ok(());
    }
    if args.len() == 1 && matches!(args[0].as_str(), "--version" | "-V") {
        println!(
            "{}",
            wodenbase::engine::sysvar::builtin::server::WB_VERSION_STRING
        );
        return Ok(());
    }
    if args.first().is_some_and(|arg| arg == "graph-import") {
        return import_graph(&args[1..]);
    }
    let startup = match startup_config::bootstrap(&args) {
        Ok(config) => config,
        Err(err) => {
            eprintln!("wodenbase: configuration error: {err}");
            std::process::exit(2);
        }
    };
    if startup.help {
        print_help();
        return Ok(());
    }
    let server_version = wodenbase::engine::sysvar::builtin::server::WB_VERSION_STRING;
    let compat_version = server_version
        .split_once("-wodenbase-")
        .map_or(server_version, |(version, _)| version);
    log_message(format_args!(
        "wodenbase {} | MySQL compatibility: {compat_version} | Build: {}\n{}",
        env!("CARGO_PKG_VERSION"),
        env!("WB_BUILD_DATE"),
        WB_BANNER.trim_matches('\n'),
    ));
    wodenbase::backup::validate_object_store_config().map_err(startup_error)?;
    for warning in &startup.warnings {
        eprintln!("wodenbase: warning: {warning}");
    }
    if let Some(path) = &startup.config_path {
        eprintln!("wodenbase: using configuration file {}", path.display());
    }
    wodenbase::engine::auth::rsa_keys::initialize().map_err(|err| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("authentication RSA initialization failed: {err}"),
        )
    })?;
    // macOS schedules threads without an explicit QoS class mostly onto
    // efficiency cores under bursty load; a server's request threads
    // belong on performance cores. No-op on other platforms.
    set_thread_qos();
    // Keep each connection on a fixed request worker across socket wakes.
    // The control reactor runs on the existing main thread; request workers
    // retain the same configured count and SQL blocking-pool limits.
    let worker_threads = startup_config::var("WB_TOKIO_WORKERS")
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or_else(|| {
            let n = std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(4);
            n.saturating_mul(4).max(16)
        });
    #[cfg(unix)]
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    // IOCP associations cannot migrate an accepted socket to another port.
    // Keep the shared reactor on platforms without Unix re-registration.
    #[cfg(not(unix))]
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads)
        .enable_all()
        .on_thread_start(set_thread_qos)
        .build()?;
    #[cfg(unix)]
    wodenbase::util::connection_dispatch::initialize(worker_threads, set_thread_qos)?;
    let result = runtime.block_on(async_main(startup, startup_started));
    #[cfg(unix)]
    wodenbase::util::connection_dispatch::shutdown();
    result
}

#[cfg(target_os = "macos")]
fn set_thread_qos() {
    // Opt-in only: measured neutral-to-negative for OLTP throughput on
    // M-series (all workers then contend for the few P cores), so the
    // default leaves the scheduler alone.
    let class = match startup_config::var("WB_THREAD_QOS").as_deref() {
        Ok("interactive") => libc::qos_class_t::QOS_CLASS_USER_INTERACTIVE,
        Ok("initiated") => libc::qos_class_t::QOS_CLASS_USER_INITIATED,
        _ => return,
    };
    unsafe {
        libc::pthread_set_qos_class_self_np(class, 0);
    }
}

#[cfg(not(target_os = "macos"))]
fn set_thread_qos() {}

fn startup_error(err: wodenbase::error::QueryError) -> std::io::Error {
    let message = match err.diagnostic_detail() {
        Some(detail) => format!("{}: {detail}", err.message()),
        None => err.message().to_string(),
    };
    std::io::Error::other(message)
}

fn import_graph(args: &[String]) -> std::io::Result<()> {
    let (manifest, args) = args.split_first().ok_or_else(|| {
        std::io::Error::other("graph-import requires a manifest and a new data directory")
    })?;
    let mut workers = std::thread::available_parallelism().map_or(4, |count| count.get().min(16));
    let mut startup_args = Vec::new();
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        if arg == "--workers" {
            workers = args
                .next()
                .and_then(|arg| arg.parse().ok())
                .filter(|workers| (1..=64).contains(workers))
                .ok_or_else(|| std::io::Error::other("--workers must be between 1 and 64"))?;
        } else {
            startup_args.push(arg.clone());
        }
    }
    let startup = startup_config::bootstrap(&startup_args).map_err(std::io::Error::other)?;
    let data_dir = startup_config::var_os("WB_DATA_DIR")
        .map(PathBuf::from)
        .ok_or_else(|| std::io::Error::other("graph-import requires an explicit --data-dir"))?;
    configure_open_files_limit();
    let statistics = wodenbase::graph::import_database(
        &data_dir,
        std::path::Path::new(manifest),
        workers,
        startup.sysvars,
    )
    .map_err(startup_error)?;
    println!("{}", serde_json::to_string(&statistics)?);
    Ok(())
}

async fn async_main(startup: StartupConfig, startup_started: Instant) -> std::io::Result<()> {
    let config = Config::from_startup();
    wodenbase::engine::validate_http_startup_config().map_err(startup_error)?;
    configure_open_files_limit();
    let addr = SocketAddr::new(config.host, config.port);
    // Reserve the socket before bootstrap or recovery can modify the directory.
    let listener = wodenbase::mysql::server::bind_listener(addr)?;
    let addr = listener.local_addr()?;
    let rest_config = wodenbase::rest::RestConfig::from_startup()?;
    let mcp_config = wodenbase::mcp::McpConfig::from_startup()?;
    let http_enabled = rest_config.enabled || mcp_config.enabled;
    let bind_http = |addr, scheme| {
        wodenbase::mysql::server::bind_listener(addr).map_err(|error| {
            std::io::Error::new(
                error.kind(),
                format!("Cannot bind REST/MCP {scheme} listener on {addr}: {error}"),
            )
        })
    };
    let rest_scheme = if rest_config.tls { "HTTPS" } else { "HTTP" };
    let rest_listener = if http_enabled {
        Some(bind_http(rest_config.addr, rest_scheme)?)
    } else {
        None
    };
    let loopback_http_listener = if http_enabled {
        rest_config
            .loopback_http_addr
            .map(|addr| bind_http(addr, "loopback HTTP"))
            .transpose()?
    } else {
        None
    };
    let rest_tls = if http_enabled && rest_config.tls {
        let paths = rest_config
            .cert
            .as_deref()
            .zip(rest_config.key.as_deref())
            .or_else(|| config.ssl_cert.as_deref().zip(config.ssl_key.as_deref()));
        let acceptor = load_or_generate_tls_acceptor(paths)?.expect("TLS acceptor");
        let mut tls = (**acceptor.config()).clone();
        tls.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        Some(tokio_rustls::TlsAcceptor::from(Arc::new(tls)))
    } else {
        None
    };

    let log_config = QueryLogConfig::with_slow_sql_threshold_ms(config.slow_sql_ms);
    let registry = Arc::new(SessionRegistry::new());
    let repository = startup_config::var_os("WB_BACKUP_REPOSITORY").map(PathBuf::from);
    let base = startup_config::var("WB_BACKUP_BASE").ok();
    let runtime = startup_config::var_os("WB_BACKUP_RUNTIME_DIR").map(PathBuf::from);
    let direct = repository.is_some() || base.is_some() || runtime.is_some();
    let reader = if direct {
        let repository = repository.as_ref().ok_or_else(|| {
            std::io::Error::other("--backup-repository is required with --base/--runtime-dir")
        })?;
        let base = base.as_ref().ok_or_else(|| {
            std::io::Error::other("direct image query requires an explicit --base")
        })?;
        let runtime = runtime.as_ref().ok_or_else(|| {
            std::io::Error::other(
                "direct image query requires --runtime-dir outside the repository",
            )
        })?;
        if startup_config::var_os("WB_DATA_DIR").is_some() {
            return Err(std::io::Error::other(
                "--data-dir cannot be combined with direct image query",
            ));
        }
        Some(wodenbase::backup::open_base(repository, base, runtime).map_err(startup_error)?)
    } else {
        None
    };
    let data_dir = reader
        .as_ref()
        .map(|reader| reader.data_dir.clone())
        .unwrap_or_else(|| config.data_dir.clone());
    // Physical-replica bootstrap: a fresh (or resync-flagged) replica
    // pulls a streaming base backup from its master BEFORE the engine
    // opens, so recovery starts from a consistent snapshot.
    let snapshot = wodenbase::backup::native::is_snapshot(&data_dir).map_err(startup_error)?;
    let writable_directory = !snapshot
        || wodenbase::storage::image::inspect(&data_dir)
            .map_err(startup_error)?
            .is_some_and(|image| image.state == wodenbase::storage::image::State::Writable);
    let _startup_directory_guard = if writable_directory {
        Some(wodenbase::backup::lock_data_directory(&data_dir).map_err(startup_error)?)
    } else {
        None
    };
    if writable_directory {
        wodenbase::admin::context::begin_startup(&data_dir).map_err(startup_error)?;
    }
    let _startup_retention_guard = if !snapshot {
        wodenbase::replication::prepare_private_metadata_directory(&data_dir)?;
        // Reject corrupt role metadata before recovery can mistake a physical
        // replica for a standalone database and undo its in-flight source work.
        wodenbase::repl::role::load_or_init(&data_dir)?;
        wodenbase::repl::maybe_bootstrap_replica(&data_dir)
            .await
            .map_err(startup_error)?;
        Some(wodenbase::backup::prepare_archive_retention(&data_dir).map_err(startup_error)?)
    } else {
        None
    };
    let engine = if let Some(runtime) = runtime {
        StorageQueryEngine::open_backup_image(
            data_dir.clone(),
            runtime,
            log_config,
            Arc::clone(&registry),
            startup.sysvars,
        )
    } else {
        StorageQueryEngine::open_full_with_startup_options(
            data_dir.clone(),
            log_config,
            Arc::clone(&registry),
            startup.sysvars,
        )
    }
    .map_err(startup_error)?;
    let engine = Arc::new(engine);
    if !engine.db_handle().is_snapshot_read_only() {
        wodenbase::backup::init_background_archiver(Arc::clone(engine.db_handle()))
            .map_err(startup_error)?;
        let binlog_started = Instant::now();
        wodenbase::binlog::init_global(data_dir.clone(), config.binlog.clone())
            .map_err(startup_error)?;
        log_startup_debug(format_args!(
            "wodenbase startup: binlog_init={}ms",
            binlog_started.elapsed().as_millis()
        ));
        wodenbase::binlog::restore_imported_gtids(engine.db_handle()).map_err(startup_error)?;
        let repl = wodenbase::replication::init_global(data_dir.clone(), Arc::clone(&engine));
        wodenbase::replication::maybe_start_from_env(&repl).map_err(startup_error)?;
        let _wb_repl =
            wodenbase::repl::init_global(data_dir, Arc::clone(&engine)).map_err(startup_error)?;
        let remote = _wb_repl.config().mode == wodenbase::repl::config::ReplMode::SemiSync;
        wodenbase::admin::context::finish_startup(engine.db_handle(), remote)
            .map_err(startup_error)?;
    }
    let tls_acceptor = match (config.ssl_mode, &config.ssl_cert, &config.ssl_key) {
        (SslMode::Disabled, Some(_), _) | (SslMode::Disabled, _, Some(_)) => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "--ssl-mode disabled cannot be combined with --ssl-cert/--ssl-key",
            ))
        }
        (SslMode::Disabled, None, None) => None,
        (SslMode::Auto, Some(cert), Some(key)) => load_or_generate_tls_acceptor(Some((cert, key)))?,
        (SslMode::Auto, Some(_), None) => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "--ssl-cert requires --ssl-key or WB_SSL_KEY",
            ))
        }
        (SslMode::Auto, None, Some(_)) => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "--ssl-key requires --ssl-cert or WB_SSL_CERT",
            ))
        }
        (SslMode::Auto, None, None) => load_or_generate_tls_acceptor(None)?,
    };
    let ssl_status = match (config.ssl_mode, config.ssl_cert.is_some()) {
        (SslMode::Disabled, _) => "disabled",
        (SslMode::Auto, true) => "enabled (configured certificate)",
        (SslMode::Auto, false) => "enabled (ephemeral self-signed certificate)",
    };
    let rest_task = if let Some(listener) = rest_listener {
        wodenbase::rest::validate_credentials(&engine).map_err(startup_error)?;
        let server = wodenbase::rest::RestServer::new(
            rest_config,
            engine.clone(),
            registry.clone(),
            rest_tls,
        )
        .with_mcp(mcp_config);
        log_message(format_args!(
            "wodenbase HTTP SQL/MCP listening on {} ({rest_scheme})",
            listener.local_addr()?,
        ));
        if let Some(local) = &loopback_http_listener {
            log_message(format_args!(
                "wodenbase HTTP SQL/MCP listening on {} (loopback HTTP)",
                local.local_addr()?,
            ));
        }
        Some(tokio::spawn(async move {
            server
                .run_with_listeners(listener, loopback_http_listener)
                .await
        }))
    } else {
        None
    };
    let server = MysqlServer::with_tls(addr, engine, tls_acceptor, registry);

    log_message(format_args!(
        "wodenbase listening on {addr}; startup={}ms",
        startup_started.elapsed().as_millis(),
    ));
    log_message(format_args!("TLS: {ssl_status}"));
    log_message(format_args!(
        "Binlog: {} | Slow SQL threshold: {}ms",
        if config.binlog.enabled { "ON" } else { "OFF" },
        config.slow_sql_ms,
    ));
    log_message("wodenbase startup complete; ready for connections");
    let result = server.run_with_listener(listener).await;
    if let Some(task) = rest_task {
        task.await
            .map_err(|_| std::io::Error::other("REST listener task failed"))??;
    }
    result
}

#[derive(Debug, Clone)]
struct Config {
    host: IpAddr,
    port: u16,
    data_dir: PathBuf,
    slow_sql_ms: u64,
    ssl_cert: Option<PathBuf>,
    ssl_key: Option<PathBuf>,
    ssl_mode: SslMode,
    binlog: BinlogConfig,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SslMode {
    Auto,
    Disabled,
}

impl SslMode {
    fn parse(value: &str) -> Self {
        match value.trim().to_ascii_lowercase().as_str() {
            "auto" | "on" | "enabled" | "enable" => Self::Auto,
            "disabled" | "disable" | "off" | "0" | "false" => Self::Disabled,
            other => panic!("invalid ssl mode: {other}"),
        }
    }
}

impl Config {
    fn from_startup() -> Self {
        let host = startup_config::var("WB_HOST")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(IpAddr::V4(Ipv4Addr::UNSPECIFIED));
        let port = startup_config::var("WB_PORT")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(startup_config::DEFAULT_PORT);
        let data_dir = startup_config::var("WB_DATA_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("./data"));
        let slow_sql_ms = startup_config::var("WB_SLOW_SQL_MS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(QueryLogConfig::DEFAULT_SLOW_SQL_MS);
        let ssl_cert = startup_config::var("WB_SSL_CERT").ok().map(PathBuf::from);
        let ssl_key = startup_config::var("WB_SSL_KEY").ok().map(PathBuf::from);
        let ssl_mode = startup_config::var("WB_SSL_MODE")
            .ok()
            .map(|value| SslMode::parse(&value))
            .unwrap_or(SslMode::Auto);
        let binlog = wodenbase::binlog::config_from_env_defaults();

        Self {
            host,
            port,
            data_dir,
            slow_sql_ms,
            ssl_cert,
            ssl_key,
            ssl_mode,
            binlog: binlog.normalize(),
        }
    }
}

fn print_help() {
    println!("Offline recovery: wodenbase admin reset-root-password --help");
    println!(
        "Usage: wodenbase [OPTIONS]\n\
         \x20      wodenbase backup <COMMAND> [OPTIONS]\n\
         \x20      wodenbase graph-import MANIFEST --data-dir NEW_DIRECTORY [--workers N]\n\
         \nStartup configuration:\n\
         \x20 --config PATH                  Read one explicit MySQL-style option file\n\
         \x20 --host ADDRESS                 Listen address (default 0.0.0.0)\n\
         \x20 --port PORT                    MySQL protocol port (default {default_port})\n\
         \x20 --data-dir PATH                Data directory (default ./data)\n\
         \x20 --init-connect SQL             SQL initialization for new client connections\n\
         \x20 --slow-sql-ms MS               Legacy slow SQL threshold\n\
         \x20 --ssl-mode auto|disabled       TLS advertisement mode\n\
         \x20 --ssl-cert PATH --ssl-key PATH Configured TLS certificate and key\n\
         \nMCP server (shared REST HTTP listener):\n\
         \x20 --mcp-enabled ON|OFF           Enable /mcp (default OFF)\n\
         \x20 --mcp-max-inflight N           MCP SQL concurrency (default 16)\n\
         \x20 --mcp-max-result-rows N        Result row ceiling (default 1000)\n\
         \x20 --mcp-max-result-bytes N       Response ceiling (default 1048576)\n\
         \x20 --mcp-allowed-origins JSON     Exact HTTP origins (default [])\n\
         \nREST SQL server:\n\
         \x20 --rest-enabled ON|OFF          Enable REST SQL (default OFF)\n\
         \x20 --rest-host IP --rest-port N    REST address (default 127.0.0.1:8739)\n\
         \x20 --rest-tls-mode required|disabled  HTTPS by default; plaintext loopback only\n\
         \x20 --rest-loopback-http-addr IP:PORT  Optional loopback HTTP endpoint alongside HTTPS\n\
         \nHTTP SQL calls:\n\
         \x20 --http-enabled ON|OFF          Enable HTTP SQL calls (default ON)\n\
         \x20 --http-local-config PATH       Optional node egress/CA/account policy\n\
         \x20 --http-max-inflight N          Maximum concurrent requests (default 32)\n\
         \x20 --http-max-queue N             Maximum queued requests (default 128)\n\
         \x20 --http-memory-limit-mb N       HTTP memory ceiling (default 128 MiB)\n\
         \nImmutable backup query:\n\
         \x20 --backup-repository PATH|URI   Backup repository (requires --base)\n\
         \x20 --base ID --runtime-dir PATH   Query a sealed baseline; runtime stays external\n\
         \nLogging and binlog:\n\
         \x20 --general-log --slow-query-log Enable query logs\n\
         \x20 --log-output VALUE             FILE|TABLE|FILE,TABLE|NONE\n\
         \x20 --log-bin --server-id N        Enable row binlog source\n\
         \x20 --binlog-checksum CRC32|NONE   Binlog checksum\n\
         \x20 --sync-binlog N                Binlog fsync interval\n\
         \nOptions accept both --name VALUE and --name=VALUE. Configuration files are\n\
         read only when --config is specified; [wodenbase] overrides [mysqld].\n\
         \x20 -h, --help                      Print this help",
        default_port = startup_config::DEFAULT_PORT,
    );
}
