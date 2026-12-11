//! Windows Service Control Manager integration.
//!
//! The normal server entry point is console-oriented.  This module adds the
//! small amount of SCM plumbing needed to register the same executable as a
//! Windows service and to translate `SERVICE_CONTROL_STOP` into the engine's
//! existing graceful-shutdown coordinator.
//!
//! Usage:
//!   wodenbase.exe --install-service --service-name wodenbase --config E:\mydb\wodenbase.ini
//!   sc.exe start wodenbase
//!   sc.exe stop wodenbase
//!   wodenbase.exe --uninstall-service --service-name wodenbase

use std::ffi::c_void;
use std::io;
use std::path::Path;
use std::ptr::{null, null_mut};
use std::sync::atomic::{AtomicPtr, Ordering};
use std::sync::OnceLock;

use windows_sys::Win32::Foundation::GetLastError;
use windows_sys::Win32::System::Services::{
    CloseServiceHandle, ControlService, CreateServiceW, DeleteService, OpenSCManagerW,
    OpenServiceW, RegisterServiceCtrlHandlerW, SetServiceStatus, StartServiceCtrlDispatcherW,
    StartServiceW, SC_MANAGER_CONNECT, SC_MANAGER_CREATE_SERVICE, SERVICE_ACCEPT_STOP,
    SERVICE_ALL_ACCESS, SERVICE_AUTO_START, SERVICE_CONTROL_SHUTDOWN, SERVICE_CONTROL_STOP,
    SERVICE_ERROR_NORMAL, SERVICE_QUERY_STATUS, SERVICE_RUNNING, SERVICE_START_PENDING,
    SERVICE_STATUS, SERVICE_STATUS_HANDLE, SERVICE_STOP, SERVICE_STOPPED, SERVICE_STOP_PENDING,
    SERVICE_TABLE_ENTRYW, SERVICE_WIN32_OWN_PROCESS,
};

const DEFAULT_SERVICE_NAME: &str = "wodenbase";
const DEFAULT_DISPLAY_NAME: &str = "Wodenbase";
const STOP_WAIT_HINT_MS: u32 = 30_000;

static STATUS_HANDLE: AtomicPtr<c_void> = AtomicPtr::new(null_mut());
static SERVICE_ARGS: OnceLock<Vec<String>> = OnceLock::new();
static SERVICE_NAME_W: OnceLock<Vec<u16>> = OnceLock::new();

/// Handle service-only command lines before the ordinary startup parser sees
/// flags it does not know.  `None` means this is a normal server invocation.
pub fn dispatch(args: &[String]) -> Option<io::Result<()>> {
    if args.iter().any(|arg| arg == "--install-service") {
        return Some(install(args));
    }
    if args.iter().any(|arg| arg == "--uninstall-service") {
        return Some(uninstall(args));
    }
    if args.iter().any(|arg| arg == "--service") {
        return Some(run(args));
    }
    None
}

fn install(args: &[String]) -> io::Result<()> {
    let (name, mut server_args) = take_service_name(args);
    server_args.retain(|arg| arg != "--install-service" && !arg.starts_with("--service-start"));
    let start = args.iter().any(|arg| arg == "--service-start");
    let exe = std::env::current_exe()?;
    let service_command = service_command_line(&exe, &name, &server_args);

    let manager = unsafe { OpenSCManagerW(null(), null(), SC_MANAGER_CREATE_SERVICE) };
    if manager.is_null() {
        return Err(last_error("OpenSCManagerW"));
    }

    let name_w = wide(&name);
    let display = format!("{DEFAULT_DISPLAY_NAME} ({name})");
    let display_w = wide(&display);
    let command_w = wide(&service_command);
    let service = unsafe {
        CreateServiceW(
            manager,
            name_w.as_ptr(),
            display_w.as_ptr(),
            SERVICE_ALL_ACCESS,
            SERVICE_WIN32_OWN_PROCESS,
            SERVICE_AUTO_START,
            SERVICE_ERROR_NORMAL,
            command_w.as_ptr(),
            null(),
            null_mut(),
            null(),
            null(),
            null(),
        )
    };
    if service.is_null() {
        let err = last_error("CreateServiceW");
        unsafe { CloseServiceHandle(manager) };
        return Err(err);
    }

    if start {
        let started = unsafe { StartServiceW(service, 0, null()) };
        if started == 0 {
            let err = last_error("StartServiceW");
            unsafe {
                CloseServiceHandle(service);
                CloseServiceHandle(manager);
            }
            return Err(err);
        }
    }

    unsafe {
        CloseServiceHandle(service);
        CloseServiceHandle(manager);
    }
    println!("wodenbase: installed Windows service '{name}'");
    println!("wodenbase: binary path: {service_command}");
    if start {
        println!("wodenbase: service start requested");
    } else {
        println!("wodenbase: start it with: sc.exe start {name}");
    }
    Ok(())
}

fn uninstall(args: &[String]) -> io::Result<()> {
    let (name, _) = take_service_name(args);
    let manager = unsafe { OpenSCManagerW(null(), null(), SC_MANAGER_CONNECT) };
    if manager.is_null() {
        return Err(last_error("OpenSCManagerW"));
    }
    let name_w = wide(&name);
    let service = unsafe {
        OpenServiceW(
            manager,
            name_w.as_ptr(),
            SERVICE_STOP | SERVICE_QUERY_STATUS | 0x00010000, /* DELETE */
        )
    };
    if service.is_null() {
        let err = last_error("OpenServiceW");
        unsafe { CloseServiceHandle(manager) };
        return Err(err);
    }

    // Best-effort stop: a service that is already stopped reports
    // ERROR_SERVICE_NOT_ACTIVE, which is not an uninstall failure.
    let mut status = empty_status(SERVICE_STOPPED);
    unsafe {
        ControlService(service, SERVICE_CONTROL_STOP, &mut status);
    }
    let deleted = unsafe { DeleteService(service) };
    let err = if deleted == 0 {
        Some(last_error("DeleteService"))
    } else {
        None
    };
    unsafe {
        CloseServiceHandle(service);
        CloseServiceHandle(manager);
    }
    if let Some(err) = err {
        return Err(err);
    }
    println!("wodenbase: removed Windows service '{name}'");
    Ok(())
}

fn run(args: &[String]) -> io::Result<()> {
    let (name, server_args) = take_service_name(args);
    let server_args = strip_service_flags(server_args);
    SERVICE_ARGS
        .set(server_args)
        .map_err(|_| io::Error::other("service arguments were initialized twice"))?;
    SERVICE_NAME_W
        .set(wide(&name))
        .map_err(|_| io::Error::other("service name was initialized twice"))?;

    let mut name_w = wide(&name);
    let table = [
        SERVICE_TABLE_ENTRYW {
            lpServiceName: name_w.as_mut_ptr(),
            lpServiceProc: Some(service_main),
        },
        SERVICE_TABLE_ENTRYW::default(),
    ];
    let result = unsafe { StartServiceCtrlDispatcherW(table.as_ptr()) };
    if result == 0 {
        return Err(last_error("StartServiceCtrlDispatcherW"));
    }
    Ok(())
}

unsafe extern "system" fn service_main(_argc: u32, _argv: *mut *mut u16) {
    let Some(name_w) = SERVICE_NAME_W.get() else {
        return;
    };
    let handle = unsafe { RegisterServiceCtrlHandlerW(name_w.as_ptr(), Some(service_control)) };
    if handle.is_null() {
        return;
    }
    STATUS_HANDLE.store(handle, Ordering::Release);
    set_status(SERVICE_START_PENDING, 0, 0, 10_000);

    let args = SERVICE_ARGS.get().cloned().unwrap_or_default();
    let server = std::thread::Builder::new()
        .name("wodenbase-service".to_string())
        .spawn(move || {
            if let Err(err) = super::run_main(args) {
                eprintln!("wodenbase: service server exited: {err}");
            }
        });

    set_status(SERVICE_RUNNING, SERVICE_ACCEPT_STOP, 0, 0);
    match server {
        Ok(handle) => {
            let _ = handle.join();
        }
        Err(err) => {
            eprintln!("wodenbase: unable to start service server thread: {err}");
        }
    }
    set_status(SERVICE_STOPPED, 0, 0, 0);
}

unsafe extern "system" fn service_control(control: u32) {
    if control != SERVICE_CONTROL_STOP && control != SERVICE_CONTROL_SHUTDOWN {
        return;
    }
    set_status(SERVICE_STOP_PENDING, 0, 1, STOP_WAIT_HINT_MS);
    // The engine owns the actual shutdown sequence.  It stops accepting
    // connections, drains active transactions and flushes WAL/undo before
    // the service thread returns.
    wodenbase::mysql::shutdown::request_shutdown(
        wodenbase::mysql::shutdown::ShutdownSource::Signal("Windows service stop"),
        wodenbase::mysql::shutdown::ShutdownIntent::Halt,
    );
}

fn set_status(state: u32, accepted: u32, checkpoint: u32, wait_hint: u32) {
    let handle = STATUS_HANDLE.load(Ordering::Acquire);
    if handle.is_null() {
        return;
    }
    let mut status = empty_status(state);
    status.dwControlsAccepted = accepted;
    status.dwCheckPoint = checkpoint;
    status.dwWaitHint = wait_hint;
    unsafe {
        SetServiceStatus(handle as SERVICE_STATUS_HANDLE, &status);
    }
}

fn empty_status(state: u32) -> SERVICE_STATUS {
    SERVICE_STATUS {
        dwServiceType: SERVICE_WIN32_OWN_PROCESS,
        dwCurrentState: state,
        dwControlsAccepted: 0,
        dwWin32ExitCode: 0,
        dwServiceSpecificExitCode: 0,
        dwCheckPoint: 0,
        dwWaitHint: 0,
    }
}

fn take_service_name(args: &[String]) -> (String, Vec<String>) {
    let mut name = DEFAULT_SERVICE_NAME.to_string();
    let mut rest = Vec::new();
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        if arg == "--service-name" {
            if let Some(value) = iter.next() {
                name = value.clone();
            }
        } else if let Some(value) = arg.strip_prefix("--service-name=") {
            name = value.to_string();
        } else {
            rest.push(arg.clone());
        }
    }
    (name, rest)
}

fn strip_service_flags(args: Vec<String>) -> Vec<String> {
    args.into_iter()
        .filter(|arg| arg != "--service" && !arg.starts_with("--service-start"))
        .collect()
}

fn service_command_line(exe: &Path, name: &str, server_args: &[String]) -> String {
    let mut parts = vec![quote(exe.to_string_lossy().as_ref())];
    parts.push("--service".to_string());
    parts.push("--service-name".to_string());
    parts.push(quote(name));
    parts.extend(server_args.iter().map(|arg| quote(arg)));
    parts.join(" ")
}

fn quote(value: &str) -> String {
    if value.is_empty()
        || value
            .bytes()
            .any(|byte| byte.is_ascii_whitespace() || byte == b'"')
    {
        format!("\"{}\"", value.replace('"', "\\\""))
    } else {
        value.to_string()
    }
}

fn wide(value: &str) -> Vec<u16> {
    value.encode_utf16().chain(std::iter::once(0)).collect()
}

fn last_error(operation: &str) -> io::Error {
    let code = unsafe { GetLastError() };
    io::Error::new(
        io::Error::from_raw_os_error(code as i32).kind(),
        format!("{operation} failed with Windows error {code}"),
    )
}
