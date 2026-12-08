use std::{env, io, process};

fn launch() -> io::Result<i32> {
    let launcher = env::current_exe()
        .and_then(|path| path.canonicalize())
        .map_err(|error| io::Error::other(format!("cannot locate the backup launcher: {error}")))?;
    let companion = launcher
        .with_file_name("wodenbase")
        .with_extension(env::consts::EXE_EXTENSION);
    let mut command = process::Command::new(&companion);
    command.arg("backup").args(env::args_os().skip(1));

    #[cfg(unix)]
    let result = {
        use std::os::unix::process::CommandExt;
        Err(command.exec())
    };
    #[cfg(not(unix))]
    let result = command.status().map(|status| status.code().unwrap_or(1));

    result.map_err(|error| {
        io::Error::new(
            error.kind(),
            format!("cannot start companion {}: {error}", companion.display()),
        )
    })
}

fn main() {
    match launch() {
        Ok(code) => process::exit(code),
        Err(error) => {
            eprintln!("wodenbase-backup: {error}");
            process::exit(1);
        }
    }
}
