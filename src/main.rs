use std::{env, ffi::OsStr, process::ExitCode};

fn main() -> ExitCode {
    let mut args = env::args_os().skip(1);
    match (args.next().as_deref(), args.next()) {
        (None, None) => help(),
        (Some(flag), None) if flag == OsStr::new("--help") => help(),
        _ => {
            eprintln!("astro-router: control and relay modes are planned in docs/SPEC.md");
            ExitCode::FAILURE
        }
    }
}

fn help() -> ExitCode {
    println!(
        "Usage: astro-router [--help]\n\nRouter scaffold. See docs/SPEC.md for control and relay."
    );
    ExitCode::SUCCESS
}
