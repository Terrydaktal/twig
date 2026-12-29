#[path = "../build-support/app_version_runtime.rs"]
mod app_version_runtime;

use clap::Parser;
#[cfg(feature = "jemalloc")]
use jemallocator::Jemalloc;
use std::io;

mod app;
mod cli;
mod fs_ops;
mod git;
mod model;
mod render;

#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;

fn main() {
    app_version_runtime::handle_cli();
    let cli = cli::Cli::parse();
    if cli.build_info {
        let info = fsx::build_info::BuildInfo {
            git_sha: env!("APP_VERSION_COMMIT"),
            git_dirty: env!("FSX_APP_GIT_DIRTY") == "true",
            ..fsx::build_info::current(env!("CARGO_PKG_NAME"), env!("CARGO_PKG_VERSION"))
        };
        fsx::build_info::print_json(info);
        return;
    }
    if let Err(error) = app::run(cli) {
        if error.kind() != io::ErrorKind::BrokenPipe {
            eprintln!("twig: {error}");
            std::process::exit(1);
        }
    }
}
