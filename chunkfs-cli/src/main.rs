extern crate chunkfs;

use std::process::ExitCode;

use clap::Parser;

fn main() -> ExitCode {
    match chunkfscli::cli::Cli::parse().start() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::FAILURE
        }
    }
}
