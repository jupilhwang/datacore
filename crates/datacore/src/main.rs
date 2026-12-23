// DataCore Rust skeleton entry point.
// The broker logic is ported incrementally; see docs/plan.md.
use std::process::ExitCode;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        None | Some("help") | Some("-h") | Some("--help") => {
            println!("DataCore {} (Rust skeleton)", env!("CARGO_PKG_VERSION"));
            println!("Usage: datacore <broker|topic|produce|consume|group|acl|cluster|offset|health|version>");
            ExitCode::SUCCESS
        }
        Some("version") | Some("-v") | Some("--version") => {
            println!("DataCore {}", env!("CARGO_PKG_VERSION"));
            ExitCode::SUCCESS
        }
        Some(cmd) => {
            eprintln!(
                "Command '{}' is not implemented in the Rust skeleton yet",
                cmd
            );
            ExitCode::from(1)
        }
    }
}
