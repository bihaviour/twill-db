//! `twilldb` — project scaffolding for the Twill DB engine.
//!
//! Generates a ready-to-run starter app for a chosen client (Bun today; node /
//! php / rust on the roadmap), selecting the storage backend purely by the
//! connection string it writes. The binary (`src/main.rs`) is a thin shim over
//! [`cli_main`]; [`run_cli`] is the dispatch core, factored out so tests can
//! assert exit codes without spawning a process — the same shape as
//! `twill-bench`.

#[cfg(feature = "manage")]
pub mod manage;
pub mod prompt;
pub mod scaffold;

use std::io::IsTerminal;
use std::path::PathBuf;

use scaffold::{Backend, Client, Request};

/// Process exit codes.
pub mod exit {
    /// Success.
    pub const OK: i32 = 0;
    /// Generation failure (I/O, refused overwrite).
    pub const ERROR: i32 = 1;
    /// Bad flags / usage / unknown subcommand.
    pub const USAGE: i32 = 2;
}

/// CLI entry point (the `twilldb` binary is a thin shim over this). Computes the
/// exit code and terminates the process with it.
pub fn cli_main() {
    std::process::exit(run_cli(&std::env::args().collect::<Vec<_>>()));
}

/// The dispatch core, factored out of [`cli_main`] so tests can assert exit
/// codes without spawning a process.
pub fn run_cli(args: &[String]) -> i32 {
    let cmd = args.get(1).map(String::as_str).unwrap_or("help");
    let rest = &args[2.min(args.len())..];

    match cmd {
        "help" | "-h" | "--help" => {
            print_help();
            exit::OK
        }
        "version" | "-V" | "--version" => {
            println!("twilldb {}", env!("CARGO_PKG_VERSION"));
            exit::OK
        }
        "new" => run_new(rest),
        "init" => run_init(rest),
        // Management half (spec 19), behind the `manage` feature. The verbs are
        // recognized either way so a lean build can explain how to get them.
        "sql" | "shell" | "tables" | "describe" | "migrate" | "gen" | "seed" | "stats"
        | "branch" | "db" | "serve" | "schema" | "dump" | "restore" => run_manage(cmd, rest),
        other => {
            eprintln!("error: unknown subcommand '{other}'\n");
            print_help();
            exit::USAGE
        }
    }
}

/// Dispatch a management subcommand. With the `manage` feature this links the
/// engine and runs the command; without it, the command is recognized but
/// unavailable, so we explain how to get the management build.
#[cfg(feature = "manage")]
fn run_manage(cmd: &str, rest: &[String]) -> i32 {
    manage::dispatch(cmd, rest)
}

#[cfg(not(feature = "manage"))]
fn run_manage(cmd: &str, _rest: &[String]) -> i32 {
    eprintln!(
        "error: `{cmd}` is a database-management command, not included in this build.\n\
         This is the lean scaffolder build (spec 18). Rebuild with the management\n\
         half enabled:  cargo install twilldb-cli --features manage\n\
         (the release binaries ship with it on)."
    );
    exit::USAGE
}

/// Parsed `--flags`, shared by `new` and `init`. `None` means "not specified on
/// the command line": on a terminal the wizard prompts for those; otherwise the
/// non-interactive path fills them with defaults.
struct Flags {
    client: Option<Client>,
    backend: Option<Backend>,
    vector: Option<bool>,
    /// `--yes`/`-y`: accept defaults, never prompt.
    yes: bool,
}

/// Split `args` into positionals and flags. Returns a usage error string on a
/// bad flag or a flag missing its value.
fn parse_flags(args: &[String]) -> Result<(Vec<String>, Flags), String> {
    let mut positionals = Vec::new();
    let mut client = None;
    let mut backend = None;
    let mut vector = None;
    let mut yes = false;

    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "--client" | "-c" => client = Some(Client::parse(value(&mut it, "--client")?)?),
            "--backend" | "-b" => backend = Some(Backend::parse(value(&mut it, "--backend")?)?),
            "--vector" => vector = Some(true),
            "--yes" | "-y" => yes = true,
            s if s.starts_with('-') => return Err(format!("unknown flag '{s}'")),
            other => positionals.push(other.to_string()),
        }
    }
    Ok((
        positionals,
        Flags {
            client,
            backend,
            vector,
            yes,
        },
    ))
}

/// Pull the next value for a flag, or report it as missing.
fn value<'a>(it: &mut std::slice::Iter<'a, String>, flag: &str) -> Result<&'a str, String> {
    it.next()
        .map(String::as_str)
        .ok_or_else(|| format!("{flag} requires a value"))
}

fn run_new(args: &[String]) -> i32 {
    let (positionals, flags) = match parse_flags(args) {
        Ok(v) => v,
        Err(e) => return usage_err(&e),
    };
    let name_arg = match positionals.as_slice() {
        [] => None,
        [name] => Some(name.clone()),
        _ => return usage_err("new takes a single project name"),
    };
    if let Some(n) = &name_arg {
        if let Err(e) = scaffold::validate_name(n) {
            return usage_err(&e);
        }
    }

    let (name, client, backend, vector) = if interactive(&flags) {
        match run_wizard(name_arg, &flags, true) {
            Ok(Some(a)) => (a.name, a.client, a.backend, a.vector),
            Ok(None) => {
                println!("aborted.");
                return exit::OK;
            }
            Err(e) => {
                eprintln!("error: reading input: {e}");
                return exit::ERROR;
            }
        }
    } else {
        let name = match name_arg {
            Some(n) => n,
            None => return usage_err("new requires a project name: twilldb new <name>"),
        };
        (
            name,
            flags.client.unwrap_or(Client::Bun),
            flags.backend.unwrap_or(Backend::File),
            flags.vector.unwrap_or(false),
        )
    };

    let req = Request {
        dir: PathBuf::from(&name),
        name,
        client,
        backend,
        vector,
    };
    generate(&req, true)
}

fn run_init(args: &[String]) -> i32 {
    let (positionals, flags) = match parse_flags(args) {
        Ok(v) => v,
        Err(e) => return usage_err(&e),
    };
    if !positionals.is_empty() {
        return usage_err(
            "init takes no positional arguments (it scaffolds into the current directory)",
        );
    }
    let dir = match std::env::current_dir() {
        Ok(d) => d,
        Err(e) => {
            eprintln!("error: cannot read current directory: {e}");
            return exit::ERROR;
        }
    };
    let name = dir
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("app")
        .to_string();
    if let Err(e) = scaffold::validate_name(&name) {
        return usage_err(&format!(
            "current directory name '{name}' is not a usable project name ({e}); \
             use `twilldb new <name>` instead"
        ));
    }

    let (client, backend, vector) = if interactive(&flags) {
        match run_wizard(Some(name.clone()), &flags, false) {
            Ok(Some(a)) => (a.client, a.backend, a.vector),
            Ok(None) => {
                println!("aborted.");
                return exit::OK;
            }
            Err(e) => {
                eprintln!("error: reading input: {e}");
                return exit::ERROR;
            }
        }
    } else {
        (
            flags.client.unwrap_or(Client::Bun),
            flags.backend.unwrap_or(Backend::File),
            flags.vector.unwrap_or(false),
        )
    };

    let req = Request {
        name,
        dir,
        client,
        backend,
        vector,
    };
    generate(&req, false)
}

/// Run generation and print the outcome.
fn generate(req: &Request, is_new: bool) -> i32 {
    match scaffold::generate(req, is_new) {
        Ok(written) => {
            print_success(req, is_new, written.len());
            exit::OK
        }
        Err(e) => {
            eprintln!("error: {e}");
            e.code()
        }
    }
}

/// Whether to run the interactive wizard: not suppressed by `--yes`, and stdin
/// is a real terminal (so CI / pipes never block waiting on a prompt).
fn interactive(flags: &Flags) -> bool {
    !flags.yes && std::io::stdin().is_terminal()
}

/// Drive the wizard against stdin/stdout.
fn run_wizard(
    name: Option<String>,
    flags: &Flags,
    need_name: bool,
) -> std::io::Result<Option<prompt::Answers>> {
    let stdin = std::io::stdin();
    let mut input = stdin.lock();
    let mut out = std::io::stdout();
    prompt::wizard(
        &mut input,
        &mut out,
        name,
        flags.client,
        flags.backend,
        flags.vector,
        need_name,
    )
}

fn usage_err(msg: &str) -> i32 {
    eprintln!("error: {msg}\n");
    print_help();
    exit::USAGE
}

fn print_success(req: &Request, is_new: bool, count: usize) {
    let vec = if req.vector { ", vector starter" } else { "" };
    let verb = if is_new { "created" } else { "scaffolded into" };
    let target = if is_new {
        format!("{}/", req.dir.display())
    } else {
        req.dir.display().to_string()
    };
    println!(
        "{} {} ({} files — {} client, {} backend{})\n",
        verb,
        target,
        count,
        req.client.as_str(),
        backend_label(req.backend),
        vec
    );
    println!("next steps:");
    if is_new {
        println!("  cd {}", req.name);
    }
    for step in install_steps(req.client) {
        println!("  {step}");
    }
}

/// The install + run commands for a client's starter.
fn install_steps(client: Client) -> &'static [&'static str] {
    match client {
        Client::Bun => &["bun install", "bun run start"],
        Client::Node => &["npm install", "npm start"],
        Client::Php => &["composer install", "composer start"],
        Client::Rust => &[],
    }
}

fn backend_label(backend: Backend) -> &'static str {
    match backend {
        Backend::File => "file",
        Backend::S3 => "s3",
    }
}

fn print_help() {
    eprintln!(
        "twilldb — scaffold a Twill DB starter project\n\
         \n\
         usage:\n\
         \x20 twilldb new <name> [options]   create a new project in ./<name>\n\
         \x20 twilldb init [options]         scaffold into the current directory\n\
         \x20 twilldb version                print the version\n\
         \x20 twilldb help                   show this help\n\
         \n\
         options:\n\
         \x20 -c, --client <bun|node|php>    client ecosystem (default: bun)\n\
         \x20                                a native rust starter is on the roadmap\n\
         \x20 -b, --backend <file|s3>        storage backend / connection string (default: file)\n\
         \x20     --vector                   include a vector-search (HNSW) starter\n\
         \x20 -y, --yes                      accept defaults; never prompt\n\
         \n\
         On a terminal, any option you omit is asked interactively; pass --yes (or\n\
         run non-interactively, e.g. in CI) to take the defaults instead.\n\
         \n\
         examples:\n\
         \x20 twilldb new notes\n\
         \x20 twilldb new web --client node\n\
         \x20 twilldb new api --client php\n\
         \x20 twilldb new search --vector\n\
         \x20 twilldb new app --backend s3\n\
         \x20 twilldb init\n\
         \n\
         management commands (open a real database; spec 19):\n\
         \x20 twilldb sql <url> \"<query>\"    run a statement/query (--json for JSON)\n\
         \x20 twilldb shell <url>            interactive SQL REPL\n\
         \x20 twilldb tables|describe <url>  inspect the schema\n\
         \x20 twilldb migrate new|up|status  author and apply migrations\n\
         \x20 twilldb gen types <url>        TypeScript types for @twilldb/bun\n\
         \x20 twilldb seed|stats <url>       run a seed script / show stats\n\
         \x20 twilldb branch create|list|delete   manage copy-on-write branches\n\
         \x20 twilldb dump | restore              logical backup (schema + data) and restore\n\
         \x20 twilldb db reset <url>         drop, re-migrate, and re-seed a database\n\
         \x20 twilldb db purge|verify-erased   erase old history (GDPR) / prove a value is gone\n\
         \x20 twilldb schema dump <url>      print reconstructed CREATE TABLE DDL\n\
         \x20 twilldb dump|restore           logical backup (schema + data) / restore\n\
         \x20 twilldb db checksum <url>      row counts + data checksums (verify a restore)\n\
         \x20 twilldb serve <url>            run the engine behind a Postgres-wire listener\n\
         <url> is file:// (embedded — the CLI is the single writer, so use it on a\n\
         local or stopped database). These need the management build (--features manage)."
    );
}
