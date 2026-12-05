mod api;
mod enrollment;
mod fcm;
mod mailbox;
mod policy;
mod store;

use std::{
    collections::HashMap,
    env,
    io::{self, IsTerminal},
    net::SocketAddr,
    path::PathBuf,
    time::Duration,
};

use api::{Auth, State};
use clap::{Parser, Subcommand};
use rusqlite::{Transaction, TransactionBehavior};
use store::Store;

#[derive(Parser)]
#[command(
    name = "ai-notify-relay",
    version,
    about = "AI Notify Relay Server and Management"
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Subcommand)]
enum Commands {
    /// Start the HTTP relay daemon (default)
    Serve,
    /// Inspect or edit the persisted Relay policy and local administrator grants
    Settings {
        #[arg(long)]
        db: Option<PathBuf>,
        #[command(subcommand)]
        action: Option<SettingsAction>,
    },
    /// Create a consistent online backup snapshot of the SQLite database
    Backup {
        #[arg(long, help = "Path to source SQLite database file")]
        db: PathBuf,
        #[arg(long, help = "Path to destination backup file")]
        output: PathBuf,
    },
    /// Restore an SQLite database from a backup snapshot
    Restore {
        #[arg(long, help = "Path to backup snapshot input file")]
        input: PathBuf,
        #[arg(long, help = "Path to target database file")]
        db: PathBuf,
        #[arg(long, help = "Reset stream_id to signal clients to re-synchronize")]
        reset_stream_id: bool,
    },
    /// Prune old events and orphaned push delivery records
    Prune {
        #[arg(long, help = "Path to SQLite database file")]
        db: PathBuf,
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..=36500), help = "Prune events older than N days")]
        older_than_days: Option<i64>,
        #[arg(long, value_parser = clap::value_parser!(i64).range(0..), help = "Keep only the latest N events")]
        keep_last: Option<i64>,
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..=36500), help = "Prune completed push records older than N days")]
        delivery_older_than_days: Option<i64>,
        #[arg(long, help = "Reclaim file space after backup with the relay stopped")]
        compact: bool,
        #[arg(long, help = "Preview deletions without changing records")]
        dry_run: bool,
    },
}

#[derive(Subcommand)]
enum SettingsAction {
    Show,
    Audit,
    Preview {
        #[arg(long)]
        policy: PathBuf,
    },
    Set {
        #[arg(long)]
        policy: PathBuf,
        #[arg(long)]
        revision: i64,
        #[arg(long)]
        confirm_cleanup: bool,
    },
    AdminIssue {
        name: String,
    },
    AdminList,
    AdminRevoke {
        id: uuid::Uuid,
    },
}

fn database_path(path: Option<PathBuf>) -> PathBuf {
    path.or_else(|| env::var_os("AINOTIFY_DB").map(PathBuf::from))
        .unwrap_or_else(|| "ainotify.sqlite3".into())
}

fn show<T: serde::Serialize>(data: T) -> Result<(), Box<dyn std::error::Error>> {
    println!("{}", serde_json::to_string_pretty(&data)?);
    Ok(())
}

fn policy_file(path: &PathBuf) -> Result<policy::Policy, Box<dyn std::error::Error>> {
    let value: policy::Policy = serde_json::from_slice(&std::fs::read(path)?)?;
    if !value.validate() {
        return Err("invalid retention policy".into());
    }
    Ok(value)
}

fn save_policy(
    db: &rusqlite::Connection,
    update: policy::Update,
) -> Result<(), Box<dyn std::error::Error>> {
    let result = policy::save(db, update, None).map_err(|err| match err {
        policy::SaveError::Unauthorized => "management grant refused".into(),
        policy::SaveError::Invalid => "invalid retention policy".into(),
        policy::SaveError::Stale => "settings revision changed; reload settings".into(),
        policy::SaveError::Confirmation => {
            "cleanup confirmation required; preview before applying".into()
        }
        policy::SaveError::Database(err) => Box::<dyn std::error::Error>::from(err),
    })?;
    show(result)
}

fn edit_policy(mut policy: policy::Policy) -> io::Result<Option<policy::Policy>> {
    let mut line = String::new();
    println!(
        "Body mode (full/summary/metadata) [{:?}], Enter to keep, q to cancel:",
        policy.body_mode
    );
    if io::stdin().read_line(&mut line)? == 0 {
        return Ok(None);
    }
    policy.body_mode = match line.trim() {
        "" => policy.body_mode,
        "full" => policy::BodyMode::Full,
        "summary" => policy::BodyMode::Summary,
        "metadata" => policy::BodyMode::Metadata,
        "q" => return Ok(None),
        _ => {
            println!("Invalid body mode");
            return Ok(None);
        }
    };
    let mut body_bytes = policy.max_body_bytes.map(|bytes| bytes as i64);
    for (label, field) in [
        ("Maximum bytes per body", &mut body_bytes),
        ("Event retention in days", &mut policy.keep_days),
        ("Maximum events", &mut policy.max_events),
        ("Maximum stored event bytes", &mut policy.max_event_bytes),
        (
            "Completed delivery retention in days",
            &mut policy.delivery_days,
        ),
    ] {
        let current = field
            .map(|n| n.to_string())
            .unwrap_or_else(|| String::from("default"));
        println!("{label} [{current}], Enter to keep, off to clear, q to cancel:");
        line.clear();
        if io::stdin().read_line(&mut line)? == 0 {
            return Ok(None);
        }
        match line.trim() {
            "" => (),
            "off" => *field = None,
            "q" => return Ok(None),
            value => match value.parse::<i64>() {
                Ok(value) if value > 0 => *field = Some(value),
                _ => {
                    println!("Invalid number");
                    return Ok(None);
                }
            },
        }
    }
    policy.max_body_bytes = body_bytes.map(|bytes| usize::try_from(bytes).unwrap_or(usize::MAX));
    if !policy.validate() {
        println!("A value is outside the allowed range");
        return Ok(None);
    }
    Ok(Some(policy))
}

fn settings_menu(db: &rusqlite::Connection) -> Result<(), Box<dyn std::error::Error>> {
    loop {
        println!(
            "\n1. Status\n2. Edit retention policy\n3. List management grants\n4. Policy changes\n0. Exit"
        );
        let mut choice = String::new();
        if io::stdin().read_line(&mut choice)? == 0 || choice.trim() == "0" {
            return Ok(());
        }
        match choice.trim() {
            "1" => show(policy::status(db)?)?,
            "2" => {
                let current = policy::load(db)?;
                let Some(next) = edit_policy(current.policy)? else {
                    continue;
                };
                show(policy::preview(db, &next)?)?;
                println!("Type APPLY to save this revision and accept the proposed cleanup:");
                let mut confirmation = String::new();
                io::stdin().read_line(&mut confirmation)?;
                if confirmation.trim() == "APPLY"
                    && let Err(err) = save_policy(
                        db,
                        policy::Update {
                            expected_revision: current.revision,
                            policy: next,
                            confirm_cleanup: true,
                        },
                    )
                {
                    eprintln!("{err}");
                }
            }
            "3" => show(policy::admins(db)?)?,
            "4" => show(policy::audit(db)?)?,
            _ => println!("Choose 1, 2, 3, 4 or 0."),
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    match cli.command.unwrap_or(Commands::Serve) {
        Commands::Serve => run_server().await,
        Commands::Settings { db, action } => {
            let store = Store::open(database_path(db))?;
            match action {
                None if io::stdin().is_terminal() => settings_menu(&store.db),
                None | Some(SettingsAction::Show) => show(policy::status(&store.db)?),
                Some(SettingsAction::Audit) => show(policy::audit(&store.db)?),
                Some(SettingsAction::Preview { policy }) => {
                    show(policy::preview(&store.db, &policy_file(&policy)?)?)
                }
                Some(SettingsAction::Set {
                    policy,
                    revision,
                    confirm_cleanup,
                }) => save_policy(
                    &store.db,
                    policy::Update {
                        expected_revision: revision,
                        policy: policy_file(&policy)?,
                        confirm_cleanup,
                    },
                ),
                Some(SettingsAction::AdminIssue { name })
                    if !name.trim().is_empty()
                        && name.len() <= 128
                        && !name.chars().any(char::is_control) =>
                {
                    show(policy::issue_admin(&store.db, name.trim())?)
                }
                Some(SettingsAction::AdminIssue { .. }) => Err("invalid grant name".into()),
                Some(SettingsAction::AdminList) => show(policy::admins(&store.db)?),
                Some(SettingsAction::AdminRevoke { id }) => {
                    show(serde_json::json!({"revoked": policy::revoke_admin(&store.db, id)?}))
                }
            }
        }
        Commands::Backup { db, output } => {
            let store = Store::open(db)?;
            store.backup(output)?;
            println!("Backup completed successfully.");
            Ok(())
        }
        Commands::Restore {
            input,
            db,
            reset_stream_id,
        } => {
            let store = Store::restore(input, db, reset_stream_id)?;
            println!(
                "Database restored successfully. stream_id={}",
                store.stream_id()
            );
            Ok(())
        }
        Commands::Prune {
            db,
            older_than_days,
            keep_last,
            delivery_older_than_days,
            compact,
            dry_run,
        } => {
            let store = Store::open(db)?;
            let tx = Transaction::new_unchecked(&store.db, TransactionBehavior::Immediate)?;
            let impact = policy::selection(
                &tx,
                older_than_days.map(policy::cutoff),
                keep_last,
                None,
                delivery_older_than_days.map(policy::cutoff),
                !dry_run,
            )?;
            if dry_run {
                return show(impact);
            }
            tx.commit()?;
            println!("Pruned {} events.", impact.events);
            println!("Pruned {} push records.", impact.deliveries);
            if compact {
                store.compact()?;
                println!("Compacted the database.");
            }
            Ok(())
        }
    }
}

async fn run_server() -> Result<(), Box<dyn std::error::Error>> {
    let listen: SocketAddr = env::var("AINOTIFY_LISTEN")
        .unwrap_or_else(|_| "127.0.0.1:8787".into())
        .parse()?;
    let database = database_path(None);
    let reader =
        env::var("AINOTIFY_READER_TOKEN").map_err(|_| "AINOTIFY_READER_TOKEN is required")?;
    let writers: HashMap<String, String> = serde_json::from_str(
        &env::var("AINOTIFY_WRITERS").map_err(|_| "AINOTIFY_WRITERS is required")?,
    )
    .map_err(|_| "AINOTIFY_WRITERS must be a JSON object of device IDs and tokens")?;
    let inbox_token = env::var("AINOTIFY_INBOX_TOKEN");
    let inbox_token = match inbox_token {
        Ok(token) => Some(token),
        Err(env::VarError::NotPresent) => None,
        Err(error) => return Err(error.into()),
    };
    let fcm_config = fcm::FcmConfig::from_env();
    let admin = env::var("AINOTIFY_ENROLL_TOKEN").ok();
    let auth = Auth::new(&reader, writers, inbox_token.as_deref())?
        .with_enrollment_admin(admin.as_deref())?;
    let state = State::new(Store::open(database)?, auth);
    let for_cleanup = state.store_arc();
    tokio::spawn(async move {
        let mut timer = tokio::time::interval(Duration::from_secs(5));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            timer.tick().await;
            let store = for_cleanup.clone();
            let _ = tokio::task::spawn_blocking(move || {
                if let Ok(store) = store.lock()
                    && let Err(err) = policy::run_due(&store.db)
                {
                    eprintln!("Retention cleanup failed: {err}");
                }
            })
            .await;
        }
    });
    let fcm_tx = fcm::start_dispatcher(state.store_arc(), fcm_config);
    let state = state.with_fcm_notifier(fcm_tx);
    let listener = tokio::net::TcpListener::bind(listen).await?;
    println!("AINotify relay listening on {}", listener.local_addr()?);
    axum::serve(listener, api::router(state)).await?;
    Ok(())
}
