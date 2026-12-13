use std::path::PathBuf;

use clap::{Parser, Subcommand};

use crate::location::Location;

#[derive(Debug, Parser)]
#[command(version, about = "Reliable scheduled backups to local and SSH folders")]
pub struct Cli {
    #[arg(long, global = true)]
    pub config: Option<PathBuf>,

    #[arg(long, global = true)]
    pub json: bool,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    Daemon,
    Validate,
    Run {
        job: String,
    },
    Status,
    Logs {
        #[arg(short, long)]
        follow: bool,
    },
    List {
        job: Option<String>,
    },
    Restore {
        job: String,

        #[arg(default_value = "latest")]
        archive: String,

        #[arg(long)]
        to: Location,

        #[arg(long)]
        yes: bool,
    },
    Export {
        job: String,

        #[arg(default_value = "latest")]
        archive: String,

        #[arg(long)]
        to: PathBuf,
    },
    Verify {
        job: Option<String>,

        #[arg(long)]
        archive: Option<String>,
    },
    Prune {
        job: Option<String>,
    },
    History {
        job: Option<String>,
    },
    Forget {
        job: String,
    },
    /// The space each destination of a job takes on its disk.
    Usage {
        job: String,
    },
    /// Gives a job a new name, with its backups in every destination.
    Rename {
        old: String,
        new: String,
    },
    Health,
    Install,
    Uninstall,
    /// Makes key files and sets passphrases for encrypted destinations.
    Key {
        #[command(subcommand)]
        action: KeyCommand,
    },
    #[command(hide = true)]
    Agent,
}

#[derive(Debug, Subcommand)]
pub enum KeyCommand {
    /// Writes a new key file that only its owner can read.
    New { path: PathBuf },
    /// Sets the passphrase that opens an encrypted destination without its key file.
    Passphrase {
        job: String,

        #[arg(long)]
        destination: Option<Location>,
    },
    /// Writes a new key file for an encrypted destination, opened by its passphrase.
    Recover {
        job: String,

        #[arg(long)]
        destination: Option<Location>,
    },
}
