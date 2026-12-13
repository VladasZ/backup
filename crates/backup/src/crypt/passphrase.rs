use std::io::{BufRead, IsTerminal, Write, stderr, stdin};

use anyhow::{Context, Result, bail};
use rustix::termios::{LocalModes, OptionalActions, Termios, tcgetattr, tcsetattr};
use tracing::warn;
use zeroize::Zeroizing;

pub const MIN_LEN: usize = 12;

/// A new passphrase. A terminal asks twice with the typing hidden. Without a
/// terminal it is the first line of standard input, for scripts and tests.
pub fn read_new() -> Result<Zeroizing<String>> {
    let passphrase = read_line("New passphrase: ")?;
    if passphrase.chars().count() < MIN_LEN {
        bail!("a passphrase needs at least {MIN_LEN} characters");
    }
    if stdin().is_terminal() {
        let again = read_line("Type it again: ")?;
        if *again != *passphrase {
            bail!("the 2 passphrases differ");
        }
    }
    Ok(passphrase)
}

pub fn read_existing() -> Result<Zeroizing<String>> {
    read_line("Passphrase: ")
}

fn read_line(prompt: &str) -> Result<Zeroizing<String>> {
    let mut line = Zeroizing::new(String::new());
    if stdin().is_terminal() {
        let mut error = stderr().lock();
        write!(error, "{prompt}")?;
        error.flush()?;
        let hidden = Hidden::start()?;
        stdin()
            .lock()
            .read_line(&mut line)
            .context("read the passphrase")?;
        drop(hidden);
        writeln!(error)?;
    } else {
        stdin()
            .lock()
            .read_line(&mut line)
            .context("read the passphrase from standard input")?;
    }
    let trimmed = Zeroizing::new(line.trim_end_matches(['\r', '\n']).to_owned());
    if trimmed.is_empty() {
        bail!("no passphrase was given");
    }
    Ok(trimmed)
}

/// Turns off the echo of the terminal until dropped.
struct Hidden {
    original: Termios,
}

impl Hidden {
    fn start() -> Result<Self> {
        let original = tcgetattr(stdin()).context("read the terminal settings")?;
        let mut hidden = original.clone();
        hidden.local_modes.remove(LocalModes::ECHO);
        tcsetattr(stdin(), OptionalActions::Now, &hidden).context("hide the typing")?;
        Ok(Self { original })
    }
}

impl Drop for Hidden {
    fn drop(&mut self) {
        if let Err(error) = tcsetattr(stdin(), OptionalActions::Now, &self.original) {
            warn!(%error, "could not turn the terminal echo back on");
        }
    }
}
