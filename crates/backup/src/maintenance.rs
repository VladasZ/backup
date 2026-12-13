//! Work the daemon does between scheduled backups: a full verify of every
//! destination once a week, and importing archives from the old format one
//! at a time. Each step is short enough that a backup coming due waits at
//! most for one of them.

use std::collections::{HashMap, HashSet, VecDeque};

use anyhow::Result;
use chrono::{DateTime, Duration, Utc};
use tracing::{error, info, warn};

use crate::archive::parse_archive_name;
use crate::config::{Config, Destination};
use crate::destination;
use crate::location::Location;
use crate::lock::AppLock;
use crate::repair::{destinations_with_peers, verify_destination};
use crate::runner::Runner;
use crate::ssh;
use crate::state::State;

pub const VERIFY_EVERY_DAYS: i64 = 7;
// A verify that ended in an error is tried again after an hour, not a week.
// So is one whose destination did not answer, like a machine that is off
// most of the day, or sooner once a copy reached that destination.
const RETRY_MINUTES: i64 = 60;
// How the problem of a verify that ended in an error starts, as opposed to
// one that found damage it could not repair.
const VERIFY_FAILED: &str = "verify failed: ";
const IMPORT_RESCAN_MINUTES: i64 = 60;
// A failed import is tried again after a day, since the cause can be as
// passing as a remote that was offline.
const IMPORT_RETRY_HOURS: i64 = 24;

// The daemon is the only writer of verify times, so they are cached and idle
// ticks never open the state database.
#[derive(Default)]
pub struct Maintenance {
    imports: VecDeque<(Vec<Destination>, String)>,
    next_scan: Option<DateTime<Utc>>,
    verified: HashMap<Location, DateTime<Utc>>,
    /// The destinations whose last verify ended in an error, read from the
    /// state database once.
    failed: Option<HashSet<Location>>,
    /// The destinations that did not answer, with the time to try again.
    waiting: HashMap<Location, DateTime<Utc>>,
}

/// Whether a verify is due: a week after the last one, or an hour after one
/// that ended in an error.
pub fn verify_due(last: DateTime<Utc>, failed: bool, now: DateTime<Utc>) -> bool {
    now - last >= Duration::days(VERIFY_EVERY_DAYS)
        || (failed && now - last >= Duration::minutes(RETRY_MINUTES))
}

fn failed_destinations(state: &State) -> Result<HashSet<Location>> {
    Ok(state
        .verify_problems()?
        .into_iter()
        .filter(|(_, problem)| problem.starts_with(VERIFY_FAILED))
        .filter_map(|(location, _)| location.parse().ok())
        .collect())
}

/// The destinations whose verify is due now, for `backup status`.
pub fn due_verifies(config: &Config, state: &State, now: DateTime<Utc>) -> Result<Vec<String>> {
    let failed = failed_destinations(state)?;
    let mut due = Vec::new();
    for (destination, _) in destinations_with_peers(config) {
        if let Some(last) = state.last_verified(&destination.location)?
            && verify_due(last, failed.contains(&destination.location), now)
        {
            due.push(destination.to_string());
        }
    }
    Ok(due)
}

/// How a verify went.
enum Verified {
    Done { failed: bool },
    NotReached,
}

impl Maintenance {
    /// Runs at most one verify or one import. Returns whether it did work.
    pub fn step(&mut self, runner: &mut Runner, now: DateTime<Utc>) -> Result<bool> {
        if let Some((destination, peers)) = self.due_verification(runner, now)? {
            match verify(runner, &destination, &peers, now)? {
                Verified::Done { failed } => {
                    let set = self.failed.get_or_insert_with(HashSet::new);
                    if failed {
                        set.insert(destination.location.clone());
                    } else {
                        set.remove(&destination.location);
                    }
                    self.verified.insert(destination.location, now);
                }
                Verified::NotReached => {
                    self.waiting
                        .insert(destination.location, now + Duration::minutes(RETRY_MINUTES));
                }
            }
            return Ok(true);
        }
        if self.imports.is_empty() && self.next_scan.is_none_or(|next| now >= next) {
            self.scan(runner, now)?;
            self.next_scan = Some(now + Duration::minutes(IMPORT_RESCAN_MINUTES));
        }
        let Some((destinations, name)) = self.imports.pop_front() else {
            return Ok(false);
        };
        import(runner, &destinations, &name)?;
        Ok(true)
    }

    fn scan(&mut self, runner: &Runner, now: DateTime<Utc>) -> Result<()> {
        let failed: HashSet<(String, String)> = runner
            .state
            .import_failures()?
            .into_iter()
            .filter(|failure| now - failure.at < Duration::hours(IMPORT_RETRY_HOURS))
            .map(|failure| (failure.destination, failure.archive))
            .collect();
        // The same archive usually sits in several destinations. They are
        // grouped by name so it is read once and written to all of them.
        let mut groups: Vec<(Vec<Destination>, String)> = Vec::new();
        for (destination, _) in destinations_with_peers(&runner.config) {
            match destination::legacy(&destination) {
                Ok(names) => {
                    for name in names {
                        if failed.contains(&(destination.to_string(), name.clone())) {
                            continue;
                        }
                        match groups.iter_mut().find(|(_, known)| *known == name) {
                            Some((locations, _)) => locations.push(destination.clone()),
                            None => groups.push((vec![destination.clone()], name)),
                        }
                    }
                }
                Err(error) => {
                    warn!(%destination, error = %format!("{error:#}"), "could not look for old archives to import");
                }
            }
        }
        groups.sort_by_key(|(_, name)| created(name));
        self.imports.extend(groups);
        if !self.imports.is_empty() {
            info!(
                archives = self.imports.len(),
                "found old archives to import"
            );
        }
        Ok(())
    }
}

impl Maintenance {
    // A destination seen for the first time starts its clock now, so it is
    // verified a week later rather than at once.
    fn due_verification(
        &mut self,
        runner: &Runner,
        now: DateTime<Utc>,
    ) -> Result<Option<(Destination, Vec<Destination>)>> {
        if self.failed.is_none() {
            self.failed = Some(failed_destinations(&runner.state)?);
        }
        for (destination, peers) in destinations_with_peers(&runner.config) {
            if let Some(retry) = self.waiting.get(&destination.location).copied() {
                let tried = retry - Duration::minutes(RETRY_MINUTES);
                let reached = runner
                    .reached_at(&destination.location)
                    .is_some_and(|at| at > tried);
                if now < retry && !reached {
                    continue;
                }
                self.waiting.remove(&destination.location);
                return Ok(Some((destination, peers)));
            }
            let last = match self.verified.get(&destination.location) {
                Some(last) => *last,
                None => {
                    let last = match runner.state.last_verified(&destination.location)? {
                        Some(last) => last,
                        None => {
                            runner.state.set_last_verified(&destination.location, now)?;
                            now
                        }
                    };
                    self.verified.insert(destination.location.clone(), last);
                    last
                }
            };
            let failed = self
                .failed
                .as_ref()
                .is_some_and(|failed| failed.contains(&destination.location));
            if verify_due(last, failed, now) {
                return Ok(Some((destination, peers)));
            }
        }
        Ok(None)
    }
}

fn verify(
    runner: &mut Runner,
    destination: &Destination,
    peers: &[Destination],
    now: DateTime<Utc>,
) -> Result<Verified> {
    // A destination that does not answer is not damaged and not a problem.
    // Its verify waits, see RETRY_MINUTES.
    if let Location::Ssh(remote) = &destination.location
        && !ssh::answers(remote)
    {
        info!(%destination, "the destination does not answer, its verify waits");
        return Ok(Verified::NotReached);
    }
    let operation_lock = AppLock::exclusive(&runner.paths.operation_lock)?;
    info!(%destination, "starting the weekly verify");
    let outcome = verify_destination(destination, peers);
    drop(operation_lock);
    // The attempt is recorded whatever the result, so a destination that
    // cannot be read is retried next week, not every second. What went wrong
    // stays in the state database for health to report.
    runner.state.set_last_verified(&destination.location, now)?;
    let failed = outcome.is_err();
    match outcome {
        Ok(outcome) if outcome.problems.is_empty() => {
            runner
                .state
                .set_verify_problem(&destination.location, None)?;
            info!(%destination, packs = outcome.check.packs, repaired = outcome.repaired, "weekly verify finished");
        }
        Ok(outcome) => {
            let problem = outcome.problems.join("; ");
            error!(%destination, %problem, "weekly verify left damage it could not repair");
            runner
                .state
                .set_verify_problem(&destination.location, Some(&problem))?;
        }
        Err(verify_error) => {
            let problem = format!("{VERIFY_FAILED}{verify_error:#}");
            error!(%destination, %problem, "weekly verify failed");
            runner
                .state
                .set_verify_problem(&destination.location, Some(&problem))?;
        }
    }
    Ok(Verified::Done { failed })
}

fn import(runner: &mut Runner, destinations: &[Destination], name: &str) -> Result<()> {
    let operation_lock = AppLock::exclusive(&runner.paths.operation_lock)?;
    let imported = destination::import(destinations, name);
    drop(operation_lock);
    match imported {
        Ok(report) => {
            info!(
                archive = report.name,
                size = report.size,
                destinations = destinations.len(),
                "imported an old archive"
            );
            for destination in destinations {
                runner
                    .state
                    .clear_import_failure(&destination.location, name)?;
            }
        }
        Err(import_error) => {
            let message = format!("{import_error:#}");
            error!(archive = name, error = %message, "could not import an old archive; it is kept as it is");
            for destination in destinations {
                runner
                    .state
                    .record_import_failure(&destination.location, name, &message)?;
            }
        }
    }
    Ok(())
}

fn created(name: &str) -> Option<DateTime<Utc>> {
    parse_archive_name(name).map(|parsed| parsed.created)
}

#[cfg(test)]
mod tests {
    use chrono::{Duration, TimeZone, Utc};

    use super::verify_due;

    // The failure this prevents: a destination that was off at its weekly
    // verify waits a whole week, and health stays red all that time.
    #[test]
    fn a_failed_verify_is_due_after_an_hour_and_a_good_one_after_a_week() {
        let now = Utc.with_ymd_and_hms(2026, 12, 5, 12, 0, 0).unwrap();
        assert!(!verify_due(now - Duration::minutes(59), true, now));
        assert!(verify_due(now - Duration::minutes(60), true, now));
        assert!(!verify_due(now - Duration::days(6), false, now));
        assert!(verify_due(now - Duration::days(7), false, now));
    }
}
