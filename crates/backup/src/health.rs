use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::path::Path;

use anyhow::Result;
use chrono::{DateTime, Duration, Utc};
use serde::Serialize;

use crate::archive::parse_archive_name;
use crate::config::Config;
use crate::daemon::unhandled_slot;
use crate::location::Location;
use crate::lock::is_locked;
use crate::maintenance::VERIFY_EVERY_DAYS;
use crate::state::{HistoryLine, State};

const GRACE_SECONDS: i64 = 3600;

// While the operation lock is held, a backup, delivery, or restore is moving
// data, so a slot or delivery older than one hour is expected, not a fault.
// The queue is serial, so other jobs are merely waiting behind it. The longer
// limit still catches an operation that is truly wedged.
const BUSY_GRACE_SECONDS: i64 = 24 * 3600;

// A destination over ssh is a machine that is off when nothing needs it,
// like a bee of the beekeeper power loop, started once a day to take the
// copies of that day. Its copies may wait 1 day before that is a fault.
const REMOTE_GRACE_SECONDS: i64 = 25 * 3600;

// A destination is verified every week. One day more before it counts as a
// problem leaves room for a verify that waited behind backups.
const VERIFY_OVERDUE_DAYS: i64 = VERIFY_EVERY_DAYS + 1;

#[derive(Debug, Serialize)]
pub struct HealthReport {
    pub healthy: bool,
    pub daemon_running: bool,
    pub busy: bool,
    pub jobs: Vec<JobHealth>,
}

#[derive(Debug, Serialize)]
pub struct JobHealth {
    pub name: String,
    pub healthy: bool,
    pub problems: Vec<String>,
}

pub fn check(
    config: &Config,
    state: &State,
    daemon_lock: &Path,
    operation_lock: &Path,
    now: DateTime<Utc>,
) -> Result<HealthReport> {
    let daemon_running = is_locked(daemon_lock)?;
    let busy = is_locked(operation_lock)?;
    let pending = state.status()?;
    let history = state.history()?;
    let verify_problems = state.verify_problems()?;
    let import_failures = state.import_failures()?;
    let grace = Duration::seconds(if busy {
        BUSY_GRACE_SECONDS
    } else {
        GRACE_SECONDS
    });
    let mut jobs = Vec::new();
    for job in &config.jobs {
        let mut problems = Vec::new();
        let last = state.last_scheduled(&job.name)?;
        if let Some(slot) = unhandled_slot(job, last, now)?
            && now - slot > grace
        {
            problems.push(format!(
                "scheduled backup for slot {} has not completed",
                slot.to_rfc3339()
            ));
        }
        for line in pending.iter().filter(|line| line.job == job.name) {
            let late = line
                .pending
                .iter()
                .filter(|destination| now - line.created_at > grace_for(destination, grace))
                .count();
            if late > 0 {
                problems.push(format!(
                    "{late} destination(s) still pending for archive {}",
                    line.archive
                ));
            }
        }
        for destination in &job.destinations {
            if let Some(last) = state.last_verified(&destination.location)?
                && now - last > Duration::days(VERIFY_OVERDUE_DAYS)
            {
                problems.push(format!(
                    "destination {destination} was last verified {}",
                    last.to_rfc3339()
                ));
            }
            let key = destination.to_string();
            for (_, problem) in verify_problems
                .iter()
                .filter(|(location, _)| *location == key)
            {
                problems.push(format!("verify of {destination}: {problem}"));
            }
        }
        if let Some(problem) = shrunk(&history, &job.name) {
            problems.push(problem);
        }
        for failure in &import_failures {
            if parse_archive_name(&failure.archive).is_some_and(|parsed| parsed.job == job.name) {
                problems.push(format!(
                    "old archive {} at {} could not be imported: {}",
                    failure.archive, failure.destination, failure.error
                ));
            }
        }
        jobs.push(JobHealth {
            name: job.name.clone(),
            healthy: problems.is_empty(),
            problems,
        });
    }
    let mut orphans: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for line in &pending {
        if config.jobs.iter().any(|job| job.name == line.job) {
            continue;
        }
        orphans.entry(line.job.clone()).or_default().push(format!(
            "archive {} has {} destination(s) pending but the job is not in the configuration",
            line.archive, line.pending_destinations
        ));
    }
    for (name, problems) in orphans {
        jobs.push(JobHealth {
            name,
            healthy: false,
            problems,
        });
    }
    let healthy = daemon_running && jobs.iter().all(|job| job.healthy);
    Ok(HealthReport {
        healthy,
        daemon_running,
        busy,
        jobs,
    })
}

fn grace_for(destination: &str, grace: Duration) -> Duration {
    match destination.parse::<Location>() {
        Ok(Location::Ssh(_)) => grace.max(Duration::seconds(REMOTE_GRACE_SECONDS)),
        Ok(Location::Local(_)) | Err(_) => grace,
    }
}

// A backup much smaller than the one before usually means data went missing
// from the source. The check clears by itself after the next normal backup.
fn shrunk(history: &[HistoryLine], job: &str) -> Option<String> {
    let mut runs: Vec<&HistoryLine> = history.iter().filter(|line| line.job == job).collect();
    runs.sort_by_key(|line| Reverse(line.created_at));
    let [newest, previous, ..] = runs.as_slice() else {
        return None;
    };
    (newest.size * 2 < previous.size).then(|| {
        format!(
            "newest archive {} is {} bytes, less than half of the {} bytes before it",
            newest.archive, newest.size, previous.size
        )
    })
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use chrono::{Duration, TimeZone, Utc};
    use tempfile::tempdir;

    use super::{check, shrunk};
    use crate::archive::Artifact;
    use crate::config::{BackupJob, Config};
    use crate::location::Location;
    use crate::state::{HistoryLine, State};

    fn config() -> Config {
        Config {
            jobs: vec![BackupJob {
                name: "documents".to_owned(),
                source: Location::Local(PathBuf::from("/source")),
                destinations: vec![Location::Local(PathBuf::from("/destination")).into()],
                cron: "0 2 * * *".to_owned(),
                retention: None,
                pre: None,
                exclude: Vec::new(),
            }],
        }
    }

    #[test]
    fn a_missed_slot_and_a_stopped_daemon_are_unhealthy() {
        let temporary = tempdir().unwrap();
        let state = State::open(&temporary.path().join("state.redb")).unwrap();
        let lock = temporary.path().join("daemon.lock");
        let operation = temporary.path().join("operation.lock");
        let now = Utc.with_ymd_and_hms(2026, 8, 28, 12, 0, 0).unwrap();

        let report = check(&config(), &state, &lock, &operation, now).unwrap();

        assert!(!report.healthy);
        assert!(!report.daemon_running);
        assert!(!report.jobs[0].healthy);
        assert!(report.jobs[0].problems[0].contains("has not completed"));
    }

    #[test]
    fn an_unhandled_slot_within_the_grace_period_is_not_a_problem() {
        let temporary = tempdir().unwrap();
        let state = State::open(&temporary.path().join("state.redb")).unwrap();
        let lock = temporary.path().join("daemon.lock");
        let operation = temporary.path().join("operation.lock");
        let now = Utc.with_ymd_and_hms(2026, 8, 28, 2, 30, 0).unwrap();

        let report = check(&config(), &state, &lock, &operation, now).unwrap();

        assert!(report.jobs[0].healthy);
    }

    // A backup that takes hours holds the operation lock the whole time, and a
    // health check during it must not page anyone. It still must once the run
    // exceeds the hard busy limit. The monthly cron keeps the latest slot old
    // enough to age past that limit.
    #[test]
    fn a_slow_slot_is_healthy_while_an_operation_runs_but_not_past_the_busy_limit() {
        let temporary = tempdir().unwrap();
        let state = State::open(&temporary.path().join("state.redb")).unwrap();
        let lock = temporary.path().join("daemon.lock");
        let operation = temporary.path().join("operation.lock");
        let mut monthly = config();
        monthly.jobs[0].cron = "0 2 1 * *".to_owned();
        let held = crate::lock::AppLock::exclusive(&operation).unwrap();

        let during_run = Utc.with_ymd_and_hms(2026, 8, 1, 20, 0, 0).unwrap();
        let report = check(&monthly, &state, &lock, &operation, during_run).unwrap();
        assert!(report.busy);
        assert!(report.jobs[0].healthy);

        let past_limit = Utc.with_ymd_and_hms(2026, 8, 3, 20, 0, 0).unwrap();
        let report = check(&monthly, &state, &lock, &operation, past_limit).unwrap();
        assert!(!report.jobs[0].healthy);

        drop(held);
        let report = check(&monthly, &state, &lock, &operation, during_run).unwrap();
        assert!(!report.busy);
        assert!(!report.jobs[0].healthy);
    }

    #[test]
    fn a_handled_slot_is_healthy_and_an_old_pending_delivery_is_not() {
        let temporary = tempdir().unwrap();
        let mut state = State::open(&temporary.path().join("state.redb")).unwrap();
        let lock = temporary.path().join("daemon.lock");
        let operation = temporary.path().join("operation.lock");
        let now = Utc.with_ymd_and_hms(2026, 8, 28, 12, 0, 0).unwrap();
        let slot = Utc.with_ymd_and_hms(2026, 8, 28, 2, 0, 0).unwrap();
        state.set_last_scheduled("documents", slot).unwrap();

        let report = check(&config(), &state, &lock, &operation, now).unwrap();
        assert!(report.jobs[0].healthy);

        let job = config().jobs[0].clone();
        let artifact = Artifact {
            name: "documents-archive.tar".to_owned(),
            checksum: "abc".to_owned(),
            size: 12,
            created_at: now - Duration::hours(2),
        };
        state.register_run(&artifact, &job, &[]).unwrap();

        let report = check(&config(), &state, &lock, &operation, now).unwrap();
        assert!(!report.jobs[0].healthy);
        assert!(report.jobs[0].problems[0].contains("still pending"));
    }

    // The failure this prevents: health red all day while the bees of the
    // power loop are off on purpose and their copies wait for the window.
    #[test]
    fn a_copy_for_an_ssh_destination_may_wait_a_day_and_a_local_one_may_not() {
        let temporary = tempdir().unwrap();
        let mut state = State::open(&temporary.path().join("state.redb")).unwrap();
        let lock = temporary.path().join("daemon.lock");
        let operation = temporary.path().join("operation.lock");
        let now = Utc.with_ymd_and_hms(2026, 8, 28, 12, 0, 0).unwrap();
        state
            .set_last_scheduled(
                "documents",
                Utc.with_ymd_and_hms(2026, 8, 28, 2, 0, 0).unwrap(),
            )
            .unwrap();
        let mut remote_config = config();
        let remote: Location = "ssh://tc4/home/vladas/backups".parse().unwrap();
        remote_config.jobs[0].destinations = vec![remote.clone().into()];
        let job = remote_config.jobs[0].clone();
        let archive = |hours: i64| Artifact {
            name: format!("documents-{hours}.tar"),
            checksum: "abc".to_owned(),
            size: 12,
            created_at: now - Duration::hours(hours),
        };
        state.register_run(&archive(20), &job, &[]).unwrap();
        let report = check(&remote_config, &state, &lock, &operation, now).unwrap();
        assert!(report.jobs[0].healthy, "{:?}", report.jobs[0].problems);
        assert_eq!(state.status().unwrap()[0].pending, [remote.to_string()]);

        state.register_run(&archive(26), &job, &[]).unwrap();
        let report = check(&remote_config, &state, &lock, &operation, now).unwrap();
        assert!(!report.jobs[0].healthy);
        assert_eq!(report.jobs[0].problems.len(), 1);

        let local = config();
        let job = local.jobs[0].clone();
        let temporary = tempdir().unwrap();
        let mut state = State::open(&temporary.path().join("state.redb")).unwrap();
        state
            .set_last_scheduled(
                "documents",
                Utc.with_ymd_and_hms(2026, 8, 28, 2, 0, 0).unwrap(),
            )
            .unwrap();
        state.register_run(&archive(2), &job, &[]).unwrap();
        let report = check(&local, &state, &lock, &operation, now).unwrap();
        assert!(!report.jobs[0].healthy);
    }

    fn line(archive: &str, size: u64, hours_ago: i64) -> HistoryLine {
        let now = Utc::now();
        HistoryLine {
            job: "documents".to_owned(),
            archive: archive.to_owned(),
            size,
            created_at: now - Duration::hours(hours_ago),
            completed_at: now - Duration::hours(hours_ago),
        }
    }

    #[test]
    fn a_backup_less_than_half_the_one_before_is_a_problem() {
        let history = [line("new", 40, 1), line("old", 100, 25)];
        assert!(shrunk(&history, "documents").is_some());
        let history = [line("new", 60, 1), line("old", 100, 25)];
        assert!(shrunk(&history, "documents").is_none());
        assert!(shrunk(&history[..1], "documents").is_none());
    }

    #[test]
    fn a_destination_not_verified_for_over_eight_days_is_a_problem() {
        let temporary = tempdir().unwrap();
        let state = State::open(&temporary.path().join("state.redb")).unwrap();
        let lock = temporary.path().join("daemon.lock");
        let operation = temporary.path().join("operation.lock");
        let now = Utc.with_ymd_and_hms(2026, 8, 28, 12, 0, 0).unwrap();
        state
            .set_last_scheduled(
                "documents",
                Utc.with_ymd_and_hms(2026, 8, 28, 2, 0, 0).unwrap(),
            )
            .unwrap();
        let destination = config().jobs[0].destinations[0].location.clone();

        state
            .set_last_verified(&destination, now - Duration::days(7))
            .unwrap();
        assert!(
            check(&config(), &state, &lock, &operation, now)
                .unwrap()
                .jobs[0]
                .healthy
        );

        state
            .set_last_verified(&destination, now - Duration::days(9))
            .unwrap();
        let report = check(&config(), &state, &lock, &operation, now).unwrap();
        assert!(report.jobs[0].problems[0].contains("last verified"));
    }
}
