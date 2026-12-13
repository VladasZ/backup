use std::collections::{HashMap, HashSet};
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use croner::Cron;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::location::Location;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(rename = "backup", default)]
    pub jobs: Vec<BackupJob>,
}

pub const ARCHIVE_EXTENSION: &str = "tar.lz4";

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BackupJob {
    pub name: String,
    pub source: Location,
    pub destinations: Vec<Destination>,
    pub cron: String,
    pub retention: Option<RetentionConfig>,
    pub pre: Option<String>,

    #[serde(default)]
    pub exclude: Vec<String>,
}

/// Where a job writes its backups. A destination with a key holds an
/// encrypted store, which the key file opens. Everywhere else, in the state
/// and in reports, a destination is named by its location alone.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct Destination {
    pub location: Location,
    pub key: Option<PathBuf>,
}

impl From<Location> for Destination {
    fn from(location: Location) -> Self {
        Self {
            location,
            key: None,
        }
    }
}

impl Display for Destination {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        Display::fmt(&self.location, formatter)
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct EncryptedDestination {
    path: Location,
    key: PathBuf,
}

#[derive(Deserialize)]
#[serde(
    untagged,
    expecting = "a destination path, or a table with the path and key of an encrypted destination"
)]
enum RawDestination {
    Plain(Location),
    Encrypted(EncryptedDestination),
}

impl<'de> Deserialize<'de> for Destination {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Ok(match RawDestination::deserialize(deserializer)? {
            RawDestination::Plain(location) => location.into(),
            RawDestination::Encrypted(table) => Self {
                location: table.path,
                key: Some(table.key),
            },
        })
    }
}

// A plain destination is written as its location alone, so stored state
// whose destinations are plain strings keeps reading.
impl Serialize for Destination {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match &self.key {
            None => self.location.serialize(serializer),
            Some(key) => EncryptedDestination {
                path: self.location.clone(),
                key: key.clone(),
            }
            .serialize(serializer),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionConfig {
    pub count: Option<usize>,
    pub age: Option<String>,
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let contents = fs::read_to_string(path)
            .with_context(|| format!("read configuration {}", path.display()))?;
        let config: Self = toml::from_str(&contents)
            .with_context(|| format!("parse configuration {}", path.display()))?;
        config.validate()?;
        Ok(config)
    }

    // A configuration with no jobs is valid. A service that writes this file
    // has a normal state where nothing is scheduled yet, and the daemon should
    // idle and wait for a reload rather than refuse to start.
    pub fn validate(&self) -> Result<()> {
        let mut names = HashSet::new();
        let mut keys: HashMap<&Location, &Option<PathBuf>> = HashMap::new();
        for job in &self.jobs {
            job.validate()?;
            if !names.insert(&job.name) {
                bail!("duplicate backup job name {:?}", job.name);
            }
            // Jobs that share a destination share its store, which is
            // either plain or opened by exactly one key.
            for destination in &job.destinations {
                let key = keys
                    .entry(&destination.location)
                    .or_insert(&destination.key);
                if **key != destination.key {
                    bail!("jobs that share destination {destination} must give it the same key");
                }
            }
        }
        Ok(())
    }

    pub fn job(&self, name: &str) -> Result<&BackupJob> {
        self.jobs
            .iter()
            .find(|job| job.name == name)
            .with_context(|| format!("unknown backup job {name:?}"))
    }
}

pub fn check_job_name(name: &str) -> Result<()> {
    if name.is_empty()
        || !name
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || "._-".contains(character))
    {
        bail!("job name {name:?} may contain only letters, numbers, '.', '_', and '-'");
    }
    Ok(())
}

impl BackupJob {
    pub fn validate(&self) -> Result<()> {
        check_job_name(&self.name)?;
        if self.destinations.is_empty() {
            bail!("job {:?} must have at least one destination", self.name);
        }
        if self.cron.split_whitespace().count() != 5 {
            bail!("job {:?} cron must contain exactly five fields", self.name);
        }
        self.cron
            .parse::<Cron>()
            .with_context(|| format!("job {:?} has an invalid cron expression", self.name))?;
        let mut destinations = HashSet::new();
        for destination in &self.destinations {
            let location = &destination.location;
            if self.source == *location || self.source.contains(location) {
                bail!(
                    "job {:?} destination {destination} is inside its source",
                    self.name
                );
            }
            if !destinations.insert(location) {
                bail!("job {:?} repeats destination {destination}", self.name);
            }
            if let Some(key) = &destination.key
                && !key.is_absolute()
            {
                bail!(
                    "job {:?} destination {destination} has a key file path that is not absolute",
                    self.name
                );
            }
        }
        if let Some(retention) = &self.retention {
            retention
                .validate()
                .with_context(|| format!("job {:?} has invalid retention settings", self.name))?;
        }
        for pattern in &self.exclude {
            if pattern.trim().is_empty() {
                bail!("job {:?} contains an empty exclusion pattern", self.name);
            }
        }
        if let Some(pre) = &self.pre
            && pre.trim().is_empty()
        {
            bail!("job {:?} has an empty pre command", self.name);
        }
        Ok(())
    }

    pub fn schedule(&self) -> Result<Cron> {
        self.cron.parse().context("validated cron became invalid")
    }

    /// The destination of this job at `location`.
    pub fn destination(&self, location: &Location) -> Result<&Destination> {
        self.destinations
            .iter()
            .find(|destination| destination.location == *location)
            .with_context(|| format!("job {:?} has no destination {location}", self.name))
    }
}

impl RetentionConfig {
    pub fn validate(&self) -> Result<()> {
        match (&self.count, &self.age) {
            (None, None) => bail!("retention must contain either count or age"),
            (Some(_), Some(_)) => bail!("retention count and age are mutually exclusive"),
            (Some(0), None) => bail!("retention count must be greater than zero"),
            (Some(_), None) => Ok(()),
            (None, Some(age)) => {
                let duration = humantime::parse_duration(age)
                    .with_context(|| format!("invalid retention age {age:?}"))?;
                if duration.is_zero() {
                    bail!("retention age must be greater than zero");
                }
                Ok(())
            }
        }
    }

    pub fn age_duration(&self) -> Result<Option<Duration>> {
        self.age
            .as_ref()
            .map(|age| {
                humantime::parse_duration(age).context("validated retention age became invalid")
            })
            .transpose()
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::{Config, Destination};
    use crate::location::Location;

    fn parse(destinations: &str) -> Config {
        toml::from_str(&format!(
            r#"
[[backup]]
name = "notes"
source = "/source"
destinations = [{destinations}]
cron = "0 4 * * *"
"#
        ))
        .unwrap()
    }

    #[test]
    fn a_destination_is_a_path_or_a_table_with_a_key() {
        let config =
            parse(r#""/plain", { path = "ssh://tunnel/srv/notes", key = "/keys/offsite.key" }"#);
        config.validate().unwrap();
        let destinations = &config.jobs[0].destinations;
        assert_eq!(destinations[0].key, None);
        assert_eq!(
            destinations[1].key,
            Some(PathBuf::from("/keys/offsite.key"))
        );
        assert_eq!(destinations[1].to_string(), "ssh://tunnel/srv/notes");
    }

    #[test]
    fn a_plain_destination_serializes_as_the_old_string() {
        let plain = Destination::from(Location::Local(PathBuf::from("/plain")));
        assert_eq!(serde_json::to_string(&plain).unwrap(), r#""/plain""#);
        let back: Destination = serde_json::from_str(r#""/plain""#).unwrap();
        assert_eq!(back, plain);
        let encrypted = Destination {
            key: Some(PathBuf::from("/keys/a.key")),
            ..plain
        };
        let json = serde_json::to_string(&encrypted).unwrap();
        assert_eq!(json, r#"{"path":"/plain","key":"/keys/a.key"}"#);
        assert_eq!(
            serde_json::from_str::<Destination>(&json).unwrap(),
            encrypted
        );
    }

    #[test]
    fn a_key_path_must_be_absolute_and_shared_folders_share_their_key() {
        let relative = parse(r#"{ path = "/store", key = "offsite.key" }"#);
        assert!(relative.validate().is_err());
        assert!(
            toml::from_str::<Config>(
                r#"
[[backup]]
name = "notes"
source = "/source"
destinations = [{ path = "/store", key = "/keys/a.key", extra = 1 }]
cron = "0 4 * * *"
"#
            )
            .is_err()
        );

        let mut shared = parse(r#"{ path = "/store", key = "/keys/a.key" }"#);
        let mut other = shared.jobs[0].clone();
        other.name = "other".to_owned();
        other.destinations[0].key = Some(PathBuf::from("/keys/b.key"));
        shared.jobs.push(other);
        let error = shared.validate().unwrap_err();
        assert!(format!("{error:#}").contains("same key"));
    }

    #[test]
    fn parses_multiple_jobs() {
        let config: Config = toml::from_str(
            r#"
[[backup]]
name = "documents"
source = "/source"
destinations = ["/destination"]
cron = "0 2 * * *"
retention = { count = 30 }
exclude = ["*.tmp"]

[[backup]]
name = "photos"
source = "ssh://pc1/mnt/photos"
destinations = ["/archive"]
cron = "0 4 * * 0"
"#,
        )
        .unwrap();
        config.validate().unwrap();
        assert_eq!(config.jobs.len(), 2);
    }

    #[test]
    fn rejects_both_retention_modes() {
        let config: Config = toml::from_str(
            r#"
[[backup]]
name = "bad"
source = "/source"
destinations = ["/destination"]
cron = "0 2 * * *"
retention = { count = 3, age = "2d" }
"#,
        )
        .unwrap();
        assert!(config.validate().is_err());
    }

    #[test]
    fn example_configuration_stays_valid() {
        let config: Config = toml::from_str(include_str!("../../../config.example.toml")).unwrap();
        config.validate().unwrap();
        assert_eq!(config.jobs.len(), 4);
    }
}
