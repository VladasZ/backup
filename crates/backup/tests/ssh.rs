use std::fs;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

const BINARY: &str = env!("CARGO_BIN_EXE_backup");
const IMAGE: &str = "backup-test-sshd:1";
const CONTAINER: &str = "backup-test-sshd";
const COPY_CONTAINER: &str = "backup-test-sshd-copy";
const RENAME_CONTAINER: &str = "backup-test-sshd-rename";
const ENCRYPTED_CONTAINER: &str = "backup-test-sshd-encrypted";
const READY_WAIT: Duration = Duration::from_secs(60);

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("workspace root")
        .to_path_buf()
}

fn run(program: &str, arguments: &[&str]) -> Output {
    Command::new(program)
        .args(arguments)
        .output()
        .unwrap_or_else(|error| panic!("run {program} {arguments:?}: {error}"))
}

fn require(program: &str, arguments: &[&str]) -> String {
    let output = run(program, arguments);
    assert!(
        output.status.success(),
        "{program} {arguments:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

fn docker_available() -> bool {
    Command::new("docker")
        .arg("info")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

fn build_image() {
    let context = workspace_root().join("target/ssh-test");
    fs::create_dir_all(&context).expect("create image context");
    fs::write(
        context.join("Dockerfile"),
        r#"FROM debian:stable-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends openssh-server \
 && rm -rf /var/lib/apt/lists/*
RUN mkdir -p /run/sshd /root/.ssh /srv && chmod 700 /root/.ssh
RUN sed -i 's/^#*PermitRootLogin.*/PermitRootLogin prohibit-password/' /etc/ssh/sshd_config
CMD ["/usr/sbin/sshd", "-D", "-e"]
"#,
    )
    .expect("write Dockerfile");
    require(
        "docker",
        &[
            "build",
            "-t",
            IMAGE,
            context.to_str().expect("context path"),
        ],
    );
}

// A Linux host binary is not automatically usable inside the image. A NixOS
// build hardcodes a loader path under /nix/store that debian does not have, so
// the copy has to be proved by running it.
fn runs_in_image(binary: &Path) -> bool {
    Command::new("docker")
        .args([
            "run",
            "--rm",
            "-v",
            &format!("{}:/probe:ro", binary.display()),
            IMAGE,
            "/probe",
            "--version",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

fn agent_binary() -> PathBuf {
    let host = PathBuf::from(BINARY);
    if cfg!(target_os = "linux") && runs_in_image(&host) {
        return host;
    }
    let root = workspace_root();
    let target = root.join("target/linux-agent");
    let built = target.join("release/backup");
    if !built.exists() || sources_newer_than(&root.join("crates/backup/src"), &built) {
        require(
            "docker",
            &[
                "run",
                "--rm",
                "-v",
                &format!("{}:/src", root.display()),
                "-v",
                "backup-ssh-test-cargo:/usr/local/cargo/registry",
                "-w",
                "/src",
                "rust:1.97.1-slim",
                "cargo",
                "build",
                "--release",
                "--target-dir",
                "/src/target/linux-agent",
            ],
        );
    }
    assert!(
        built.exists(),
        "no Linux agent binary at {}",
        built.display()
    );
    built
}

fn sources_newer_than(sources: &Path, binary: &Path) -> bool {
    let built = fs::metadata(binary)
        .and_then(|metadata| metadata.modified())
        .expect("agent binary time");
    let mut pending = vec![sources.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory).expect("read source directory") {
            let entry = entry.expect("read source entry");
            let metadata = entry.metadata().expect("source entry metadata");
            if metadata.is_dir() {
                pending.push(entry.path());
            } else if metadata.modified().expect("source time") > built {
                return true;
            }
        }
    }
    false
}

struct RemoteHost {
    name: &'static str,
    port: u16,
    key: PathBuf,
}

impl RemoteHost {
    fn start(sandbox: &Path, name: &'static str) -> Self {
        build_image();
        let key = sandbox.join("id_ed25519");
        require(
            "ssh-keygen",
            &[
                "-q",
                "-t",
                "ed25519",
                "-N",
                "",
                "-f",
                key.to_str().expect("key path"),
            ],
        );

        run("docker", &["rm", "-f", name]);
        require(
            "docker",
            &["run", "-d", "--name", name, "-p", "127.0.0.1::22", IMAGE],
        );
        let published = require("docker", &["port", name, "22"]);
        let port = published
            .lines()
            .next()
            .and_then(|line| line.rsplit(':').next())
            .and_then(|value| value.parse().ok())
            .unwrap_or_else(|| panic!("no published port in {published:?}"));

        let public = format!("{}.pub", key.display());
        require(
            "docker",
            &["cp", &public, &format!("{name}:/root/.ssh/authorized_keys")],
        );
        require(
            "docker",
            &[
                "exec",
                name,
                "sh",
                "-c",
                "chown root:root /root/.ssh/authorized_keys && chmod 600 /root/.ssh/authorized_keys",
            ],
        );
        let agent = agent_binary();
        require(
            "docker",
            &[
                "cp",
                agent.to_str().expect("agent path"),
                &format!("{name}:/usr/local/bin/backup"),
            ],
        );

        let host = Self { name, port, key };
        host.write_ssh_config(sandbox);
        host.wait_until_ready(sandbox);
        host
    }

    fn wait_until_ready(&self, sandbox: &Path) {
        let deadline = Instant::now() + READY_WAIT;
        while Instant::now() < deadline {
            let ok = Command::new("ssh")
                .args(self.ssh_arguments(sandbox))
                .args(["root@127.0.0.1", "backup", "--version"])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .map(|status| status.success())
                .unwrap_or(false);
            if ok {
                return;
            }
            sleep(Duration::from_millis(200));
        }
        panic!("remote host did not become reachable within {READY_WAIT:?}");
    }

    fn ssh_arguments(&self, sandbox: &Path) -> Vec<String> {
        vec![
            "-F".to_owned(),
            sandbox
                .join("ssh_config")
                .to_str()
                .expect("ssh config path")
                .to_owned(),
            "-p".to_owned(),
            self.port.to_string(),
        ]
    }

    fn write_ssh_config(&self, sandbox: &Path) {
        let config = sandbox.join("ssh_config");
        fs::write(
            &config,
            format!(
                r#"Host *
  IdentityFile {}
  IdentitiesOnly yes
  StrictHostKeyChecking no
  UserKnownHostsFile /dev/null
  LogLevel ERROR
"#,
                self.key.display()
            ),
        )
        .expect("write ssh config");

        let bin = sandbox.join("bin");
        fs::create_dir_all(&bin).expect("create sandbox bin");
        let real = require("sh", &["-c", "command -v ssh"]);
        let shim = bin.join("ssh");
        fs::write(
            &shim,
            format!("#!/bin/sh\nexec {real} -F {} \"$@\"\n", config.display()),
        )
        .expect("write ssh shim");
        fs::set_permissions(&shim, PermissionsExt::from_mode(0o755))
            .expect("make ssh shim runnable");
    }

    fn uri(&self, path: &str) -> String {
        format!("ssh://root@127.0.0.1:{}{path}", self.port)
    }

    fn exec(&self, script: &str) -> String {
        require("docker", &["exec", self.name, "sh", "-c", script])
    }
}

impl Drop for RemoteHost {
    fn drop(&mut self) {
        let output = run("docker", &["rm", "-f", self.name]);
        if !output.status.success() {
            eprintln!(
                "could not remove the test container: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }
}

fn shim_path(sandbox: &Path) -> String {
    let existing = std::env::var("PATH").unwrap_or_default();
    format!("{}:{existing}", sandbox.join("bin").display())
}

fn backup_command(sandbox: &Path, arguments: &[&str]) -> Command {
    let mut command = Command::new(BINARY);
    command
        .arg("--config")
        .arg(sandbox.join("config.toml"))
        .args(arguments)
        .env("HOME", sandbox.join("home"))
        .env("XDG_CONFIG_HOME", sandbox.join("home"))
        .env("XDG_DATA_HOME", sandbox.join("state"))
        .env("XDG_STATE_HOME", sandbox.join("state"))
        .env("PATH", shim_path(sandbox));
    command
}

fn backup(sandbox: &Path, arguments: &[&str]) -> Output {
    backup_command(sandbox, arguments)
        .output()
        .expect("run backup")
}

/// Runs backup with `input` on its standard input, the way a passphrase is
/// given without a terminal.
fn backup_with_input(sandbox: &Path, arguments: &[&str], input: &str) -> Output {
    let mut child = backup_command(sandbox, arguments)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start backup");
    child
        .stdin
        .take()
        .expect("backup stdin")
        .write_all(input.as_bytes())
        .expect("write backup stdin");
    child.wait_with_output().expect("wait for backup")
}

fn backup_ok(sandbox: &Path, arguments: &[&str]) -> String {
    let output = backup(sandbox, arguments);
    assert!(
        output.status.success(),
        "backup {arguments:?} failed:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

// A backup is a recipe in the destination's recipes folder, named after the
// archive it rebuilds.
fn local_archives(destination: &Path) -> Vec<String> {
    let Ok(entries) = fs::read_dir(destination.join("recipes")) else {
        return Vec::new();
    };
    let mut names: Vec<String> = entries
        .filter_map(|entry| {
            let name = entry
                .expect("read destination entry")
                .file_name()
                .to_string_lossy()
                .into_owned();
            name.strip_suffix(".recipe").map(str::to_owned)
        })
        .filter(|name| name.ends_with(".tar.lz4"))
        .collect();
    names.sort();
    names
}

struct Case {
    name: &'static str,
    source: String,
    destination: String,
}

fn write_config(sandbox: &Path, case: &Case) {
    let body = format!(
        r#"[[backup]]
name = "{}"
source = "{}"
destinations = ["{}"]
cron = "0 2 * * *"
"#,
        case.name, case.source, case.destination
    );
    fs::write(sandbox.join("config.toml"), body).expect("write configuration");
}

#[test]
fn every_combination_of_local_and_ssh_endpoints_round_trips() {
    if !docker_available() {
        eprintln!("skipping: docker is not available");
        return;
    }

    let sandbox = tempfile::tempdir().expect("create sandbox");
    let root = sandbox.path().to_path_buf();
    for directory in ["home", "state", "source", "destination", "restored"] {
        fs::create_dir_all(root.join(directory)).expect("create sandbox directory");
    }
    fs::write(root.join("source/hello.txt"), "local content").expect("write local source");

    let remote = RemoteHost::start(&root, CONTAINER);
    remote.exec("mkdir -p /srv/source && printf 'remote content' > /srv/source/hello.txt");

    let local_source = root.join("source").display().to_string();
    let local_destination = root.join("destination").display().to_string();
    let cases = [
        Case {
            name: "local-local",
            source: local_source.clone(),
            destination: local_destination.clone(),
        },
        Case {
            name: "ssh-local",
            source: remote.uri("/srv/source"),
            destination: local_destination.clone(),
        },
        Case {
            name: "local-ssh",
            source: local_source.clone(),
            destination: remote.uri("/srv/local-ssh"),
        },
        Case {
            name: "ssh-ssh",
            source: remote.uri("/srv/source"),
            destination: remote.uri("/srv/ssh-ssh"),
        },
    ];

    for case in &cases {
        write_config(&root, case);
        backup_ok(&root, &["validate"]);
        backup_ok(&root, &["run", case.name]);

        let listed = backup_ok(&root, &["list", case.name]);
        assert!(
            listed.contains(case.name),
            "{}: list showed no archive:\n{listed}",
            case.name
        );

        backup_ok(&root, &["verify", case.name]);

        let target = root.join("restored").join(case.name);
        backup_ok(
            &root,
            &[
                "restore",
                case.name,
                "--to",
                target.to_str().expect("restore path"),
                "--yes",
            ],
        );

        let expected = if case.source.starts_with("ssh://") {
            "remote content"
        } else {
            "local content"
        };
        assert_eq!(
            fs::read_to_string(target.join("hello.txt")).expect("read restored file"),
            expected,
            "{}: restored the wrong content",
            case.name
        );

        let status = backup_ok(&root, &["status"]);
        assert!(
            status.contains("no pending deliveries"),
            "{}: deliveries were left pending:\n{status}",
            case.name
        );
    }

    assert_eq!(local_archives(&root.join("destination")).len(), 2);
    assert_eq!(
        remote
            .exec("ls /srv/local-ssh/recipes/*.recipe /srv/ssh-ssh/recipes/*.recipe | wc -l")
            .trim(),
        "2"
    );

    // A destination the agent cannot create. The run must report the agent's own reason,
    // not the broken pipe the controller sees once the agent has gone away.
    remote.exec("touch /srv/blocker");
    write_config(
        &root,
        &Case {
            name: "rejected",
            source: local_source,
            destination: remote.uri("/srv/blocker/inside"),
        },
    );
    let output = backup(&root, &["run", "rejected"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success(),
        "a run whose only destination failed must fail, so the slot is retried:\n{stderr}"
    );
    assert!(
        stderr.contains("remote agent error") && stderr.contains("create destination"),
        "the agent's reason was lost: {stderr}"
    );
    assert!(
        !stderr.to_lowercase().contains("broken pipe"),
        "broken pipe leaked into the error: {stderr}"
    );
}

#[test]
fn a_copied_agent_works_without_one_installed() {
    if !docker_available() {
        eprintln!("skipping: docker is not available");
        return;
    }
    build_image();
    if !runs_in_image(Path::new(BINARY)) {
        eprintln!("skipping: this build does not run inside the test image");
        return;
    }

    let sandbox = tempfile::tempdir().expect("create sandbox");
    let root = sandbox.path().to_path_buf();
    for directory in ["home", "state", "source"] {
        fs::create_dir_all(root.join(directory)).expect("create sandbox directory");
    }
    fs::write(root.join("source/hello.txt"), "local content").expect("write local source");

    let remote = RemoteHost::start(&root, COPY_CONTAINER);
    remote.exec("rm -f /usr/local/bin/backup");

    let case = Case {
        name: "copied-agent",
        source: root.join("source").display().to_string(),
        destination: remote.uri("/srv/copied"),
    };
    write_config(&root, &case);
    backup_ok(&root, &["validate"]);
    backup_ok(&root, &["run", case.name]);

    let delivered = remote.exec("ls /srv/copied/recipes");
    assert!(
        delivered.contains(".tar.lz4.recipe"),
        "no archive reached the remote:\n{delivered}"
    );
    let cached = remote.exec("ls $HOME/.cache/backup");
    assert!(
        cached.contains("agent-"),
        "the agent was not copied to the remote:\n{cached}"
    );
}

/// The agent moves the store and renames the backups on the remote, and the
/// job restores under its new name.
#[test]
fn a_job_renames_its_backups_on_an_ssh_destination() {
    if !docker_available() {
        eprintln!("skipping: docker is not available");
        return;
    }

    let sandbox = tempfile::tempdir().expect("create sandbox");
    let root = sandbox.path().to_path_buf();
    for directory in ["home", "state", "source", "restored"] {
        fs::create_dir_all(root.join(directory)).expect("create sandbox directory");
    }
    fs::write(root.join("source/hello.txt"), "renamed content").expect("write local source");
    let remote = RemoteHost::start(&root, RENAME_CONTAINER);
    let source = root.join("source").display().to_string();

    write_config(
        &root,
        &Case {
            name: "old-job",
            source: source.clone(),
            destination: remote.uri("/srv/old-job"),
        },
    );
    backup_ok(&root, &["run", "old-job"]);
    let renamed = backup_ok(&root, &["rename", "old-job", "new-job"]);
    assert!(renamed.contains("renamed old-job to new-job"), "{renamed}");

    assert_eq!(remote.exec("ls /srv"), "new-job");
    let recipes = remote.exec("ls /srv/new-job/recipes");
    assert!(
        recipes.starts_with("new-job-") && !recipes.contains("old-job"),
        "the recipe kept its old name: {recipes}"
    );

    write_config(
        &root,
        &Case {
            name: "new-job",
            source,
            destination: remote.uri("/srv/new-job"),
        },
    );
    backup_ok(&root, &["verify", "new-job"]);
    let target = root.join("restored/new-job");
    backup_ok(
        &root,
        &[
            "restore",
            "new-job",
            "--to",
            target.to_str().expect("restore path"),
            "--yes",
        ],
    );
    assert_eq!(
        fs::read_to_string(target.join("hello.txt")).expect("read restored file"),
        "renamed content"
    );
    let listed = backup_ok(&root, &["--json", "list", "new-job"]);
    assert!(
        listed.contains("\"new_size\":") && !listed.contains("\"new_size\":null"),
        "the remote listing has no new data size: {listed}"
    );
    let usage = backup_ok(&root, &["--json", "usage", "new-job"]);
    assert!(
        usage.contains("\"bytes\":") && !usage.contains("\"bytes\":null"),
        "the agent read no size of the remote store: {usage}"
    );
    let history = backup_ok(&root, &["history", "new-job"]);
    assert!(
        history.contains("new-job-"),
        "the history kept the old name:\n{history}"
    );
}

fn noise(length: usize) -> Vec<u8> {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    (0..length)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}

// Flips bytes in 4 of the 66 pieces of a sealed file, more than its 2 parity
// pieces can heal, so only a copy from another destination repairs it.
const DAMAGE_OFFSETS: [u64; 4] = [3000, 400_000, 900_000, 1_500_000];

#[test]
fn an_encrypted_ssh_destination_holds_nothing_readable_and_recovers_by_passphrase() {
    if !docker_available() {
        eprintln!("skipping: docker is not available");
        return;
    }

    let sandbox = tempfile::tempdir().expect("create sandbox");
    let root = sandbox.path().to_path_buf();
    for directory in ["home", "state", "source", "destination", "restored"] {
        fs::create_dir_all(root.join(directory)).expect("create sandbox directory");
    }
    let notes = "the secret line no host may read\n".repeat(500);
    fs::write(root.join("source/notes.md"), &notes).expect("write notes");
    fs::write(root.join("source/noise.bin"), noise(3 * 1024 * 1024)).expect("write noise");
    let remote = RemoteHost::start(&root, ENCRYPTED_CONTAINER);

    let key = root.join("home/offsite.key");
    let key_path = key.to_str().expect("key path").to_owned();
    backup_ok(&root, &["key", "new", &key_path]);
    let local = root.join("destination");
    let encrypted = remote.uri("/srv/vault");
    let write = |destinations: &str| {
        let body = format!(
            r#"[[backup]]
name = "vault"
source = "{}"
destinations = [{destinations}]
cron = "0 2 * * *"
"#,
            root.join("source").display()
        );
        fs::write(root.join("config.toml"), body).expect("write configuration");
    };
    let encrypted_entry = format!(r#"{{ path = "{encrypted}", key = "{key_path}" }}"#);
    write(&format!(r#""{}", {encrypted_entry}"#, local.display()));
    backup_ok(&root, &["run", "vault"]);

    let stored = remote.exec("ls /srv/vault");
    for name in ["index", "keyring", "keyring.copy", "packs", "recipes"] {
        assert!(
            stored.contains(name),
            "the remote store lacks {name}: {stored}"
        );
    }
    let hex = fs::read_to_string(&key)
        .expect("read key")
        .trim()
        .to_owned();
    assert_eq!(
        remote.exec("grep -rlaF 'the secret line' /srv /root || true"),
        "",
        "a remote file holds the source text"
    );
    assert_eq!(
        remote.exec(&format!("grep -rlaF '{hex}' /srv /root || true")),
        "",
        "a remote file holds the key"
    );
    let listed = backup_ok(&root, &["--json", "list", "vault"]);
    assert_eq!(listed.matches("\"destination\"").count(), 2, "{listed}");
    let usage = backup_ok(&root, &["--json", "usage", "vault"]);
    assert!(!usage.contains("\"bytes\":null"), "{usage}");

    let remote_pack = remote.exec("find /srv/vault/packs -name '*.pack' -size +2M | head -1");
    assert!(!remote_pack.is_empty(), "no large pack on the remote");
    for offset in DAMAGE_OFFSETS {
        remote.exec(&format!(
            "printf '\\377\\377\\377\\377' | dd of={remote_pack} bs=1 seek={offset} conv=notrunc 2>/dev/null"
        ));
    }
    backup_ok(&root, &["verify", "vault"]);
    assert_eq!(
        remote.exec(&format!("test -e {remote_pack} || echo replaced")),
        "replaced",
        "verify kept the damaged remote pack"
    );

    let local_pack = fs::read_dir(local.join("packs"))
        .expect("read local packs")
        .flat_map(|shard| fs::read_dir(shard.expect("shard").path()).expect("read shard"))
        .map(|entry| entry.expect("pack").path())
        .find(|path| fs::metadata(path).expect("pack size").len() > 2 * 1024 * 1024)
        .expect("no large local pack");
    let mut bytes = fs::read(&local_pack).expect("read local pack");
    for offset in DAMAGE_OFFSETS {
        bytes[usize::try_from(offset).expect("offset")] ^= 0xff;
    }
    fs::write(&local_pack, bytes).expect("damage local pack");
    backup_ok(&root, &["verify", "vault"]);
    assert!(!local_pack.exists(), "verify kept the damaged local pack");

    let set = backup_with_input(
        &root,
        &["key", "passphrase", "vault"],
        "a long test passphrase\n",
    );
    assert!(
        set.status.success(),
        "{}",
        String::from_utf8_lossy(&set.stderr)
    );

    // A fresh machine: no state, no key file, only the remote copy and the
    // passphrase.
    fs::remove_file(&key).expect("lose the key file");
    fs::remove_dir_all(root.join("state")).expect("drop the state");
    write(&encrypted_entry);
    let wrong = backup_with_input(&root, &["key", "recover", "vault"], "not the passphrase\n");
    assert!(!wrong.status.success(), "a wrong passphrase was accepted");
    assert!(!key.exists(), "a failed recover left a key file");
    let recovered = backup_with_input(
        &root,
        &["key", "recover", "vault"],
        "a long test passphrase\n",
    );
    assert!(
        recovered.status.success(),
        "{}",
        String::from_utf8_lossy(&recovered.stderr)
    );
    assert_ne!(fs::read_to_string(&key).expect("read new key").trim(), hex);
    let target = root.join("restored/vault");
    backup_ok(
        &root,
        &[
            "restore",
            "vault",
            "--to",
            target.to_str().expect("restore path"),
            "--yes",
        ],
    );
    assert_eq!(
        fs::read_to_string(target.join("notes.md")).expect("read restored notes"),
        notes
    );
}
