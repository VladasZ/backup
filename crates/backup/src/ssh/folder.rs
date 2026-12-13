//! A folder on a remote host, served by one long-lived agent session. The
//! store of an encrypted destination runs here on the controller over it, so
//! the remote host only ever moves sealed, encrypted files.

use std::io::{self, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Stdio};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::SystemTime;

use anyhow::{Context, Result, bail};
use serde::de::DeserializeOwned;
use serde_json::{Value, to_writer};
use tracing::warn;

use super::session::{
    ProgressReader, RemoteError, drain_stderr, join, read_response, ssh_command, write_request,
};
use super::stall::{Stall, kill_child, wait_child};
use crate::location::SshLocation;
use crate::protocol::{AgentRequest, FileRequest, FrameReader, write_end_frame, write_frame};
use crate::store::folder::Folder;

pub struct RemoteFolder {
    host: String,
    session: Mutex<FileSession>,
}

struct FileSession {
    child: Arc<Mutex<Child>>,
    input: Option<ChildStdin>,
    output: BufReader<ChildStdout>,
    stderr: Option<JoinHandle<Result<String>>>,
    stall: Arc<Stall>,
    broken: Option<String>,
}

impl RemoteFolder {
    pub fn connect(remote: &SshLocation) -> Result<Self> {
        let mut child = ssh_command(remote)?
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .context("start SSH agent")?;
        let stderr = drain_stderr(&mut child)?;
        let output = child.stdout.take().context("SSH stdout is unavailable")?;
        let input = child.stdin.take().context("SSH stdin is unavailable")?;
        let child = Arc::new(Mutex::new(child));
        let stall = Stall::arm(&child);
        let mut session = FileSession {
            child,
            input: Some(input),
            output: BufReader::new(output),
            stderr: Some(stderr),
            stall,
            broken: None,
        };
        let opened = session.call(
            |input| write_request(input, &AgentRequest::Files),
            |output| read_response::<Value>(output).map(drop),
        );
        if let Err(error) = opened {
            return Err(error.context(format!("open a file session on {}", remote.host)));
        }
        Ok(Self {
            host: remote.host.clone(),
            session: Mutex::new(session),
        })
    }

    fn request<T: DeserializeOwned>(&self, request: &FileRequest) -> Result<T> {
        self.locked()
            .call(|input| send(input, request), |output| read_response(output))
            .with_context(|| format!("file request to {}", self.host))
    }

    fn locked(&self) -> MutexGuard<'_, FileSession> {
        self.session.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl FileSession {
    /// Runs one exchange. A remote error leaves the session usable, any other
    /// failure breaks it, since the two ends may be out of step.
    fn call<T>(
        &mut self,
        write: impl FnOnce(&mut dyn Write) -> Result<()>,
        read: impl FnOnce(&mut ProgressReader<'_>) -> Result<T>,
    ) -> Result<T> {
        if let Some(reason) = &self.broken {
            bail!("the file session broke earlier: {reason}");
        }
        self.stall.resume();
        let result = (|| {
            let input = self.input.as_mut().context("the file session is closed")?;
            write(&mut Bumping {
                inner: input,
                stall: &self.stall,
            })?;
            read(&mut ProgressReader::new(&mut self.output, &self.stall))
        })();
        self.stall.pause();
        match result {
            Ok(value) => Ok(value),
            Err(error) if error.downcast_ref::<RemoteError>().is_some() => Err(error),
            Err(error) => {
                let detail = self.fail();
                let error = error.context(detail.clone());
                self.broken = Some(detail);
                Err(error)
            }
        }
    }

    fn fail(&mut self) -> String {
        self.stall.disarm();
        if let Err(error) = kill_child(&self.child) {
            warn!(%error, "could not terminate the SSH file session");
        }
        if let Err(error) = wait_child(&self.child) {
            warn!(%error, "could not wait for the SSH file session");
        }
        let stderr = self
            .stderr
            .take()
            .map(|handle| join(handle).and_then(|stderr| stderr))
            .transpose()
            .unwrap_or_else(|error| Some(format!("{error:#}")))
            .unwrap_or_default();
        if self.stall.fired() {
            return format!("{}; SSH stderr: {}", self.stall.message(), stderr.trim());
        }
        format!("SSH stderr: {}", stderr.trim())
    }
}

impl Drop for FileSession {
    fn drop(&mut self) {
        if self.broken.is_some() {
            return;
        }
        self.stall.disarm();
        drop(self.input.take());
        if let Err(error) = wait_child(&self.child) {
            warn!(%error, "could not wait for the SSH file session to end");
        }
        if let Some(handle) = self.stderr.take()
            && let Err(error) = join(handle).and_then(|stderr| stderr)
        {
            warn!(error = %format!("{error:#}"), "could not read the stderr of the SSH file session");
        }
    }
}

fn send(input: &mut dyn Write, request: &FileRequest) -> Result<()> {
    to_writer(&mut *input, request)?;
    writeln!(input)?;
    input.flush()?;
    Ok(())
}

struct Bumping<'session> {
    inner: &'session mut ChildStdin,
    stall: &'session Stall,
}

impl Write for Bumping<'_> {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        let written = self.inner.write(buffer)?;
        self.stall.bump();
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

impl Folder for RemoteFolder {
    fn prepare(&self, root: &Path) -> Result<()> {
        self.request(&FileRequest::Prepare {
            path: root.to_path_buf(),
        })
    }

    fn read(&self, path: &Path) -> Result<Vec<u8>> {
        let request = FileRequest::Read {
            path: path.to_path_buf(),
        };
        self.locked()
            .call(
                |input| send(input, &request),
                |output| {
                    read_response::<Value>(output)?;
                    let mut bytes = Vec::new();
                    FrameReader::new(output)
                        .read_to_end(&mut bytes)
                        .context("read the file frames")?;
                    Ok(bytes)
                },
            )
            .with_context(|| format!("read {} on {}", path.display(), self.host))
    }

    fn write_atomic(&self, path: &Path, bytes: &[u8]) -> Result<()> {
        let request = FileRequest::Write {
            path: path.to_path_buf(),
        };
        self.locked()
            .call(
                |input| {
                    send(input, &request)?;
                    write_frame(input, bytes)?;
                    write_end_frame(input)?;
                    input.flush()?;
                    Ok(())
                },
                |output| read_response::<Value>(output).map(drop),
            )
            .with_context(|| format!("write {} on {}", path.display(), self.host))
    }

    fn list(&self, directory: &Path, suffix: &str) -> Result<Vec<PathBuf>> {
        self.request(&FileRequest::List {
            directory: directory.to_path_buf(),
            suffix: suffix.to_owned(),
        })
    }

    fn nested_files(&self, directory: &Path, suffix: &str) -> Result<Vec<PathBuf>> {
        self.request(&FileRequest::NestedFiles {
            directory: directory.to_path_buf(),
            suffix: suffix.to_owned(),
        })
    }

    fn exists(&self, path: &Path) -> Result<bool> {
        self.request(&FileRequest::Exists {
            path: path.to_path_buf(),
        })
    }

    fn modified(&self, path: &Path) -> Result<SystemTime> {
        self.request(&FileRequest::Modified {
            path: path.to_path_buf(),
        })
    }

    fn remove_if_present(&self, path: &Path) -> Result<()> {
        self.request(&FileRequest::Remove {
            path: path.to_path_buf(),
        })
    }

    fn sweep_stale_partials(&self, directory: &Path) -> Result<()> {
        self.request(&FileRequest::Sweep {
            directory: directory.to_path_buf(),
        })
    }

    fn size(&self, path: &Path) -> Result<u64> {
        self.request(&FileRequest::Size {
            path: path.to_path_buf(),
        })
    }

    fn holds_files(&self, path: &Path) -> Result<bool> {
        self.request(&FileRequest::HoldsFiles {
            path: path.to_path_buf(),
        })
    }

    fn move_folder(&self, from: &Path, to: &Path) -> Result<bool> {
        self.request(&FileRequest::MoveFolder {
            from: from.to_path_buf(),
            to: to.to_path_buf(),
        })
    }
}
