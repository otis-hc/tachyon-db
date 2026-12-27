//! The engine on a real kernel, file systems and block devices, where the
//! other tests only simulate them. These need root and device-mapper, so
//! they're ignored by default. Run them as root with:
//!
//! ```text
//! CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUNNER='sudo -E' \
//!     cargo test --test suite real_disk -- --ignored --test-threads=1
//! ```

mod faults;
mod power_cut;

use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    thread,
    time::Duration,
};

const SECTOR: u64 = 512;

/// Runs `program`, panicking with its stderr if it fails; returns its stdout.
fn run(program: &str, args: &[&str]) -> String {
    run_with_input(program, args, "")
}

fn run_with_input(program: &str, args: &[&str], input: &str) -> String {
    let mut child = Command::new(program)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap_or_else(|e| panic!("{program}: {e}"));
    child
        .stdin
        .take()
        .unwrap()
        .write_all(input.as_bytes())
        .unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(
        out.status.success(),
        "{program} {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

/// Runs `program` for cleanup, which has nobody to report to.
fn quiet(program: &str, args: &[&str]) -> std::io::Result<std::process::ExitStatus> {
    Command::new(program)
        .args(args)
        .stderr(Stdio::null())
        .status()
}

/// A scratch directory, removed with everything in it.
struct Scratch(PathBuf);

impl Scratch {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("tachyon-{tag}-{:x}", rand::random::<u64>()));
        fs::create_dir(&dir).unwrap();
        Self(dir)
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        drop(fs::remove_dir_all(&self.0));
    }
}

/// A loop device over a new sparse file.
struct Loop {
    dev: String,
    file: PathBuf,
}

impl Loop {
    fn new(file: PathBuf, bytes: u64) -> Self {
        fs::File::create(&file).unwrap().set_len(bytes).unwrap();
        let dev = run("losetup", &["--find", "--show", file.to_str().unwrap()]);
        Self {
            dev: dev.trim().to_owned(),
            file,
        }
    }
}

impl Drop for Loop {
    fn drop(&mut self) {
        drop(quiet("losetup", &["-d", &self.dev]));
    }
}

/// A device-mapper device.
struct Dm(String);

impl Dm {
    fn new(table: &str) -> Self {
        let name = format!("tachyon-{:x}", rand::random::<u64>());
        run_with_input("dmsetup", &["create", &name], table);
        Self(name)
    }

    fn path(&self) -> String {
        format!("/dev/mapper/{}", self.0)
    }

    /// Swaps the table without freezing the file system on top, which would
    /// flush it through the table being replaced.
    fn reload(&self, table: &str) {
        run_with_input("dmsetup", &["reload", &self.0], table);
        run("dmsetup", &["suspend", "--nolockfs", &self.0]);
        run("dmsetup", &["resume", &self.0]);
    }

    fn message(&self, message: &str) {
        run("dmsetup", &["message", &self.0, "0", message]);
    }
}

impl Drop for Dm {
    fn drop(&mut self) {
        drop(quiet("dmsetup", &["remove", "--retry", &self.0]));
    }
}

#[derive(Clone, Copy, Debug)]
enum Fs {
    Ext4,
    Xfs,
}

impl Fs {
    const ALL: [Self; 2] = [Self::Ext4, Self::Xfs];

    /// A size each can be made on; XFS refuses anything smaller.
    const fn bytes(self) -> u64 {
        match self {
            Self::Ext4 => 64 << 20,
            Self::Xfs => 300 << 20,
        }
    }

    /// Without discards, which replaying a log would have to model too.
    fn make(self, dev: &str) {
        match self {
            Self::Ext4 => run(
                "mkfs.ext4",
                &["-q", "-F", "-m", "0", "-E", "nodiscard", dev],
            ),
            Self::Xfs => run("mkfs.xfs", &["-q", "-f", "-K", dev]),
        };
    }
}

/// A mounted file system.
struct Mount(PathBuf);

impl Mount {
    fn new(dev: &str, fs: Fs, at: PathBuf) -> Self {
        drop(fs::create_dir(&at));
        // Snapshots of one XFS share its UUID.
        let options = match fs {
            Fs::Ext4 => "rw",
            Fs::Xfs => "nouuid",
        };
        run("mount", &["-o", options, dev, at.to_str().unwrap()]);
        Self(at)
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for Mount {
    fn drop(&mut self) {
        // Others on the machine, such as an indexer, can hold it for a moment.
        for _ in 0..50 {
            if quiet("umount", &[self.0.to_str().unwrap()]).is_ok_and(|s| s.success()) {
                break;
            }
            thread::sleep(Duration::from_millis(100));
        }
    }
}

/// `(start, sectors)` runs of the device that hold `file`'s data.
fn extents(file: &Path) -> Vec<(u64, u64)> {
    let out = run("filefrag", &["-e", "-b512", file.to_str().unwrap()]);
    out.lines()
        .filter_map(|line| {
            let mut fields = line.split(':').map(str::trim);
            fields.next()?.parse::<u64>().ok()?;
            let physical = fields.nth(1)?;
            let start = physical.split("..").next()?.trim().parse().ok()?;
            Some((start, fields.next()?.parse().ok()?))
        })
        .collect()
}

fn linear(dev: &str, sectors: u64) -> String {
    format!("0 {sectors} linear {dev} 0\n")
}
