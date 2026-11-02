//! SIGKILL test: a child process commits in a loop, reporting each commit once
//! it returns, and is killed at a random moment. No reported commit may be lost,
//! and no commit may be half there.

#![cfg(unix)]
#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::arithmetic_side_effects,
    reason = "tests report failure by panicking"
)]

use std::{
    env, fs,
    io::{BufRead, BufReader, Write},
    path::Path,
    process::{Command, Stdio},
    thread,
    time::Duration,
};

use tachyon_db::{Db, Options, Protection};

const ROUNDS: usize = 40;
const DB_PATH: &str = "TACHYON_KILL_TEST_DB";
/// Keys the log cycles through, a power of two, so the file stops growing.
const LOG_KEYS: u64 = 64;

fn counter(db: &Db, table: &str) -> u64 {
    db.read(|rx| match rx.table::<str, u64>(table) {
        Ok(table) => table.get("n"),
        Err(tachyon_db::Error::TableNotFound(_)) => Ok(None),
        Err(e) => Err(e),
    })
    .unwrap()
    .unwrap_or(0)
}

/// Run by the child: commits until killed.
#[test]
#[ignore = "the child half of `killed_process_loses_nothing_reported`"]
fn child() {
    let db = Db::open(env::var(DB_PATH).unwrap(), Options::default()).unwrap();
    let mut n = counter(&db, "first");
    loop {
        n += 1;
        let mut value = vec![0; rand::random_range(0..100_000)];
        rand::fill(&mut value[..]);
        db.write(|tx| {
            tx.table::<str, u64>("first")?.insert("n", n)?;
            tx.table::<u64, [u8]>("log")?
                .insert(n & (LOG_KEYS - 1), &value[..])?;
            tx.table::<str, u64>("last")?.insert("n", n)?;
            Ok(())
        })
        .unwrap();
        writeln!(std::io::stdout(), "acked {n}").unwrap();
    }
}

/// Starts a child, kills it mid-work, and returns the last commit it reported.
fn run_and_kill(path: &Path, floor: u64) -> u64 {
    let mut child = Command::new(env::current_exe().unwrap())
        .args(["--exact", "child", "--ignored"])
        .env(DB_PATH, path)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let acked = |line: &str| line.strip_prefix("acked ").map(|n| n.parse().unwrap());
    let mut last = lines
        .by_ref()
        .map(Result::unwrap)
        .find_map(|l| acked(&l))
        .unwrap();
    thread::sleep(Duration::from_micros(rand::random_range(0..20_000)));
    child.kill().unwrap();
    child.wait().unwrap();
    for line in lines.map_while(Result::ok) {
        last = acked(&line).unwrap_or(last);
    }
    assert!(last > floor);
    last
}

#[test]
fn killed_process_loses_nothing_reported() {
    let dir = env::temp_dir().join(format!("tachyon-kill-{:x}", rand::random::<u64>()));
    fs::create_dir(&dir).unwrap();
    for protection in [Protection::None, Protection::Ecc, Protection::Mirror] {
        let path = dir.join(format!("{protection:?}"));
        let options = Options {
            protection,
            ..Options::default()
        };
        // The file keeps its protection, so the child's default options don't matter.
        drop(Db::open(&path, options).unwrap());
        let mut floor = 0;
        for _ in 0..ROUNDS {
            let acked = run_and_kill(&path, floor);
            let db = Db::open(&path, Options::default()).unwrap();
            let (first, last) = (counter(&db, "first"), counter(&db, "last"));
            assert_eq!(first, last, "a commit is half there");
            assert!(first >= acked, "commit {acked} was reported, then lost");
            db.check_integrity().unwrap();
            floor = first;
        }
    }
    fs::remove_dir_all(dir).unwrap();
}
