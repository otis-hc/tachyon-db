//! Records: every field kind through a real table, offset widths at their
//! boundaries, schema changes, and damaged bytes.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "tests report failure by panicking"
)]

use tachyon_db::{Db, Error, Options, TableDef, Value, record};

record! {
    #[derive(Clone, Debug, PartialEq)]
    struct Point => PointRef {
        x: f64,
        y: i32,
    }
}

record! {
    #[derive(Clone, Debug, PartialEq)]
    enum Plan => PlanRef {
        Free,
        Paid(u32),
        Trial(String),
    }
}

record! {
    #[derive(Clone, Debug, PartialEq)]
    struct User => UserRef {
        id: u64,
        active: bool,
        home: Point,
        name: String,
        plan: Plan,
        nick: Option<String>,
        boss: Option<u64>,
        tags: Vec<String>,
        track: Vec<Point>,
        scores: Vec<u32>,
        avatar: Vec<u8>,
        key: [u8; 4],
    }
}

const USERS: TableDef<u64, User> = TableDef::new("users");

fn text(len: usize) -> String {
    (0..len)
        .map(|_| char::from(rand::random_range(b'a'..=b'z')))
        .collect()
}

fn random_user(longest: usize) -> User {
    let len = || rand::random_range(0..=longest);
    let point = || Point {
        x: rand::random(),
        y: rand::random(),
    };
    User {
        id: rand::random(),
        active: rand::random(),
        home: point(),
        name: text(len()),
        plan: match rand::random_range(0..3) {
            0 => Plan::Free,
            1 => Plan::Paid(rand::random()),
            _ => Plan::Trial(text(len())),
        },
        nick: rand::random_bool(0.5).then(|| text(len())),
        boss: rand::random_bool(0.5).then(rand::random),
        tags: (0..rand::random_range(0..6)).map(|_| text(len())).collect(),
        track: (0..rand::random_range(0..6)).map(|_| point()).collect(),
        scores: (0..len()).map(|_| rand::random()).collect(),
        avatar: (0..len()).map(|_| rand::random()).collect(),
        key: rand::random(),
    }
}

fn check_view(view: UserRef<'_>, user: &User) {
    assert_eq!(view.id(), user.id);
    assert_eq!(view.active(), user.active);
    let home = view.home().unwrap();
    assert_eq!((home.x(), home.y()), (user.home.x, user.home.y));
    assert_eq!(view.name().unwrap(), user.name);
    assert_eq!(
        view.nick().unwrap().map(Result::unwrap),
        user.nick.as_deref()
    );
    assert_eq!(view.boss().unwrap(), user.boss);
    match (view.plan().unwrap(), &user.plan) {
        (PlanRef::Free, Plan::Free) => {}
        (PlanRef::Paid(got), Plan::Paid(want)) => assert_eq!(got, *want),
        (PlanRef::Trial(got), Plan::Trial(want)) => assert_eq!(got.unwrap(), want),
        (got, want) => panic!("{got:?} is not {want:?}"),
    }
    let tags: Vec<&str> = view.tags().unwrap().iter().map(Result::unwrap).collect();
    assert_eq!(tags, user.tags);
    let track = view.track().unwrap();
    assert_eq!(track.len(), user.track.len());
    assert_eq!(track.get(user.track.len()).map(|_| ()), None);
    for (got, want) in track.iter().zip(&user.track) {
        assert_eq!(got.unwrap().y(), want.y);
    }
    let scores: Vec<u32> = view.scores().unwrap().iter().collect();
    assert_eq!(scores, user.scores);
    assert_eq!(view.avatar().unwrap().as_slice(), user.avatar);
    assert_eq!(view.key().unwrap().as_slice(), user.key);
    assert_eq!(view.to_owned().unwrap(), *user);
}

/// Lengths around the offset widths: 255/256 bytes and 64 KiB, the last of
/// which also spills into a blob.
#[test]
fn records_round_trip_through_a_table() {
    let db = Db::in_memory(Options::default()).unwrap();
    let scale = if cfg!(miri) { 1 } else { 40 };
    let longest = [4, 40, 100, if cfg!(miri) { 300 } else { 30_000 }];
    let users: Vec<User> = (0..64 * scale)
        .map(|_| random_user(longest[rand::random_range(0..longest.len())]))
        .collect();
    db.write(|tx| {
        let mut table = tx.open(USERS)?;
        table.extend(users.iter().map(|user| (user.id, user)))?;
        Ok(())
    })
    .unwrap();

    let rx = db.begin_read();
    let table = rx.open(USERS).unwrap();
    for user in &users {
        let entry = table.get_ref(user.id).unwrap().unwrap();
        assert_eq!(entry.key().unwrap(), user.id);
        check_view(entry.value().unwrap(), user);
        assert_eq!(table.get(user.id).unwrap().unwrap(), *user);
    }
    let mut sorted: Vec<&User> = users.iter().collect();
    sorted.sort_by_key(|user| user.id);
    for (entry, user) in table.iter().refs().zip(sorted) {
        check_view(entry.unwrap().value().unwrap(), user);
    }
}

/// A variable field after a fixed head costs nothing beyond its bytes, and
/// the single offset here costs one byte.
#[test]
fn encoding_is_compact() {
    record! {
        struct Named => NamedRef { id: u64, name: String }
    }
    record! {
        struct Pair => PairRef { first: String, second: String }
    }
    let id = rand::random();
    let name = text(rand::random_range(0..100));
    let named = Named {
        id,
        name: name.clone(),
    };
    let mut out = Vec::new();
    named.encode(&mut out);
    assert_eq!(out.len(), 8 + name.len());
    let view = Named::view(&out).unwrap();
    assert_eq!((view.id(), view.name().unwrap()), (id, name.as_str()));

    let pair = Pair {
        first: name.clone(),
        second: "x".to_owned(),
    };
    let mut out = Vec::new();
    pair.encode(&mut out);
    assert_eq!(out.len(), 1 + name.len() + 1);
    let view = Pair::view(&out).unwrap();
    assert_eq!(view.first().unwrap(), name);
    assert_eq!(view.second().unwrap(), "x");
}

#[test]
fn a_changed_record_does_not_open() {
    mod v2 {
        tachyon_db::record! {
            pub struct User => UserRef { pub id: u64, pub age: u8 }
        }
    }
    let db = Db::in_memory(Options::default()).unwrap();
    db.write(|tx| tx.open(USERS).map(drop)).unwrap();
    let rx = db.begin_read();
    assert!(matches!(
        rx.table::<u64, v2::User>("users"),
        Err(Error::TypeMismatch { .. })
    ));
}

/// Damaged bytes yield errors or wrong values, never panics.
#[test]
fn damaged_records_do_not_panic() {
    let rounds = if cfg!(miri) { 40 } else { 20_000 };
    for _ in 0..rounds {
        let mut bytes = Vec::new();
        random_user(20).encode(&mut bytes);
        match rand::random_range(0..3) {
            0 => bytes.truncate(rand::random_range(0..=bytes.len())),
            1 => {
                for _ in 0..rand::random_range(1..8) {
                    let at = rand::random_range(0..bytes.len());
                    bytes[at] = rand::random();
                }
            }
            _ => rand::fill(&mut bytes[..]),
        }
        drop(User::decode(&bytes));
        if let Ok(view) = User::view(&bytes) {
            drop((view.name(), view.nick(), view.boss(), view.plan()));
            if let Ok(list) = view.tags() {
                assert!(list.iter().flatten().count() <= bytes.len());
            }
            if let Ok(list) = view.scores() {
                assert!(list.iter().count() <= bytes.len());
            }
        }
    }
}
