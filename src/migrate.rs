//! Changes to a database's tables, run once each, in order.

use std::fmt;

use crate::{Db, Error, ReadTxn, Result, TableMut, Value, WriteTxn};

/// The steps that have run, by number from 1. Names holding `\0` are the
/// crate's own, so no table of the application's can take it.
const HISTORY: &str = "\0\0migrations";

/// One step in the life of a database's tables, such as a
/// [`WriteTxn::convert`] or [`WriteTxn::rename_table`], which
/// [`Db::migrate`] runs once.
///
/// A step's name is recorded when it runs, and checked against the list on
/// every later [`migrate`](Db::migrate). Steps are only ever added to the
/// end: one that ran can't be changed, reordered or taken out.
#[derive(Clone, Copy)]
pub struct Migration {
    name: &'static str,
    run: fn(&WriteTxn) -> Result<()>,
}

impl Migration {
    /// A step called `name` that `run` makes.
    #[must_use]
    pub const fn new(name: &'static str, run: fn(&WriteTxn) -> Result<()>) -> Self {
        Self { name, run }
    }

    /// The name the step is recorded under.
    #[must_use]
    pub const fn name(&self) -> &'static str {
        self.name
    }
}

impl fmt::Debug for Migration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Migration").field(&self.name).finish()
    }
}

impl Db {
    /// Runs the steps of `migrations` this database hasn't run yet, in
    /// order, and returns how many ran.
    ///
    /// Each step runs in a write transaction of its own, which also records
    /// it, so it runs entirely or not at all, and a crash or error between
    /// steps leaves those before it done. Readers see the tables as they were
    /// until a step commits. Calling this as a program starts, with every
    /// step it has ever had, brings any of its databases up to date.
    ///
    /// ```
    /// use tachyon_db::{Db, Migration, Options};
    ///
    /// const MIGRATIONS: &[Migration] = &[
    ///     Migration::new("create users", |tx| {
    ///         tx.table::<u64, str>("users")?.insert(1, "Ada")
    ///             .map(drop)
    ///     }),
    ///     Migration::new("rename users to people", |tx| {
    ///         tx.rename_table("users", "people").map(drop)
    ///     }),
    /// ];
    ///
    /// # fn main() -> tachyon_db::Result<()> {
    /// let db = Db::in_memory(Options::default())?;
    /// assert_eq!(db.migrate(MIGRATIONS)?, 2);
    /// assert_eq!(db.migrate(MIGRATIONS)?, 0);
    /// assert_eq!(db.read(|rx| rx.list_tables())?, ["people"]);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    /// Fails with [`Error::MigrationMismatch`] if the steps already run aren't
    /// the first of `migrations`, and with any error of a step, which is then
    /// rolled back along with nothing before it.
    pub fn migrate(&self, migrations: &[Migration]) -> Result<usize> {
        if self.read(|rx| ran(rx, migrations))? == migrations.len() {
            return Ok(0);
        }
        let mut count = 0;
        loop {
            let done = self.write(|tx| {
                let index = tx.open_table(HISTORY, &u32::type_name(), &str::type_name())?;
                let mut history = TableMut::<u32, str>::new(tx, index);
                let next = check(&history, migrations)?;
                let Some(step) = migrations.get(next) else {
                    return Ok(true);
                };
                (step.run)(tx)?;
                let number = u32::try_from(next.saturating_add(1)).unwrap_or(u32::MAX);
                history.insert(number, step.name)?;
                Ok(false)
            })?;
            if done {
                return Ok(count);
            }
            count = count.saturating_add(1);
        }
    }
}

/// How many of `migrations` have run, from a reader.
fn ran(rx: &ReadTxn, migrations: &[Migration]) -> Result<usize> {
    match rx.table::<u32, str>(HISTORY) {
        Ok(history) => check(&history, migrations),
        Err(Error::TableNotFound(_)) => Ok(0),
        Err(e) => Err(e),
    }
}

/// Checks the steps recorded in `history` are the first of `migrations`, and
/// returns how many there are.
fn check(
    history: impl IntoIterator<Item = Result<(u32, String)>>,
    migrations: &[Migration],
) -> Result<usize> {
    let mut count = 0;
    for entry in history {
        let (step, stored) = entry?;
        let declared = migrations.get(count).map(Migration::name);
        if usize::try_from(step).ok() != Some(count.saturating_add(1))
            || declared != Some(stored.as_str())
        {
            return Err(Error::MigrationMismatch {
                step,
                stored,
                declared: declared.map(str::to_owned),
            });
        }
        count = count.saturating_add(1);
    }
    Ok(count)
}
