//! The catalog, a B+tree from table name to [`TableMeta`].

use crate::{
    Error, Result,
    bytes::{Put, Reader},
    pager::NodePtr,
};

#[derive(Clone, Debug)]
pub(crate) struct TableMeta {
    pub(crate) root: Option<NodePtr>,
    pub(crate) len: u64,
    key_type: String,
    value_type: String,
}

impl TableMeta {
    pub(crate) fn new(key_type: &str, value_type: &str) -> Self {
        Self {
            root: None,
            len: 0,
            key_type: key_type.to_owned(),
            value_type: value_type.to_owned(),
        }
    }

    pub(crate) fn key_type(&self) -> &str {
        &self.key_type
    }

    pub(crate) fn value_type(&self) -> &str {
        &self.value_type
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>> {
        let names = self.key_type.len().saturating_add(self.value_type.len());
        let mut out = Vec::with_capacity(names.saturating_add(1 + NodePtr::SEALED_LEN + 8 + 2 + 2));
        NodePtr::encode_opt(self.root, &mut out);
        out.put_u64(self.len);
        out.put_short_bytes(self.key_type.as_bytes())?;
        out.put_short_bytes(self.value_type.as_bytes())?;
        Ok(out)
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self> {
        let (root, len, key_type, value_type) = parse(bytes)?;
        Ok(Self {
            root,
            len,
            key_type: key_type.to_owned(),
            value_type: value_type.to_owned(),
        })
    }

    /// Root and length of the table encoded in `bytes`, which must hold
    /// `key_type -> value_type`, or an older version of that record; reads it
    /// without allocating.
    pub(crate) fn open(
        bytes: &[u8],
        table: &str,
        key_type: &str,
        value_type: &str,
    ) -> Result<(Option<NodePtr>, u64)> {
        let (root, len, stored_key, stored_value) = parse(bytes)?;
        let stored = (stored_key, stored_value);
        match upgrade(table, stored, (key_type, value_type))? {
            Upgrade::None | Upgrade::Versions => Ok((root, len)),
            Upgrade::Rows => Err(mismatch(table, stored, (key_type, value_type))),
        }
    }

    /// What opening the table as `key_type -> value_type` takes.
    pub(crate) fn upgrade(&self, table: &str, key_type: &str, value_type: &str) -> Result<Upgrade> {
        upgrade(
            table,
            (&self.key_type, &self.value_type),
            (key_type, value_type),
        )
    }

    pub(crate) fn set_value_type(&mut self, value_type: &str) {
        value_type.clone_into(&mut self.value_type);
    }
}

/// What a table needs to be opened as the type it's asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Upgrade {
    /// Nothing: the types are the ones stored.
    None,
    /// The value is a record with versions added, so only the stored type
    /// changes.
    Versions,
    /// The value is a record given its first versions, so each row also
    /// needs a version byte, which a read can't add.
    Rows,
}

/// Root, length, and key and value type names of an encoded entry.
fn parse(bytes: &[u8]) -> Result<(Option<NodePtr>, u64, &str, &str)> {
    let mut r = Reader::new(bytes);
    let root = NodePtr::decode_opt(&mut r)?;
    let len = r.u64()?;
    let mut name = || {
        std::str::from_utf8(r.short_bytes()?)
            .map_err(|_| Error::Corruption("table type name is not UTF-8"))
    };
    Ok((root, len, name()?, name()?))
}

fn upgrade(table: &str, stored: (&str, &str), requested: (&str, &str)) -> Result<Upgrade> {
    if stored == requested {
        return Ok(Upgrade::None);
    }
    if stored.0 == requested.0
        && let Some(first) = added_versions(stored.1, requested.1)
    {
        return Ok(if first {
            Upgrade::Rows
        } else {
            Upgrade::Versions
        });
    }
    Err(mismatch(table, stored, requested))
}

/// Whether `requested` names the record `stored` does with versions added,
/// as `name#hash+hash`, and if so whether they're its first.
fn added_versions(stored: &str, requested: &str) -> Option<bool> {
    let hashes = |s: &str| {
        s.split('+')
            .all(|h| h.len() == 16 && h.bytes().all(|b| b.is_ascii_hexdigit()))
    };
    let added = requested.strip_prefix(stored)?.strip_prefix('+')?;
    let (_, had) = stored.rsplit_once('#')?;
    (hashes(had) && hashes(added)).then(|| !had.contains('+'))
}

fn mismatch(table: &str, stored: (&str, &str), requested: (&str, &str)) -> Error {
    Error::TypeMismatch {
        table: table.to_owned(),
        stored: format!("{} -> {}", stored.0, stored.1),
        requested: format!("{} -> {}", requested.0, requested.1),
    }
}
