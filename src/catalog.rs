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
        let mut out = Vec::new();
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
    /// `key_type -> value_type`; reads it without allocating.
    pub(crate) fn open(
        bytes: &[u8],
        table: &str,
        key_type: &str,
        value_type: &str,
    ) -> Result<(Option<NodePtr>, u64)> {
        let (root, len, stored_key, stored_value) = parse(bytes)?;
        check_types(table, (stored_key, stored_value), (key_type, value_type))?;
        Ok((root, len))
    }

    pub(crate) fn check_types(&self, table: &str, key_type: &str, value_type: &str) -> Result<()> {
        check_types(
            table,
            (&self.key_type, &self.value_type),
            (key_type, value_type),
        )
    }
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

fn check_types(table: &str, stored: (&str, &str), requested: (&str, &str)) -> Result<()> {
    if stored == requested {
        return Ok(());
    }
    Err(Error::TypeMismatch {
        table: table.to_owned(),
        stored: format!("{} -> {}", stored.0, stored.1),
        requested: format!("{} -> {}", requested.0, requested.1),
    })
}
