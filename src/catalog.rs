//! The catalog: a B+tree from table name to [`TableMeta`].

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

    pub(crate) fn encode(&self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        NodePtr::encode_opt(self.root, &mut out);
        out.put_u64(self.len);
        out.put_short_bytes(self.key_type.as_bytes())?;
        out.put_short_bytes(self.value_type.as_bytes())?;
        Ok(out)
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self> {
        let mut r = Reader::new(bytes);
        let root = NodePtr::decode_opt(&mut r)?;
        let len = r.u64()?;
        let mut name = || {
            String::from_utf8(r.short_bytes()?.to_vec())
                .map_err(|_| Error::Corruption("table type name is not UTF-8"))
        };
        Ok(Self {
            root,
            len,
            key_type: name()?,
            value_type: name()?,
        })
    }

    pub(crate) fn check_types(&self, table: &str, key_type: &str, value_type: &str) -> Result<()> {
        if self.key_type == key_type && self.value_type == value_type {
            return Ok(());
        }
        Err(Error::TypeMismatch {
            table: table.to_owned(),
            stored: format!("{} -> {}", self.key_type, self.value_type),
            requested: format!("{key_type} -> {value_type}"),
        })
    }
}
