//! Structures as values: flat, compact, and read in place.
//!
//! [`record!`](crate::record!) declares a struct or enum along with a view
//! type. Like `rkyv`, a stored record is one flat buffer that views read
//! through relative offsets, so reading a field copies nothing and costs the
//! same however large the record is.
//!
//! Unlike `rkyv`, fields are decoded from bytes by safe code. Values need no
//! alignment and therefore no padding, and each field is checked when it's
//! read, instead of the whole record up front.
//!
//! # Encoding
//!
//! ```text
//! record: fixed fields | start of variable field * (variable fields - 1) | variable fields
//! list:   elements                                      of fixed-width elements
//!         start of element * count | elements           otherwise
//! option: nothing for None, else 1 | value
//! enum:   variant index u8 | value
//! ```
//!
//! Integers and floats are little-endian. Offsets count from the start of the
//! enclosing record or list, whose length is known to whatever reads it, and
//! are only as wide as that length needs: 1, 2, 4 or 8 bytes.
//!
//! A record stores one offset fewer than it has variable fields, as the first
//! starts right after the table and the last ends where the record does. A
//! list's first offset also says how many offsets there are.

use std::marker::PhantomData;

use crate::{Result, Value, num::overflow, types::mismatch};

/// A type that can be a field of a [`record!`](crate::record!).
///
/// It's implemented for numbers, `bool`, `String`, `Option`, `Vec`, arrays and
/// other records. `record!` implements it for what it declares, so most code
/// never needs to.
pub trait Field: Sized {
    /// The encoded size, if every value of the type has the same one. Such
    /// fields sit at fixed offsets, and lists of them need no offsets.
    const WIDTH: Option<usize>;
    /// What a view's accessor returns: the plain value where reading cannot
    /// fail, otherwise a `Result` of a borrowed form.
    type View<'a>;
    /// Describes the type, so that a record whose fields changed no longer
    /// opens.
    fn schema() -> String;
    /// Appends the encoding of `self` to `out`.
    fn write(&self, out: &mut Vec<u8>);
    /// Appends the encodings of `items`, all of which have the type's fixed
    /// width.
    fn write_fixed(items: &[Self], out: &mut Vec<u8>) {
        for item in items {
            item.write(out);
        }
    }
    /// Reads the field from its bytes, or the error from finding them.
    fn view(bytes: Result<&[u8]>) -> Self::View<'_>;
    /// Decodes bytes produced by [`write`](Self::write).
    ///
    /// # Errors
    /// [`Error::Corruption`](crate::Error::Corruption) on an invalid encoding.
    fn read(bytes: &[u8]) -> Result<Self>;
}

/// Offset width for a buffer of `len` bytes.
const fn width(len: usize) -> usize {
    if len <= 0xFF {
        1
    } else if len <= 0xFFFF {
        2
    } else if len <= 0xFFFF_FFFF {
        4
    } else {
        8
    }
}

fn read_offset(bytes: &[u8], at: usize, width: usize) -> Result<usize> {
    let mut wide = [0; 8];
    let end = at.checked_add(width).ok_or_else(mismatch)?;
    let raw = bytes.get(at..end).ok_or_else(mismatch)?;
    for (w, b) in wide.iter_mut().zip(raw) {
        *w = *b;
    }
    usize::try_from(u64::from_le_bytes(wide)).map_err(|_| mismatch())
}

/// Writes a table of offsets at full width, then narrows it once the bytes
/// after it are known: their total decides the width, and the width the total.
#[doc(hidden)]
#[derive(Debug)]
pub struct Offsets {
    start: usize,
    table: usize,
    slots: usize,
    /// Variable fields written so far, for [`field`](Self::field).
    fields: usize,
}

const WIDE: usize = 8;

impl Offsets {
    /// Reserves `slots` offsets for the buffer that began at `start`.
    pub fn begin(out: &mut Vec<u8>, start: usize, slots: usize) -> Self {
        let table = out.len();
        out.resize(table.saturating_add(slots.saturating_mul(WIDE)), 0);
        Self {
            start,
            table,
            slots,
            fields: 0,
        }
    }

    /// Starts the next variable field; the first needs no offset.
    #[must_use]
    pub fn field(mut self, out: &mut [u8]) -> Self {
        if let Some(slot) = self.fields.checked_sub(1) {
            self.mark(out, slot);
        }
        self.fields = self.fields.saturating_add(1);
        self
    }

    /// Records that what comes next in `out` starts entry `slot`.
    pub fn mark(&self, out: &mut [u8], slot: usize) {
        let rel = out
            .len()
            .saturating_sub(self.table.saturating_add(self.slots.saturating_mul(WIDE)));
        let at = self.table.saturating_add(slot.saturating_mul(WIDE));
        if let Some(entry) = out.get_mut(at..at.saturating_add(WIDE)) {
            entry.copy_from_slice(&u64::try_from(rel).unwrap_or(u64::MAX).to_le_bytes());
        }
    }

    /// Narrows the table, moving the bytes after it down.
    pub fn finish(self, out: &mut Vec<u8>) {
        let tail_start = self.table.saturating_add(self.slots.saturating_mul(WIDE));
        let tail = out.len().saturating_sub(tail_start);
        let fixed = self.table.saturating_sub(self.start);
        let total = |w: usize| {
            fixed
                .saturating_add(self.slots.saturating_mul(w))
                .saturating_add(tail)
        };
        let narrow = [1, 2, 4]
            .into_iter()
            .find(|&w| width(total(w)) == w)
            .unwrap_or(WIDE);
        let base = fixed.saturating_add(self.slots.saturating_mul(narrow));
        for slot in 0..self.slots {
            let at = self.table.saturating_add(slot.saturating_mul(WIDE));
            let rel = read_offset(out, at, WIDE).unwrap_or(0);
            let value = u64::try_from(base.saturating_add(rel)).unwrap_or(u64::MAX);
            let to = self.table.saturating_add(slot.saturating_mul(narrow));
            if let (Some(entry), Some(bytes)) = (
                out.get_mut(to..to.saturating_add(narrow)),
                value.to_le_bytes().get(..narrow),
            ) {
                entry.copy_from_slice(bytes);
            }
        }
        let moved_to = self.table.saturating_add(self.slots.saturating_mul(narrow));
        out.copy_within(tail_start.., moved_to);
        out.truncate(moved_to.saturating_add(tail));
    }
}

/// Where a record's fields lie; computed at compile time.
#[doc(hidden)]
#[derive(Clone, Copy, Debug)]
pub struct Shape {
    fixed: usize,
    vars: usize,
}

impl Shape {
    /// The shape of a record with fields of these widths.
    #[must_use]
    pub const fn of(mut widths: &[Option<usize>]) -> Self {
        let (mut fixed, mut vars) = (0usize, 0usize);
        while let [first, rest @ ..] = widths {
            match first {
                Some(width) => fixed = fixed.saturating_add(*width),
                None => vars = vars.saturating_add(1),
            }
            widths = rest;
        }
        Self { fixed, vars }
    }

    /// The width of a record of this shape, if all its fields are fixed.
    #[must_use]
    pub const fn width(self) -> Option<usize> {
        if self.vars == 0 {
            Some(self.fixed)
        } else {
            None
        }
    }

    /// Variable fields other than the first, which each take an offset.
    #[must_use]
    pub const fn offsets(self) -> usize {
        self.vars.saturating_sub(1)
    }

    /// Checks a record is long enough that its fixed fields can be read.
    ///
    /// # Errors
    /// [`Error::Corruption`](crate::Error::Corruption) if it is too short.
    pub const fn check(self, bytes: &[u8]) -> Result<()> {
        let head = self
            .offsets()
            .saturating_mul(width(bytes.len()))
            .saturating_add(self.fixed);
        if bytes.len() < head || (self.vars == 0 && bytes.len() != head) {
            return Err(mismatch());
        }
        Ok(())
    }
}

/// Where one field of a record lies.
#[doc(hidden)]
#[derive(Clone, Copy, Debug)]
pub enum Slot {
    /// At this offset, with this width.
    Fixed(usize, usize),
    /// The n-th variable field.
    Var(usize),
}

impl Slot {
    /// The place of field `index` in a record with fields of `widths`.
    #[must_use]
    pub const fn of(mut widths: &[Option<usize>], mut index: usize) -> Self {
        let (mut offset, mut var) = (0usize, 0usize);
        while let [first, rest @ ..] = widths {
            if index == 0 {
                return match first {
                    Some(width) => Self::Fixed(offset, *width),
                    None => Self::Var(var),
                };
            }
            match first {
                Some(width) => offset = offset.saturating_add(*width),
                None => var = var.saturating_add(1),
            }
            (widths, index) = (rest, index.saturating_sub(1));
        }
        Self::Fixed(0, 0)
    }

    /// The field's bytes in `record`.
    ///
    /// # Errors
    /// [`Error::Corruption`](crate::Error::Corruption) on bad offsets.
    pub fn bytes(self, record: &[u8], shape: Shape) -> Result<&[u8]> {
        match self {
            Self::Fixed(offset, width) => record
                .get(offset..offset.saturating_add(width))
                .ok_or_else(mismatch),
            Self::Var(i) => {
                let w = width(record.len());
                let offset_at = |n: usize| {
                    let at = n.saturating_mul(w).saturating_add(shape.fixed);
                    read_offset(record, at, w)
                };
                let start = match i.checked_sub(1) {
                    Some(previous) => offset_at(previous)?,
                    None => shape
                        .offsets()
                        .saturating_mul(w)
                        .saturating_add(shape.fixed),
                };
                let end = if i == shape.offsets() {
                    record.len()
                } else {
                    offset_at(i)?
                };
                record.get(start..end).ok_or_else(mismatch)
            }
        }
    }
}

/// Position of `name` among `names`, at compile time.
#[doc(hidden)]
#[must_use]
pub const fn index_of(mut names: &[&str], name: &str) -> usize {
    let mut index = 0usize;
    while let [first, rest @ ..] = names {
        if same(first.as_bytes(), name.as_bytes()) {
            break;
        }
        (names, index) = (rest, index.saturating_add(1));
    }
    index
}

const fn same(a: &[u8], b: &[u8]) -> bool {
    match (a, b) {
        ([], []) => true,
        ([x, a @ ..], [y, b @ ..]) if *x == *y => same(a, b),
        _ => false,
    }
}

/// The name a record's tables are stored under: its name and a hash of its
/// fields (FNV-1a), which stays short however large the record is.
#[doc(hidden)]
#[must_use]
pub fn stored_name(name: &str, schema: &str) -> String {
    let hash = schema.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |hash, b| {
        (hash ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    });
    format!("{name}#{hash:016x}")
}

/// A record's schema string from its name and fields.
#[doc(hidden)]
#[must_use]
pub fn describe(name: &str, fields: &[(&str, String)]) -> String {
    let fields: Vec<String> = fields.iter().map(|(n, t)| format!("{n}:{t}")).collect();
    format!("{name}{{{}}}", fields.join(","))
}

/// The tag of variant `name`, which is its position.
#[doc(hidden)]
#[must_use]
pub const fn variant_tag(names: &[&str], name: &str) -> u8 {
    assert!(
        names.len() <= 256,
        "an enum in a record has at most 256 variants"
    );
    let (mut left, mut tag) = (index_of(names, name), 0u8);
    while left > 0 {
        (left, tag) = (left.saturating_sub(1), tag.wrapping_add(1));
    }
    tag
}

/// Appends the list encoding of `items`.
fn write_list<T: Field>(items: &[T], out: &mut Vec<u8>) {
    const {
        assert!(
            !matches!(T::WIDTH, Some(0)),
            "a list of zero-width elements stores nothing to read its length from"
        );
    }
    if T::WIDTH.is_some() {
        return T::write_fixed(items, out);
    }
    if items.is_empty() {
        return;
    }
    let offsets = Offsets::begin(out, out.len(), items.len());
    for (i, item) in items.iter().enumerate() {
        offsets.mark(out, i);
        item.write(out);
    }
    offsets.finish(out);
}

/// A list inside a record, read in place. This is what the view of a `Vec<T>`
/// or `[T; N]` field returns.
#[derive(Debug)]
pub struct List<'a, T> {
    bytes: &'a [u8],
    len: usize,
    types: PhantomData<fn() -> T>,
}

impl<T> Clone for List<'_, T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for List<'_, T> {}

impl<'a, T: Field> List<'a, T> {
    fn new(bytes: &'a [u8]) -> Result<Self> {
        let len = match T::WIDTH {
            Some(width) => {
                if bytes.len().checked_rem(width) != Some(0) {
                    return Err(mismatch());
                }
                bytes.len().checked_div(width).ok_or_else(mismatch)?
            }
            None if bytes.is_empty() => 0,
            None => {
                let w = width(bytes.len());
                let first = read_offset(bytes, 0, w)?;
                if first == 0 || first > bytes.len() || first.checked_rem(w) != Some(0) {
                    return Err(mismatch());
                }
                first.checked_div(w).ok_or_else(mismatch)?
            }
        };
        Ok(Self {
            bytes,
            len,
            types: PhantomData,
        })
    }

    /// The number of elements.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.len
    }

    /// Returns whether the list has no elements.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Returns element `i`, or `None` if it's out of range.
    #[must_use]
    pub fn get(&self, i: usize) -> Option<T::View<'a>> {
        (i < self.len).then(|| T::view(self.element(i)))
    }

    fn element(&self, i: usize) -> Result<&'a [u8]> {
        let (start, end) = if let Some(width) = T::WIDTH {
            let start = i.checked_mul(width).ok_or_else(overflow)?;
            (start, start.saturating_add(width))
        } else {
            let w = width(self.bytes.len());
            let next = i.saturating_add(1);
            let start = read_offset(self.bytes, i.saturating_mul(w), w)?;
            let end = if next == self.len {
                self.bytes.len()
            } else {
                read_offset(self.bytes, next.saturating_mul(w), w)?
            };
            (start, end)
        };
        self.bytes.get(start..end).ok_or_else(mismatch)
    }

    /// Iterates over the elements in order.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = T::View<'a>> + use<'a, T> {
        let list = *self;
        (0..self.len).map(move |i| T::view(list.element(i)))
    }
}

impl<'a> List<'a, u8> {
    /// Returns the bytes themselves, without going through an iterator.
    #[must_use]
    pub const fn as_slice(&self) -> &'a [u8] {
        self.bytes
    }
}

macro_rules! number {
    ($($t:ty),*) => {$(
        impl Field for $t {
            const WIDTH: Option<usize> = Some(size_of::<$t>());
            type View<'a> = Self;
            fn schema() -> String {
                stringify!($t).to_owned()
            }
            fn write(&self, out: &mut Vec<u8>) {
                out.extend_from_slice(&self.to_le_bytes());
            }
            fn view(bytes: Result<&[u8]>) -> Self {
                // Parents check fixed widths, so `bytes` fits.
                bytes
                    .ok()
                    .and_then(|b| b.try_into().ok())
                    .map_or_else(Self::default, Self::from_le_bytes)
            }
            fn read(bytes: &[u8]) -> Result<Self> {
                bytes.try_into().map(Self::from_le_bytes).map_err(|_| mismatch())
            }
        }
    )*};
}

number!(u16, u32, u64, u128, i8, i16, i32, i64, i128, f32, f64);

impl Field for u8 {
    const WIDTH: Option<usize> = Some(1);
    type View<'a> = Self;
    fn schema() -> String {
        "u8".to_owned()
    }
    fn write(&self, out: &mut Vec<u8>) {
        out.push(*self);
    }
    fn write_fixed(items: &[Self], out: &mut Vec<u8>) {
        out.extend_from_slice(items);
    }
    fn view(bytes: Result<&[u8]>) -> Self {
        bytes.ok().and_then(|b| b.first().copied()).unwrap_or(0)
    }
    fn read(bytes: &[u8]) -> Result<Self> {
        match bytes {
            [b] => Ok(*b),
            _ => Err(mismatch()),
        }
    }
}

impl Field for bool {
    const WIDTH: Option<usize> = Some(1);
    type View<'a> = Self;
    fn schema() -> String {
        "bool".to_owned()
    }
    fn write(&self, out: &mut Vec<u8>) {
        out.push(u8::from(*self));
    }
    fn view(bytes: Result<&[u8]>) -> Self {
        <u8 as Field>::view(bytes) != 0
    }
    fn read(bytes: &[u8]) -> Result<Self> {
        Self::decode(bytes)
    }
}

impl Field for String {
    const WIDTH: Option<usize> = None;
    type View<'a> = Result<&'a str>;
    fn schema() -> String {
        "String".to_owned()
    }
    fn write(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(self.as_bytes());
    }
    fn view(bytes: Result<&[u8]>) -> Result<&str> {
        str::view(bytes?)
    }
    fn read(bytes: &[u8]) -> Result<Self> {
        str::decode(bytes)
    }
}

impl<T: Field> Field for Vec<T> {
    const WIDTH: Option<usize> = None;
    type View<'a> = Result<List<'a, T>>;
    fn schema() -> String {
        format!("[{}]", T::schema())
    }
    fn write(&self, out: &mut Vec<u8>) {
        write_list(self, out);
    }
    fn view(bytes: Result<&[u8]>) -> Result<List<'_, T>> {
        List::new(bytes?)
    }
    fn read(bytes: &[u8]) -> Result<Self> {
        let list = List::<T>::new(bytes)?;
        (0..list.len()).map(|i| T::read(list.element(i)?)).collect()
    }
}

impl<T: Field, const N: usize> Field for [T; N] {
    const WIDTH: Option<usize> = match T::WIDTH {
        Some(width) => Some(width.saturating_mul(N)),
        None => None,
    };
    type View<'a> = Result<List<'a, T>>;
    fn schema() -> String {
        format!("[{};{N}]", T::schema())
    }
    fn write(&self, out: &mut Vec<u8>) {
        write_list(self, out);
    }
    fn view(bytes: Result<&[u8]>) -> Result<List<'_, T>> {
        let list = List::new(bytes?)?;
        if list.len() == N {
            Ok(list)
        } else {
            Err(mismatch())
        }
    }
    fn read(bytes: &[u8]) -> Result<Self> {
        Vec::<T>::read(bytes)?.try_into().map_err(|_| mismatch())
    }
}

impl<T: Field> Field for Option<T> {
    const WIDTH: Option<usize> = None;
    type View<'a> = Result<Option<T::View<'a>>>;
    fn schema() -> String {
        format!("{}?", T::schema())
    }
    fn write(&self, out: &mut Vec<u8>) {
        if let Some(value) = self {
            out.push(1);
            value.write(out);
        }
    }
    fn view(bytes: Result<&[u8]>) -> Result<Option<T::View<'_>>> {
        some(bytes?)?
            .map(|inner| Ok(T::view(Ok(checked_bytes::<T>(inner)?))))
            .transpose()
    }
    fn read(bytes: &[u8]) -> Result<Self> {
        some(bytes)?.map(T::read).transpose()
    }
}

const fn some(bytes: &[u8]) -> Result<Option<&[u8]>> {
    match bytes.split_first() {
        None => Ok(None),
        Some((1, inner)) => Ok(Some(inner)),
        Some(_) => Err(mismatch()),
    }
}

/// Checks `bytes` against a fixed-width `T`, whose [`Field::view`] assumes
/// its parent did.
///
/// # Errors
/// [`Error::Corruption`](crate::Error::Corruption) on a different length.
#[doc(hidden)]
pub const fn checked_bytes<T: Field>(bytes: &[u8]) -> Result<&[u8]> {
    match T::WIDTH {
        Some(width) if width != bytes.len() => Err(mismatch()),
        _ => Ok(bytes),
    }
}

/// Declares a struct or enum that tables can store, and a view that reads it
/// in place. The [module docs](mod@crate::record) describe the encoding.
///
/// `struct Name => NameRef` also defines `NameRef<'a>`, which has one method
/// per field. A field of a fixed-size type returns its value directly. Any
/// other field returns a `Result`, as it's checked when it's read. Field types
/// implement [`Field`], which covers numbers, `bool`, `String`, `Option`, `Vec`,
/// arrays and other records, and `view.to_owned()` decodes the whole record.
///
/// `enum Name => NameRef` works the same way for variants with at most one
/// field. `NameRef` has the same variants, holding what a field's method would
/// return.
///
/// A record's name and fields are stored with its tables, so opening a table
/// after changing them fails with
/// [`TypeMismatch`](crate::Error::TypeMismatch) instead of misreading the data.
/// There's no schema migration: to change a record, copy the data to a new
/// table.
///
/// A list of elements with no bytes at all, such as `Vec<[u8; 0]>` or a list of
/// a record without fields, doesn't compile, as it would store no length.
///
/// ```
/// use tachyon_db::{Db, Options, TableDef, record};
///
/// record! {
///     #[derive(Debug, PartialEq)]
///     pub enum Plan => PlanRef { Free, Paid(u32) }
/// }
///
/// record! {
///     #[derive(Debug, PartialEq)]
///     pub struct User => UserRef {
///         pub id: u64,
///         pub name: String,
///         pub plan: Plan,
///         pub tags: Vec<String>,
///     }
/// }
///
/// const USERS: TableDef<u64, User> = TableDef::new("users");
///
/// # fn main() -> tachyon_db::Result<()> {
/// let db = Db::in_memory(Options::default())?;
/// let user = User {
///     id: 7,
///     name: "Ada".to_owned(),
///     plan: Plan::Paid(12),
///     tags: vec!["admin".to_owned()],
/// };
/// db.write(|tx| tx.open(USERS)?.insert(7, &user))?;
///
/// let rx = db.begin_read();
/// let users = rx.open(USERS)?;
/// let entry = users.get_ref(7)?.expect("just inserted");
/// let view = entry.value()?;
/// assert_eq!(view.id(), 7);
/// assert_eq!(view.name()?, "Ada");
/// assert!(matches!(view.plan()?, PlanRef::Paid(12)));
/// assert_eq!(view.tags()?.len(), 1);
/// assert_eq!(view.to_owned()?, user);
/// # Ok(())
/// # }
/// ```
#[macro_export]
macro_rules! record {
    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident => $view:ident {
            $($(#[$field_meta:meta])* $field_vis:vis $field:ident : $ty:ty),* $(,)?
        }
    ) => {
        $(#[$meta])*
        $vis struct $name {
            $($(#[$field_meta])* $field_vis $field: $ty,)*
        }

        #[doc = concat!("Reads a stored [`", stringify!($name), "`] in place.")]
        #[derive(Clone, Copy, Debug)]
        $vis struct $view<'a> {
            bytes: &'a [u8],
        }

        impl $name {
            const WIDTHS: &'static [Option<usize>] =
                &[$(<$ty as $crate::record::Field>::WIDTH),*];
            const NAMES: &'static [&'static str] = &[$(stringify!($field)),*];
            const SHAPE: $crate::record::Shape = $crate::record::Shape::of(Self::WIDTHS);
        }

        impl<'a> $view<'a> {
            $(
                #[doc = concat!("Reads `", stringify!($field), "`.")]
                $field_vis fn $field(&self) -> <$ty as $crate::record::Field>::View<'a> {
                    const SLOT: $crate::record::Slot = $crate::record::Slot::of(
                        $name::WIDTHS,
                        $crate::record::index_of($name::NAMES, stringify!($field)),
                    );
                    <$ty as $crate::record::Field>::view(SLOT.bytes(self.bytes, $name::SHAPE))
                }
            )*

            /// Decodes the whole record into its owned form.
            ///
            /// # Errors
            /// Fails with [`Error::Corruption`]($crate::Error::Corruption) on an
            /// invalid encoding.
            pub fn to_owned(self) -> $crate::Result<$name> {
                <$name as $crate::record::Field>::read(self.bytes)
            }
        }

        impl $crate::record::Field for $name {
            const WIDTH: Option<usize> = Self::SHAPE.width();
            type View<'a> = $crate::Result<$view<'a>>;

            fn schema() -> String {
                $crate::record::describe(stringify!($name), &[
                    $((stringify!($field), <$ty as $crate::record::Field>::schema())),*
                ])
            }

            fn write(&self, out: &mut Vec<u8>) {
                let start = out.len();
                $(
                    if <$ty as $crate::record::Field>::WIDTH.is_some() {
                        $crate::record::Field::write(&self.$field, out);
                    }
                )*
                let offsets = $crate::record::Offsets::begin(out, start, Self::SHAPE.offsets());
                $(
                    let offsets = if <$ty as $crate::record::Field>::WIDTH.is_none() {
                        let offsets = offsets.field(out);
                        $crate::record::Field::write(&self.$field, out);
                        offsets
                    } else {
                        offsets
                    };
                )*
                offsets.finish(out);
            }

            fn view(bytes: $crate::Result<&[u8]>) -> $crate::Result<$view<'_>> {
                let bytes = bytes?;
                Self::SHAPE.check(bytes)?;
                Ok($view { bytes })
            }

            fn read(bytes: &[u8]) -> $crate::Result<Self> {
                Self::SHAPE.check(bytes)?;
                Ok(Self {
                    $($field: {
                        const SLOT: $crate::record::Slot = $crate::record::Slot::of(
                            $name::WIDTHS,
                            $crate::record::index_of($name::NAMES, stringify!($field)),
                        );
                        <$ty as $crate::record::Field>::read(SLOT.bytes(bytes, Self::SHAPE)?)?
                    },)*
                })
            }
        }

        $crate::record!(@value $name, $view<'a>);
    };

    (
        $(#[$meta:meta])*
        $vis:vis enum $name:ident => $view:ident {
            $($(#[$variant_meta:meta])* $variant:ident $(($ty:ty))?),* $(,)?
        }
    ) => {
        $(#[$meta])*
        $vis enum $name {
            $($(#[$variant_meta])* $variant $(($ty))?,)*
        }

        #[doc = concat!("Reads a stored [`", stringify!($name), "`] in place.")]
        #[derive(Debug)]
        $vis enum $view<'a> {
            $(
                #[doc = concat!("[`", stringify!($name), "::", stringify!($variant), "`].")]
                $variant $((<$ty as $crate::record::Field>::View<'a>))?,
            )*
            #[doc(hidden)]
            __Borrows(::std::convert::Infallible, ::std::marker::PhantomData<&'a ()>),
        }

        impl $name {
            const NAMES: &'static [&'static str] = &[$(stringify!($variant)),*];
        }

        impl $crate::record::Field for $name {
            const WIDTH: Option<usize> = None;
            type View<'a> = $crate::Result<$view<'a>>;

            fn schema() -> String {
                $crate::record::describe(stringify!($name), &[
                    $((
                        stringify!($variant),
                        ::std::iter::empty::<String>()
                            $(.chain(Some(<$ty as $crate::record::Field>::schema())))?
                            .collect(),
                    )),*
                ])
            }

            fn write(&self, out: &mut Vec<u8>) {
                match self {
                    $(Self::$variant $(($crate::record!(@bind $ty, value)))? => {
                        const TAG: u8 =
                            $crate::record::variant_tag($name::NAMES, stringify!($variant));
                        out.push(TAG);
                        $($crate::record::Field::write($crate::record!(@use $ty, value), out);)?
                    })*
                }
            }

            fn view(bytes: $crate::Result<&[u8]>) -> $crate::Result<$view<'_>> {
                let Some((&tag, rest)) = bytes?.split_first() else {
                    return Err($crate::Error::Corruption("empty enum in a record"));
                };
                $(
                    if tag == $crate::record::variant_tag(Self::NAMES, stringify!($variant)) {
                        return Ok($view::$variant $((<$ty as $crate::record::Field>::view(Ok(
                            $crate::record::checked_bytes::<$ty>(rest)?,
                        ))))?);
                    }
                )*
                Err($crate::Error::Corruption("unknown enum variant in a record"))
            }

            fn read(bytes: &[u8]) -> $crate::Result<Self> {
                let Some((&tag, rest)) = bytes.split_first() else {
                    return Err($crate::Error::Corruption("empty enum in a record"));
                };
                $(
                    if tag == $crate::record::variant_tag(Self::NAMES, stringify!($variant)) {
                        return Ok(Self::$variant $((<$ty as $crate::record::Field>::read(rest)?))?);
                    }
                )*
                Err($crate::Error::Corruption("unknown enum variant in a record"))
            }
        }

        $crate::record!(@value $name, $view<'a>);
    };

    (@bind $ty:ty, $value:ident) => { $value };
    (@use $ty:ty, $value:ident) => { $value };

    (@value $name:ident, $view:ident<'a>) => {
        impl $crate::Value for $name {
            type Owned = Self;
            type View<'a> = $view<'a>;

            fn type_name() -> ::std::borrow::Cow<'static, str> {
                static NAME: ::std::sync::OnceLock<String> = ::std::sync::OnceLock::new();
                let name = NAME.get_or_init(|| {
                    $crate::record::stored_name(
                        stringify!($name),
                        &<Self as $crate::record::Field>::schema(),
                    )
                });
                name.as_str().into()
            }

            fn encode(&self, out: &mut Vec<u8>) {
                $crate::record::Field::write(self, out);
            }

            fn decode(bytes: &[u8]) -> $crate::Result<Self> {
                <Self as $crate::record::Field>::read(bytes)
            }

            fn view(bytes: &[u8]) -> $crate::Result<$view<'_>> {
                <Self as $crate::record::Field>::view(Ok(bytes))
            }
        }
    };
}
