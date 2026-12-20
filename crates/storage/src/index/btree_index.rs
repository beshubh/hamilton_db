use std::cmp::Ordering;
use std::ops::Bound;
use std::sync::Arc;

use common::{
    Column, ColumnReader, DataType, INVALID_PAGE_ID, PageId, Rid, Schema, SlotId, Tuple, Value,
    ValueError, ValueRef,
};

use crate::buffer::arc_replacer::AccessType;
use crate::buffer::buffer_pool_manager::BufferPoolManager;
use crate::buffer::traced_buffer_pool_manager::TracedBufferPoolManager;
use crate::error::{Result, StorageError};
use crate::index::btree::Btree;
use crate::index::{IndexMetadata, IndexTrait, LocatorKind, RowLocator};
use crate::page::PAGE_SIZE;
use crate::page::btree_header_page::BtreeHeaderPage;
use crate::page::btree_page::{KeyComparator, check_key_size};
use crate::sweep::SweepState;
use crate::wal::Logged;

type Tree = Btree<EntryComparator>;

/// Bytes a record id takes at the end of an entry.
const RID_SIZE: usize = size_of::<PageId>() + size_of::<SlotId>();

/// Bytes the length of a primary key takes at the end of an entry.
const PK_LEN_SIZE: usize = size_of::<u16>();

/// The tree's value for an entry that stores a primary key. Unused: the
/// primary key in the entry is what finds the row.
// TODO: store a guess at the rid here, to skip the primary key lookup while
// the row hasn't moved.
fn no_rid() -> Rid {
    Rid::new(INVALID_PAGE_ID, 0)
}

/// Orders index keys, which are key tuples as `Tuple::to_key` encodes them,
/// by decoding them with the index's key schema and comparing column by
/// column, as `Value::compare` orders values. NULL sorts before every other
/// value, and NULLs are equal to each other.
///
/// # Panics
/// If a key does not decode with the key schema, or a column holds a type
/// its schema does not.
pub struct KeySchemaComparator {
    key_schema: Arc<Schema>,
    /// A reader of each key column, for comparing whole keys.
    readers: Vec<ColumnReader>,
}

impl KeySchemaComparator {
    pub fn new(key_schema: Arc<Schema>) -> Self {
        let readers = (0..key_schema.len())
            .map(|idx| ColumnReader::new(&key_schema, idx).expect("the column is in the schema"))
            .collect();
        Self {
            key_schema,
            readers,
        }
    }
}

impl KeySchemaComparator {
    /// Compares the first `prefix_schema.len()` columns of `key` with
    /// `prefix`, a tuple of just those columns as `prefix_schema` encodes
    /// them.
    fn compare_prefix(&self, key: &[u8], prefix: &[u8], prefix_schema: &Schema) -> Ordering {
        if std::ptr::eq(prefix_schema, &*self.key_schema) {
            // A whole key, such as `scan_key` looks for.
            return self.compare(key, prefix);
        }
        for idx in 0..prefix_schema.len() {
            let read = |bytes, schema| {
                Tuple::value_ref_in(bytes, schema, idx)
                    .unwrap_or_else(|e| panic!("corrupt index key: {e}"))
            };
            let order =
                compare_value_refs(read(key, &self.key_schema), read(prefix, prefix_schema));
            if order.is_ne() {
                return order;
            }
        }
        Ordering::Equal
    }
}

impl KeyComparator for KeySchemaComparator {
    fn compare(&self, a: &[u8], b: &[u8]) -> Ordering {
        for reader in &self.readers {
            let order = reader
                .compare_in(a, b)
                .unwrap_or_else(|e| panic!("corrupt index key: {e}"));
            if order.is_ne() {
                return order;
            }
        }
        Ordering::Equal
    }
}

/// Orders the values of a key against those of a prefix of the key, as the
/// index orders them: column by column over the prefix's columns, with NULL
/// first.
///
/// # Panics
/// If two values of a column have types that don't compare.
pub fn compare_key_prefix(key: &[Value], prefix: &[Value]) -> Ordering {
    key.iter()
        .zip(prefix)
        .map(|(a, b)| compare_values(a, b))
        .find(|order| order.is_ne())
        .unwrap_or(Ordering::Equal)
}

/// Orders two values of a key column, with NULL first.
fn compare_values(a: &Value, b: &Value) -> Ordering {
    compare_value_refs(a.as_value_ref(), b.as_value_ref())
}

/// [`compare_values`] of values read in place.
fn compare_value_refs(a: ValueRef<'_>, b: ValueRef<'_>) -> Ordering {
    match (a.is_null(), b.is_null()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Less,
        (false, true) => Ordering::Greater,
        (false, false) => a
            .compare(b)
            .unwrap_or_else(|e| panic!("corrupt index key: {e}"))
            .expect("neither value is NULL"),
    }
}

/// What a `BtreeIndex`'s entries hold besides the key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EntryLayout {
    /// `key || rid`, with the rid as a little-endian page id and slot.
    KeyRid,
    /// `key || pk || pk_len`, with `pk_len` a little-endian `u16`.
    KeyPk,
}

impl EntryLayout {
    fn of(locator: LocatorKind) -> Self {
        match locator {
            LocatorKind::Rid => Self::KeyRid,
            LocatorKind::PrimaryKey => Self::KeyPk,
        }
    }
}

/// Orders a `BtreeIndex`'s entries by key, then by what follows the key (a
/// rid, or a primary key's bytes) to separate rows with equal keys.
///
/// Primary keys are compared as bytes, not values, so they don't always sort
/// in value order: a little-endian 256 sorts before 1.
///
/// # Panics
/// If an entry is too short for its layout, or its key does not decode.
pub struct EntryComparator {
    keys: KeySchemaComparator,
    layout: EntryLayout,
}

impl EntryComparator {
    fn new(key_schema: Arc<Schema>, layout: EntryLayout) -> Self {
        Self {
            keys: KeySchemaComparator::new(key_schema),
            layout,
        }
    }

    /// The comparator of the index `metadata` describes.
    fn of(metadata: &IndexMetadata) -> Self {
        Self::new(
            Arc::clone(metadata.key_schema()),
            EntryLayout::of(metadata.locator()),
        )
    }

    /// The comparator whose `describe` gave `format`, with a key schema of
    /// unnamed, nullable columns of the described types: the order depends
    /// on nothing else.
    fn from_format(format: &[u8], header_page_id: PageId) -> Result<Self> {
        let mismatch = || StorageError::BtreeMismatch(header_page_id);
        let (&[layout, num_columns], mut rest) =
            format.split_first_chunk::<2>().ok_or_else(mismatch)?;
        let layout = match layout {
            1 => EntryLayout::KeyRid,
            2 => EntryLayout::KeyPk,
            _ => return Err(mismatch()),
        };
        let mut columns = Vec::with_capacity(num_columns.into());
        for _ in 0..num_columns {
            let (&tag, after) = rest.split_first().ok_or_else(mismatch)?;
            rest = after;
            let data_type = match tag {
                1 => DataType::Int,
                2 => DataType::BigInt,
                3 => DataType::Double,
                4 => DataType::Bool,
                5 => {
                    let (len, after) = rest.split_first_chunk::<4>().ok_or_else(mismatch)?;
                    rest = after;
                    DataType::Varchar(u32::from_le_bytes(*len))
                }
                6 => DataType::Timestamptz,
                _ => return Err(mismatch()),
            };
            columns.push(Column::new("", data_type, true));
        }
        if !rest.is_empty() {
            return Err(mismatch());
        }
        Ok(Self::new(Arc::new(Schema::new(columns)), layout))
    }

    /// The entry for `key` in the row at `locator`.
    fn entry(&self, key: &[u8], locator: &RowLocator) -> Vec<u8> {
        let locator_len = match locator {
            RowLocator::Rid(_) => RID_SIZE,
            RowLocator::PrimaryKey(pk) => pk.data().len() + size_of::<u16>(),
        };
        let mut entry = Vec::with_capacity(key.len() + locator_len);
        entry.extend_from_slice(key);
        match (self.layout, locator) {
            (EntryLayout::KeyRid, RowLocator::Rid(rid)) => {
                entry.extend_from_slice(&rid.page_id.to_le_bytes());
                entry.extend_from_slice(&rid.slot.to_le_bytes());
            }
            (EntryLayout::KeyPk, RowLocator::PrimaryKey(pk)) => {
                let len = u16::try_from(pk.data().len())
                    .expect("a primary key is shorter than any index entry");
                entry.extend_from_slice(pk.data());
                entry.extend_from_slice(&len.to_le_bytes());
            }
            (layout, locator) => panic!("{locator:?} in an index of {layout:?} entries"),
        }
        entry
    }

    /// The key part of `entry`.
    pub fn key_of<'a>(&self, entry: &'a [u8]) -> &'a [u8] {
        match self.layout {
            EntryLayout::KeyRid => split_rid(entry).0,
            EntryLayout::KeyPk => split_pk(entry).0,
        }
    }

    /// The `RowLocator` stored in `entry`, whose tree value is `rid`.
    fn locator(&self, entry: &[u8], rid: Rid) -> RowLocator {
        match self.layout {
            EntryLayout::KeyRid => RowLocator::Rid(rid),
            EntryLayout::KeyPk => {
                RowLocator::PrimaryKey(Tuple::from_bytes(split_pk(entry).1.to_vec()))
            }
        }
    }
}

impl KeyComparator for EntryComparator {
    fn compare(&self, a: &[u8], b: &[u8]) -> Ordering {
        match self.layout {
            EntryLayout::KeyRid => {
                let ((a_key, a_rid), (b_key, b_rid)) = (split_rid(a), split_rid(b));
                self.keys.compare(a_key, b_key).then(a_rid.cmp(&b_rid))
            }
            EntryLayout::KeyPk => {
                let ((a_key, a_pk), (b_key, b_pk)) = (split_pk(a), split_pk(b));
                self.keys.compare(a_key, b_key).then(a_pk.cmp(b_pk))
            }
        }
    }

    /// `layout u8 | num_columns u8 | column*`, a column being its type's
    /// tag, and for a VARCHAR its length as a little-endian `u32`.
    fn describe(&self, out: &mut Vec<u8>) {
        out.push(match self.layout {
            EntryLayout::KeyRid => 1,
            EntryLayout::KeyPk => 2,
        });
        let columns = self.keys.key_schema.columns();
        out.push(u8::try_from(columns.len()).expect("a key has few columns"));
        for column in columns {
            match column.data_type {
                DataType::Int => out.push(1),
                DataType::BigInt => out.push(2),
                DataType::Double => out.push(3),
                DataType::Bool => out.push(4),
                DataType::Varchar(len) => {
                    out.push(5);
                    out.extend_from_slice(&len.to_le_bytes());
                }
                DataType::Timestamptz => out.push(6),
                DataType::Array => unreachable!("arrays are never stored"),
            }
        }
    }
}

/// Splits `key || rid` into the key's bytes and the record id.
///
/// # Panics
/// If `entry` is shorter than a record id.
fn split_rid(entry: &[u8]) -> (&[u8], Rid) {
    assert!(
        entry.len() >= RID_SIZE,
        "index entry shorter than a record id"
    );
    let (key, rid) = entry.split_at(entry.len() - RID_SIZE);
    let (page_id, slot) = rid.split_at(size_of::<PageId>());
    let rid = Rid::new(
        PageId::from_le_bytes(page_id.try_into().unwrap()),
        SlotId::from_le_bytes(slot.try_into().unwrap()),
    );
    (key, rid)
}

/// Splits `key || pk || pk_len` into the key's bytes and the primary key's.
///
/// # Panics
/// If `entry` is shorter than its primary key and length say.
fn split_pk(entry: &[u8]) -> (&[u8], &[u8]) {
    assert!(
        entry.len() >= PK_LEN_SIZE,
        "index entry shorter than a primary key length"
    );
    let (rest, len) = entry.split_at(entry.len() - PK_LEN_SIZE);
    let len = usize::from(u16::from_le_bytes(len.try_into().unwrap()));
    assert!(
        rest.len() >= len,
        "index entry shorter than its primary key"
    );
    rest.split_at(rest.len() - len)
}

/// Values for the first columns of an index's key, any number of them, as a
/// tuple of just those columns.
#[derive(Clone)]
struct KeyPrefix {
    key: Tuple,
    /// The first columns of the key schema, as many as the prefix has.
    schema: Arc<Schema>,
}

/// Places a key prefix among an index's entries, for
/// `Btree::begin_at_by`: before every entry whose key starts with it if
/// `tie` is `Greater`, after them if it is `Less`.
struct PrefixProbe<'a> {
    entries: &'a EntryComparator,
    schema: &'a Schema,
    /// How an entry whose key starts with the prefix compares with it.
    tie: Ordering,
}

impl KeyComparator for PrefixProbe<'_> {
    fn compare(&self, entry: &[u8], prefix: &[u8]) -> Ordering {
        let key = self.entries.key_of(entry);
        self.entries
            .keys
            .compare_prefix(key, prefix, self.schema)
            .then(self.tie)
    }
}

/// Places an entry among an index's entries, for `Btree::begin_at_by`,
/// after itself.
struct After<'a>(&'a EntryComparator);

impl KeyComparator for After<'_> {
    fn compare(&self, entry: &[u8], target: &[u8]) -> Ordering {
        self.0.compare(entry, target).then(Ordering::Less)
    }
}

/// An index stored in a B+tree, with keys that are key tuples as
/// `Tuple::to_key` encodes them.
///
/// Each entry is a key followed by the row's rid or primary key (see
/// `EntryLayout`), so rows with equal keys are separate entries. That holds
/// for a primary key index too: old versions of a row at other rids keep
/// their entries, and `Transaction::insert_entry` checks that the key is
/// free (see `concurrency::index_versions`).
pub struct BtreeIndex {
    metadata: IndexMetadata,
    tree: Tree,
}

impl BtreeIndex {
    /// The longest encoded key the index accepts, leaving room for a rid. An
    /// index that stores primary keys may accept less: the key and the
    /// primary key must fit in an entry together.
    pub const MAX_KEY_SIZE: usize = Tree::MAX_KEY_SIZE - RID_SIZE;

    /// Opens the index whose B+tree header page is `header_page_id`,
    /// formatting it as an empty tree if it was never written.
    pub fn new(
        metadata: IndexMetadata,
        header_page_id: PageId,
        bpm: Arc<BufferPoolManager>,
    ) -> Result<Self> {
        let tree = Tree::new(
            metadata.name(),
            header_page_id,
            Arc::new(TracedBufferPoolManager::new(bpm)),
            EntryComparator::of(&metadata),
        )?;
        Ok(Self { metadata, tree })
    }

    /// Formats `page` as the header page of an empty tree for an index
    /// `metadata` describes, which `new` then opens.
    pub(crate) fn format_header(page: &mut [u8; PAGE_SIZE], metadata: &IndexMetadata) {
        Tree::format_header(page, &EntryComparator::of(metadata));
    }

    /// Opens the tree of the index whose header page is `header_page_id`,
    /// ordered as the header records, without the catalog: undo runs
    /// before the catalog can be read.
    pub(crate) fn open_tree(bpm: Arc<BufferPoolManager>, header_page_id: PageId) -> Result<Tree> {
        let comparator = {
            let guard = bpm.checked_read_page(header_page_id, AccessType::Index)?;
            let header = BtreeHeaderPage::new(guard.get_data())?;
            EntryComparator::from_format(header.entry_format(), header_page_id)?
        };
        let bpm = Arc::new(TracedBufferPoolManager::new(bpm));
        Tree::new("", header_page_id, bpm, comparator)
    }

    fn sweep(&self) -> &Arc<SweepState> {
        self.tree.bpm().bpm().sweep()
    }

    /// The tree, whose keys are entries as its comparator's `key_of` reads
    /// them.
    pub fn tree(&self) -> &Btree<EntryComparator> {
        &self.tree
    }

    /// The locators of the rows whose keys are between `lower` and `upper`,
    /// in `EntryComparator` order.
    ///
    /// A bound holds values for the first columns of the key, any number of
    /// them, and keys are compared with it on those columns only. On an
    /// index on `(name, age)`, a lower bound of `Excluded(&[name])` starts
    /// after every row with that name, and one of `Included(&[name, age])`
    /// at the first row with both. `(Unbounded, Unbounded)` scans the whole
    /// index. NULL sorts first, as in the index.
    ///
    /// Fails with `ColumnCountMismatch` if a bound has more values than the
    /// key has columns, or `TypeMismatch` if a value does not have its
    /// column's type.
    ///
    /// The leaf being read stays read-latched until the iterator moves past
    /// it or is dropped, as with `Btree::begin`.
    pub fn scan_range(
        &self,
        lower: Bound<&[Value]>,
        upper: Bound<&[Value]>,
    ) -> Result<impl Iterator<Item = Result<RowLocator>>> {
        self.scan(self.prefix_bound(lower)?, self.prefix_bound(upper)?)
    }

    /// The entries after the one for `after`, a key and the locator of its
    /// row, or every entry for `None`, as their keys and locators, in
    /// `EntryComparator` order. The entry for `after` need not be in the
    /// tree. The leaf being read stays read-latched until the iterator moves
    /// past it or is dropped.
    pub(crate) fn entries_after(
        &self,
        after: Option<(&Tuple, &RowLocator)>,
    ) -> Result<impl Iterator<Item = Result<(Tuple, RowLocator)>>> {
        let cmp = self.tree.comparator();
        let iter = match after {
            Some((key, locator)) => {
                let entry = cmp.entry(key.data(), locator);
                self.tree.begin_at_by(&entry, &After(cmp))?
            }
            None => self.tree.begin()?,
        };
        Ok(iter.map(move |entry| {
            let (entry, rid) = entry?;
            let key = Tuple::from_bytes(cmp.key_of(&entry).to_vec());
            Ok((key, cmp.locator(&entry, rid)))
        }))
    }

    fn check_locator(&self, locator: &RowLocator) {
        debug_assert_eq!(
            locator.kind(),
            self.metadata.locator(),
            "locator of the wrong kind for index {}",
            self.metadata.name()
        );
    }

    fn prefix_bound(&self, bound: Bound<&[Value]>) -> Result<Bound<KeyPrefix>> {
        Ok(match bound {
            Bound::Included(values) => Bound::Included(self.prefix(values)?),
            Bound::Excluded(values) => Bound::Excluded(self.prefix(values)?),
            Bound::Unbounded => Bound::Unbounded,
        })
    }

    fn prefix(&self, values: &[Value]) -> Result<KeyPrefix> {
        let columns = self.metadata.key_schema().columns();
        if values.len() > columns.len() {
            return Err(ValueError::ColumnCountMismatch {
                expected: columns.len(),
                found: values.len(),
            }
            .into());
        }
        let schema = Schema::new(columns[..values.len()].to_vec());
        Ok(KeyPrefix {
            key: Tuple::encode(&schema, values)?,
            schema: Arc::new(schema),
        })
    }

    fn scan(
        &self,
        lower: Bound<KeyPrefix>,
        upper: Bound<KeyPrefix>,
    ) -> Result<impl Iterator<Item = Result<RowLocator>>> {
        let cmp = self.tree.comparator();
        let seek = |prefix: &KeyPrefix, tie| {
            let probe = PrefixProbe {
                entries: cmp,
                schema: &prefix.schema,
                tie,
            };
            self.tree.begin_at_by(prefix.key.data(), &probe)
        };
        let iter = match &lower {
            Bound::Included(prefix) => seek(prefix, Ordering::Greater)?,
            Bound::Excluded(prefix) => seek(prefix, Ordering::Less)?,
            Bound::Unbounded => self.tree.begin()?,
        };
        let below_upper = move |entry: &[u8]| {
            let key = cmp.key_of(entry);
            match &upper {
                Bound::Included(p) => cmp
                    .keys
                    .compare_prefix(key, p.key.data(), &p.schema)
                    .is_le(),
                Bound::Excluded(p) => cmp
                    .keys
                    .compare_prefix(key, p.key.data(), &p.schema)
                    .is_lt(),
                Bound::Unbounded => true,
            }
        };
        Ok(iter
            // An error is passed on, and the iterator ends after it.
            .take_while(move |e| match e {
                Ok((entry, _)) => below_upper(entry),
                Err(_) => true,
            })
            .map(move |e| e.map(|(entry, rid)| cmp.locator(&entry, rid))))
    }
}

impl IndexTrait for BtreeIndex {
    fn metadata(&self) -> &IndexMetadata {
        &self.metadata
    }

    /// Fails with `KeyTooLarge` if the encoded key is longer than
    /// `MAX_KEY_SIZE`, or too long to fit in an entry with the primary key.
    fn insert_entry(&self, key: &Tuple, locator: &RowLocator, by: Logged<'_>) -> Result<bool> {
        self.check_locator(locator);
        let (max, rid) = match locator {
            RowLocator::Rid(rid) => (Self::MAX_KEY_SIZE, *rid),
            RowLocator::PrimaryKey(pk) => {
                let room = Tree::MAX_KEY_SIZE.saturating_sub(pk.data().len() + PK_LEN_SIZE);
                (Self::MAX_KEY_SIZE.min(room), no_rid())
            }
        };
        check_key_size(key.data(), max)?;
        let entry = self.tree.comparator().entry(key.data(), locator);
        self.tree.insert_by(by, &entry, rid)
    }

    fn delete_entry(&self, key: &Tuple, locator: &RowLocator) -> Result<bool> {
        self.check_locator(locator);
        let removed = self
            .tree
            .remove(&self.tree.comparator().entry(key.data(), locator))?;
        // An entry that has left the tree is no longer one the next sweep
        // has to check.
        self.sweep()
            .removed(self.header_page_id(), key.data(), locator);
        Ok(removed)
    }

    fn header_page_id(&self) -> PageId {
        self.tree.header_page_id()
    }

    fn note_retired(&self, key: &Tuple, locator: &RowLocator) {
        self.check_locator(locator);
        self.sweep()
            .retired(self.header_page_id(), key.data(), locator);
    }

    fn has_entry(&self, key: &Tuple, locator: &RowLocator) -> Result<bool> {
        self.check_locator(locator);
        self.tree
            .contains(&self.tree.comparator().entry(key.data(), locator))
    }

    fn scan_key(&self, key: &Tuple, result: &mut Vec<RowLocator>) -> Result<()> {
        // `scan` from and to `key`, without copying it into the bounds.
        let cmp = self.tree.comparator();
        let schema: &Schema = self.metadata.key_schema();
        let probe = PrefixProbe {
            entries: cmp,
            schema,
            tie: Ordering::Greater,
        };
        for entry in self.tree.begin_at_by(key.data(), &probe)? {
            let (entry, rid) = entry?;
            let entry_key = cmp.key_of(&entry);
            if cmp
                .keys
                .compare_prefix(entry_key, key.data(), schema)
                .is_gt()
            {
                break;
            }
            result.push(cmp.locator(&entry, rid));
        }
        Ok(())
    }
}
