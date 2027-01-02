//! A test-only decoder of uncompressed `nb` `Data.db` files, rendering the lines
//! `sstabledump -d` prints (cassandra-5.0.8), so compaction output can be compared with
//! Cassandra's without going through CQLite's reader: every cell's value, timestamp, TTL and
//! `localDeletionTime`, every deletion, and each row's liveness.
//!
//! Wire format: `db/rows/UnfilteredSerializer.java`, `db/rows/Cell.java` (`Serializer`),
//! `db/SerializationHeader.java`, `db/rows/EncodingStats.java`.
//!
//! Covers what the fixtures hold and nothing else: `int` partition and clustering keys, `int`
//! and `text` values, `map<text,int>`, `set<text>`, `list<int>` and the UDT `(a int, b text)`.
//! Anything else panics, so an unsupported fixture can never compare equal.

use std::path::Path;

/// `EncodingStats` epochs (`db/rows/EncodingStats.java`).
const TIMESTAMP_EPOCH: i64 = 1_442_880_000_000_000;
const DELETION_TIME_EPOCH: i64 = 1_442_880_000;
const EMPTY_STATIC_ROW: &str = "Row[info=[ts=-9223372036854775808] ]: STATIC |";

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind {
    Int,
    Text,
    Map,
    Set,
    List,
    Udt,
}

impl Kind {
    pub fn of(data_type: &str) -> Self {
        match data_type.replace(' ', "").as_str() {
            "int" => Kind::Int,
            "text" => Kind::Text,
            "map<text,int>" => Kind::Map,
            "set<text>" => Kind::Set,
            "list<int>" => Kind::List,
            "u1" => Kind::Udt,
            other => panic!("raw_dump: unsupported type {other}"),
        }
    }

    fn is_complex(self) -> bool {
        !matches!(self, Kind::Int | Kind::Text)
    }
}

/// The regular and static columns of one table.
pub struct Columns {
    regular: Vec<(String, Kind)>,
    static_: Vec<(String, Kind)>,
}

impl Columns {
    /// `(name, type, is_static)`, in any order.
    pub fn new(columns: impl IntoIterator<Item = (String, String, bool)>) -> Self {
        let mut regular = Vec::new();
        let mut static_ = Vec::new();
        for (name, data_type, is_static) in columns {
            let entry = (name, Kind::of(&data_type));
            if is_static {
                static_.push(entry);
            } else {
                regular.push(entry);
            }
        }
        // `db/Columns.java`: simple columns before complex ones, then by name.
        for group in [&mut regular, &mut static_] {
            group.sort_by(|a, b| (a.1.is_complex(), &a.0).cmp(&(b.1.is_complex(), &b.0)));
        }
        Self { regular, static_ }
    }
}

struct Reader<'a> {
    data: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> &'a [u8] {
        let out = &self.data[self.at..self.at + n];
        self.at += n;
        out
    }

    fn u8(&mut self) -> u8 {
        self.take(1)[0]
    }

    fn u16(&mut self) -> u16 {
        u16::from_be_bytes(self.take(2).try_into().expect("2 bytes"))
    }

    fn i32(&mut self) -> i32 {
        i32::from_be_bytes(self.take(4).try_into().expect("4 bytes"))
    }

    fn i64(&mut self) -> i64 {
        i64::from_be_bytes(self.take(8).try_into().expect("8 bytes"))
    }

    /// `utils/vint/VIntCoding.java` unsigned VInt.
    fn vuint(&mut self) -> u64 {
        let first = self.u8();
        let extra = first.leading_ones() as usize;
        let mask = if extra >= 8 { 0 } else { 0xff >> extra };
        let mut value = u64::from(first & mask);
        for byte in self.take(extra) {
            value = (value << 8) | u64::from(*byte);
        }
        value
    }

    fn vbytes(&mut self) -> &'a [u8] {
        let len = self.vuint() as usize;
        self.take(len)
    }
}

/// The delta bases of one SSTable's `SerializationHeader`.
struct Base {
    timestamp: i64,
    ldt: i64,
    ttl: i64,
}

impl Base {
    fn read(statistics: &[u8]) -> Self {
        let mut r = Reader {
            data: statistics,
            at: 0,
        };
        let components = r.i32();
        let _checksum = r.i32();
        for _ in 0..components {
            let (kind, offset) = (r.i32(), r.i32());
            // `MetadataType.HEADER`.
            if kind == 3 {
                let mut h = Reader {
                    data: statistics,
                    at: offset as usize,
                };
                return Base {
                    timestamp: TIMESTAMP_EPOCH.wrapping_add(h.vuint() as i64),
                    ldt: DELETION_TIME_EPOCH.wrapping_add(h.vuint() as i64),
                    ttl: h.vuint() as i64,
                };
            }
        }
        panic!("Statistics.db has no serialization header");
    }

    fn timestamp(&self, r: &mut Reader<'_>) -> i64 {
        self.timestamp.wrapping_add(r.vuint() as i64)
    }

    fn ldt(&self, r: &mut Reader<'_>) -> u32 {
        self.ldt.wrapping_add(r.vuint() as i64) as u32
    }

    fn ttl(&self, r: &mut Reader<'_>) -> i32 {
        self.ttl.wrapping_add(r.vuint() as i64) as i32
    }

    /// `(markedForDeleteAt, localDeletionTime)`.
    fn deletion(&self, r: &mut Reader<'_>) -> (i64, u32) {
        let marked = self.timestamp(r);
        (marked, self.ldt(r))
    }
}

struct Liveness {
    timestamp: i64,
    /// `(ttl, localExpirationTime)`.
    expiry: Option<(i32, u32)>,
}

fn int(bytes: &[u8]) -> i32 {
    i32::from_be_bytes(bytes.try_into().expect("int"))
}

fn text(bytes: &[u8]) -> &str {
    std::str::from_utf8(bytes).expect("utf8")
}

fn uuid(b: &[u8]) -> String {
    let h: String = b.iter().map(|x| format!("{x:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &h[0..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..]
    )
}

/// One cell (`db/rows/Cell.java` `Serializer.deserialize`).
fn cell(r: &mut Reader<'_>, base: &Base, row: &Liveness, name: &str, kind: Kind) -> String {
    let flags = r.u8();
    let (deleted, expiring, empty) = (flags & 0x01 != 0, flags & 0x02 != 0, flags & 0x04 != 0);
    let (row_ts, row_ttl) = (flags & 0x08 != 0, flags & 0x10 != 0);
    let timestamp = if row_ts {
        assert_ne!(row.timestamp, i64::MIN, "borrowed timestamp, no liveness");
        row.timestamp
    } else {
        base.timestamp(r)
    };
    let inherited = row_ttl.then(|| row.expiry.expect("borrowed TTL, no expiring liveness"));
    let ldt = match inherited {
        Some((_, ldt)) => Some(ldt),
        None => (deleted || expiring).then(|| base.ldt(r)),
    };
    let ttl = match inherited {
        Some((ttl, _)) => Some(ttl),
        None => expiring.then(|| base.ttl(r)),
    };
    let path = kind.is_complex().then(|| r.vbytes());
    // A multicell column's type is variable-length, so every complex value is length-prefixed
    // whatever its element type (`Cell.Serializer`: `header.getType(column).writeValue`).
    let value = if empty {
        String::new()
    } else {
        match kind {
            Kind::Int => int(r.take(4)).to_string(),
            Kind::Text => text(r.vbytes()).to_string(),
            Kind::Map | Kind::List => int(r.vbytes()).to_string(),
            Kind::Set => panic!("set cell with a value"),
            Kind::Udt => {
                let hex: String = r.vbytes().iter().map(|x| format!("{x:02x}")).collect();
                format!("0x{hex}")
            }
        }
    };
    let value = if deleted {
        "<tombstone>".to_string()
    } else {
        value
    };
    let name = match (kind, path) {
        (Kind::Map | Kind::Set, Some(p)) => format!("{name}[{}]", text(p)),
        (Kind::List, Some(p)) => format!("{name}[{}]", uuid(p)),
        _ => name.to_string(),
    };
    let mut out = format!("[{name}={value} ts={timestamp}");
    if let Some(ttl) = ttl {
        out.push_str(&format!(" ttl={ttl}"));
    }
    if let Some(ldt) = ldt {
        out.push_str(&format!(" ldt={ldt}"));
    }
    out.push(']');
    out
}

fn clustering_int(r: &mut Reader<'_>) -> i32 {
    // One clustering column: a two-bit null/empty header, then the fixed-width value.
    assert_eq!(r.vuint(), 0, "null or empty clustering value");
    int(r.take(4))
}

/// The `sstabledump -d` lines of the SSTable at `data_db`.
pub fn dump(data_db: &Path, columns: &Columns) -> Vec<String> {
    let name = data_db.file_name().and_then(|n| n.to_str()).expect("name");
    let statistics = data_db.with_file_name(name.replace("-Data.db", "-Statistics.db"));
    assert!(
        !data_db
            .with_file_name(name.replace("-Data.db", "-CompressionInfo.db"))
            .exists(),
        "raw_dump reads uncompressed Data.db only"
    );
    let base = Base::read(&std::fs::read(statistics).expect("Statistics.db"));
    let data = std::fs::read(data_db).expect("Data.db");
    let mut r = Reader { data: &data, at: 0 };
    let mut out = Vec::new();
    while r.at < data.len() {
        let key_len = r.u16() as usize;
        let pk = int(r.take(key_len));
        let (ldt, marked) = (r.i32() as u32, r.i64());
        if marked != i64::MIN {
            out.push(format!("[{pk}] deletedAt={marked}, localDeletion={ldt}"));
        }
        loop {
            let flags = r.u8();
            if flags & 0x01 != 0 {
                break;
            }
            if flags & 0x02 != 0 {
                out.push(format!("[{pk}] {}", marker(&mut r, &base)));
                continue;
            }
            let line = row(&mut r, &base, columns, flags);
            // A table with static columns always serializes a static row; `sstabledump`
            // prints none for an empty one.
            if line != EMPTY_STATIC_ROW {
                out.push(format!("[{pk}] {line}"));
            }
        }
    }
    out
}

fn marker(r: &mut Reader<'_>, base: &Base) -> String {
    let kind = r.u8();
    let size = r.u16();
    let bound = (size == 1).then(|| clustering_int(r));
    assert!(size <= 1);
    let _body = r.vuint();
    let _previous = r.vuint();
    // `db/ClusteringBoundOrBoundary` kinds.
    let (name, deletions) = match kind {
        0 => ("EXCL_END_BOUND", 1),
        1 => ("INCL_START_BOUND", 1),
        2 => ("EXCL_END_INCL_START_BOUNDARY", 2),
        5 => ("INCL_END_EXCL_START_BOUNDARY", 2),
        6 => ("INCL_END_BOUND", 1),
        7 => ("EXCL_START_BOUND", 1),
        other => panic!("marker kind {other}"),
    };
    let times: Vec<String> = (0..deletions)
        .map(|_| {
            let (marked, ldt) = base.deletion(r);
            format!("{marked}/{ldt}")
        })
        .collect();
    let bound = bound.map(|v| v.to_string()).unwrap_or_default();
    format!("Marker {name}({bound})@{}", times.join("-"))
}

fn row(r: &mut Reader<'_>, base: &Base, columns: &Columns, flags: u8) -> String {
    let is_static = flags & 0x80 != 0 && r.u8() & 0x01 != 0;
    let clustering = if is_static {
        "STATIC".to_string()
    } else {
        clustering_int(r).to_string()
    };
    let size = r.vuint() as usize;
    let end = r.at + size;
    let _previous = r.vuint();
    let mut liveness = Liveness {
        timestamp: i64::MIN,
        expiry: None,
    };
    if flags & 0x04 != 0 {
        liveness.timestamp = base.timestamp(r);
    }
    if flags & 0x08 != 0 {
        let ttl = base.ttl(r);
        liveness.expiry = Some((ttl, base.ldt(r)));
    }
    let mut info = format!("ts={}", liveness.timestamp);
    if let Some((ttl, ldt)) = liveness.expiry {
        info.push_str(&format!(" ttl={ttl}, let={ldt}"));
    }
    let mut header = format!("Row[info=[{info}]");
    if flags & 0x10 != 0 {
        let (marked, ldt) = base.deletion(r);
        header.push_str(&format!(" del=deletedAt={marked}, localDeletion={ldt}"));
    }
    let group = if is_static {
        &columns.static_
    } else {
        &columns.regular
    };
    // `Columns.Serializer.serializeSubset`: for fewer than 64 columns, the missing ones.
    let missing = if flags & 0x20 != 0 { 0 } else { r.vuint() };
    let mut cells = Vec::new();
    for (index, (name, kind)) in group.iter().enumerate() {
        if missing & (1 << index) != 0 {
            continue;
        }
        if !kind.is_complex() {
            cells.push(cell(r, base, &liveness, name, *kind));
            continue;
        }
        if flags & 0x40 != 0 {
            let (marked, ldt) = base.deletion(r);
            if marked != i64::MIN {
                cells.push(format!(
                    "del({name})=deletedAt={marked}, localDeletion={ldt}"
                ));
            }
        }
        for _ in 0..r.vuint() {
            cells.push(cell(r, base, &liveness, name, *kind));
        }
    }
    assert_eq!(r.at, end, "row size mismatch");
    let line = format!("{header} ]: {clustering} | {}", cells.join(", "));
    line.trim_end().to_string()
}

/// The STATS bounds (`io/sstable/metadata/StatsMetadata.java`) of the SSTable at `data_db`:
/// min and max timestamp, min and max `localDeletionTime`, and max TTL.
pub fn stats_bounds(data_db: &Path) -> [i64; 5] {
    let name = data_db.file_name().and_then(|n| n.to_str()).expect("name");
    let statistics = data_db.with_file_name(name.replace("-Data.db", "-Statistics.db"));
    let statistics = std::fs::read(statistics).expect("Statistics.db");
    let mut r = Reader {
        data: &statistics,
        at: 0,
    };
    let components = r.i32();
    let _checksum = r.i32();
    for _ in 0..components {
        let (kind, offset) = (r.i32(), r.i32());
        // `MetadataType.STATS`.
        if kind != 2 {
            continue;
        }
        let mut s = Reader {
            data: &statistics,
            at: offset as usize,
        };
        // Partition size and cell count histograms, then the commit log position.
        for _ in 0..2 {
            let buckets = s.i32() as usize;
            s.take(buckets * 16);
        }
        s.take(12);
        let (min_ts, max_ts) = (s.i64(), s.i64());
        let (min_ldt, max_ldt) = (s.i32(), s.i32());
        let (_min_ttl, max_ttl) = (s.i32(), s.i32());
        return [
            min_ts,
            max_ts,
            min_ldt.into(),
            max_ldt.into(),
            max_ttl.into(),
        ];
    }
    panic!("Statistics.db has no STATS component");
}
