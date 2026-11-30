//! Issue #4205 (`cqlite find`) — corpus oracle for `SSTableReader::probe_generation`.
//!
//! Oracle: Cassandra-written `*-Data.db.jsonl` goldens (sstabledump 5.0.8). For every key in
//! ANY generation's golden, against EVERY generation of the table:
//!
//!   * `Hit` iff that generation's golden contains the key, else a non-`Hit` index-layer
//!     verdict (`BloomNegative` / `IndexMiss`, never `Scanned`, never `Hit`) — F1.1;
//!   * on a hit, `data_offset` = golden `partition.position` minus the partition header
//!     (`2 + key_len + 12`, see `support/partition_start.rs` for why), `byte_length` = the
//!     distance to the next golden partition start or `ToEof` for the last — F2.1/F2.2,
//!     `max_writetime` = max of every `tstamp` / `marked_deleted` in the partition JSON,
//!     `has_partition_deletion` = `partition.deletion_info` present — F2.1.
//!
//! Never compares against CQLite's own scan output. Every case asserts per (key, generation)
//! and counts its probes; a case that probed nothing fails (#3220).

#![cfg(all(feature = "state_machine", not(feature = "tombstones")))]
// The harness body is shared with `large_find_corpus`, where the slow absent-key sweep moved
// (#4259 task 2.6); items only the other includer uses are legitimately dead here.
#![allow(dead_code, unused_imports)]

#[path = "support/datasets_root.rs"]
mod datasets_root;

include!("support/find_corpus_harness.rs");

#[tokio::test]
async fn probe_generation_matches_sstabledump_goldens_per_key_per_generation() {
    let mut cases_run = 0;
    for case in CASES {
        let dir = resolve(case);
        let schema = load_schema(case.schema, case.table);
        let gens = data_dbs(&dir);
        assert!(
            !gens.is_empty(),
            "{}.{}: no generation",
            case.keyspace,
            case.table
        );
        let bti_files = gens.iter().all(|g| g.to_string_lossy().contains("-bti-"));
        assert_eq!(
            bti_files, case.bti,
            "{}.{}: format of fixture",
            case.keyspace, case.table
        );

        // Per generation: golden partitions + reader.
        let mut goldens: Vec<Vec<GoldenPartition>> = Vec::new();
        let mut readers = Vec::new();
        for g in &gens {
            let jsonl = PathBuf::from(format!("{}.jsonl", g.display()));
            goldens.push(read_golden(&jsonl, &schema, case.bti));
            readers.push(open(g).await);
        }
        // Universe: every key of every generation, deduplicated.
        let mut universe: BTreeMap<Vec<u8>, ()> = BTreeMap::new();
        for g in &goldens {
            for p in g {
                universe.insert(p.key.clone(), ());
            }
        }
        let mut hits = 0usize;
        let mut negatives = 0usize;
        let cancel = ScanCancel::new();
        for key in universe.keys() {
            for (gi, reader) in readers.iter().enumerate() {
                let probe = reader
                    .probe_generation(key, Some(&schema), &cancel)
                    .await
                    .unwrap_or_else(|e| panic!("{}.{} gen {gi}: {e}", case.keyspace, case.table));
                let idx = goldens[gi].iter().position(|p| &p.key == key);
                match (idx, probe) {
                    (Some(i), GenerationProbe::Hit(d)) => {
                        let p = &goldens[gi][i];
                        assert_eq!(
                            d.data_offset,
                            Some(p.start),
                            "{}.{} gen {gi}: offset",
                            case.keyspace,
                            case.table
                        );
                        let want = goldens[gi]
                            .iter()
                            .map(|q| q.start)
                            .filter(|s| *s > p.start)
                            .min()
                            .map_or(ByteLength::ToEof, |next| ByteLength::Known(next - p.start));
                        assert_eq!(
                            d.byte_length, want,
                            "{}.{} gen {gi}: length",
                            case.keyspace, case.table
                        );
                        assert_eq!(
                            d.max_writetime, p.max_ts,
                            "{}.{} gen {gi}: max_writetime",
                            case.keyspace, case.table
                        );
                        assert_eq!(
                            d.has_partition_deletion, p.deleted,
                            "{}.{} gen {gi}: partition deletion",
                            case.keyspace, case.table
                        );
                        hits += 1;
                    }
                    (None, GenerationProbe::BloomNegative) if !case.bti => negatives += 1,
                    (None, GenerationProbe::IndexMiss) => negatives += 1,
                    (idx, probe) => panic!(
                        "{}.{} gen {gi}: golden contains key = {}, probe = {probe:?}",
                        case.keyspace,
                        case.table,
                        idx.is_some()
                    ),
                }
            }
        }
        assert!(
            hits > 0,
            "{}.{}: no Hit was ever produced",
            case.keyspace,
            case.table
        );
        eprintln!(
            "{}.{}: {} generation(s), {} golden key(s), {hits} hit(s), {negatives} negative(s)",
            case.keyspace,
            case.table,
            gens.len(),
            universe.len()
        );
        // Only a multi-generation table can produce a cross-generation negative; the others
        // are covered by the absent-key test below.
        if gens.len() > 1 && goldens.iter().any(|g| g.len() != universe.len()) {
            assert!(
                negatives > 0,
                "{}.{}: expected cross-generation negatives",
                case.keyspace,
                case.table
            );
        }
        cases_run += 1;
    }
    assert_eq!(cases_run, CASES.len(), "every case must run (fail-closed)");
}

/// F1.3: with `Filter.db` deleted (temp copy) an absent key is `IndexMiss`, never unmeasured.
#[tokio::test]
async fn absent_filter_still_yields_index_miss() {
    let case = &CASES[0];
    let dir = resolve(case);
    let schema = load_schema(case.schema, case.table);
    let tmp = tempfile::tempdir().expect("tempdir");
    for e in std::fs::read_dir(&dir).expect("read dir") {
        let p = e.expect("entry").path();
        if p.is_file() && !p.to_string_lossy().ends_with("-Filter.db") {
            std::fs::copy(&p, tmp.path().join(p.file_name().expect("name"))).expect("copy");
        }
    }
    let gens = data_dbs(tmp.path());
    assert!(!gens.is_empty());
    let key = encode_key(
        &schema,
        &[Json::String(uuid::Uuid::from_u128(0xBEEF).to_string())],
    );
    let reader = open(&gens[0]).await;
    let probe = reader
        .probe_generation(&key, Some(&schema), &ScanCancel::new())
        .await
        .expect("probe");
    assert_eq!(probe, GenerationProbe::IndexMiss);
}
