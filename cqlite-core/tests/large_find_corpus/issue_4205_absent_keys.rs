//! The slow test of #4205's corpus oracle (about 9-12 s, over the D4 10 s rule); see `large_find_corpus.rs`.
#![cfg(all(feature = "state_machine", not(feature = "tombstones")))]
#![allow(dead_code, unused_imports)]

#[path = "../support/datasets_root.rs"]
mod datasets_root;

include!("../support/find_corpus_harness.rs");

/// F1.2 (+F1.4 for BTI): keys present in NO generation never report `Hit` or `Scanned`.
#[tokio::test]
async fn absent_keys_are_index_layer_negatives_never_hit_or_scanned() {
    for case in CASES {
        let dir = resolve(case);
        let schema = load_schema(case.schema, case.table);
        let gens = data_dbs(&dir);
        let mut present = std::collections::HashSet::new();
        for g in &gens {
            for p in read_golden(
                &PathBuf::from(format!("{}.jsonl", g.display())),
                &schema,
                case.bti,
            ) {
                present.insert(p.key);
            }
        }
        let mut readers = Vec::new();
        for g in &gens {
            readers.push(open(g).await);
        }
        let cancel = ScanCancel::new();
        let mut probed = 0;
        let mut collisions = 0;
        for n in 0..4096u32 {
            let parts: Vec<Json> = schema
                .partition_keys
                .iter()
                .map(|c| match c.data_type.to_ascii_lowercase().as_str() {
                    "uuid" => {
                        Json::String(uuid::Uuid::from_u128(0xA5A5_0000 + u128::from(n)).to_string())
                    }
                    "int" => Json::String((900_000 + n).to_string()),
                    _ => Json::String(format!("absent-{n}")),
                })
                .collect();
            let key = encode_key(&schema, &parts);
            if present.contains(&key) {
                continue;
            }
            for g in &gens {
                let reader = open(g).await;
                let probe = reader
                    .probe_generation(&key, Some(&schema), &cancel)
                    .await
                    .expect("probe");
                assert!(
                    matches!(
                        probe,
                        GenerationProbe::BloomNegative | GenerationProbe::IndexMiss
                    ),
                    "{}.{}: absent key reported {probe:?}",
                    case.keyspace,
                    case.table
                );
                if case.bti && matches!(reader.lookup_partition_via_bti_trie(&key), Ok(Some(_))) {
                    // F1.4: the trie returned a CANDIDATE (prefix collision) for an absent key,
                    // and the verdict is still IndexMiss with no scan.
                    collisions += 1;
                }
                probed += 1;
            }
        }
        assert!(
            probed > 0,
            "{}.{}: probed nothing",
            case.keyspace,
            case.table
        );
        if case.bti {
            assert!(
                collisions > 0,
                "{}.{}: no BTI prefix collision was exercised",
                case.keyspace,
                case.table
            );
        }
    }
}
