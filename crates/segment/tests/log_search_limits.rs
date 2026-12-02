//! The limits of a search over a log part are enforced: a query one row, one
//! term or one byte over a limit is refused with `InvalidArgument` naming it,
//! and one at the limit is answered as a scan answers it. The text a word is
//! found in may be the body or only the attributes.

mod log_support;

use log_support::*;
use nwdb_core::Error;
use nwdb_segment::SearchLimits;
use nwdb_segment::textindex::Query;
use rand::SeedableRng;
use rand::rngs::StdRng;

fn string_body(text: &str) -> Vec<u8> {
    let mut v = vec![0x0a];
    varint(&mut v, text.len());
    v.extend_from_slice(text.as_bytes());
    v
}

#[test]
fn every_search_limit_is_enforced_at_its_bound_on_a_log_part() {
    let mut rng = StdRng::seed_from_u64(9);
    let w = world(&mut rng);
    let mut model = rows(&mut rng, &w, 120, 4);
    for (i, m) in model.iter_mut().enumerate() {
        // `everywhere` in every row, in the body of some and the attributes of
        // the others; `bodyonly` and `attrsonly` where they say; twelve words
        // that share a prefix.
        if i % 2 == 0 {
            m.body = Some(string_body(&format!(
                "everywhere bodyonly pre{} x{i}",
                (i / 2) % 12
            )));
            m.attrs = format!("line {i}").into_bytes();
        } else {
            m.body = Some(vec![0x10, 1]);
            m.attrs = format!("everywhere attrsonly\nother {i}").into_bytes();
        }
    }
    let tmp = tempfile::tempdir().unwrap();
    let (_, r) = write_part(tmp.path(), 1, &model, 50, options());
    let rows = model.len();
    let answer = |q: &Query, limits: SearchLimits| r.search_counted(q, &limits);
    let refused = |q: &Query, limits: SearchLimits, what: &str| match answer(q, limits) {
        Err(Error::InvalidArgument(m)) => m,
        other => panic!("{what}: {q:?} with {limits:?}: {other:?}"),
    };
    let agrees = |q: &Query, limits: SearchLimits| {
        let (got, spent) = answer(q, limits).unwrap();
        assert_eq!(got, brute(q, &model), "{q:?}");
        assert!(spent <= limits.max_confirm_bytes, "{q:?}: {spent}");
    };

    let every = Query::Term("everywhere".into());
    for q in [
        every.clone(),
        Query::Term("bodyonly".into()),
        Query::Term("attrsonly".into()),
        Query::And(vec![
            Query::Term("bodyonly".into()),
            Query::Term("attrsonly".into()),
        ]),
    ] {
        agrees(&q, SearchLimits::default());
    }
    assert_eq!(
        answer(&every, SearchLimits::default()).unwrap().0.len(),
        rows
    );

    // Rows of a leaf.
    let at = |n: usize| SearchLimits {
        max_leaf_rows: n,
        ..SearchLimits::default()
    };
    agrees(&every, at(rows));
    let m = refused(&every, at(rows - 1), "rows of a leaf");
    assert!(m.contains("everywhere"), "{m}");
    // A negation needs every row of the part.
    let not = Query::Not(Box::new(Query::Term("bodyonly".into())));
    agrees(&not, at(rows));
    refused(&not, at(rows - 1), "rows of the part");
    // An empty AND is every row too.
    let none = Query::And(Vec::new());
    agrees(&none, at(rows));
    refused(&none, at(rows - 1), "empty AND");

    // Terms of a prefix.
    let prefix = Query::Prefix("pre".into());
    let terms = |n| SearchLimits {
        max_prefix_terms: n,
        ..SearchLimits::default()
    };
    agrees(&prefix, terms(12));
    let m = refused(&prefix, terms(11), "terms of a prefix");
    assert!(m.contains("pre*"), "{m}");

    // Bytes read to confirm a phrase.
    let phrase = Query::Phrase(vec!["everywhere".into(), "bodyonly".into()]);
    let (_, needed) = answer(&phrase, SearchLimits::default()).unwrap();
    assert!(needed > 0);
    let bytes = |n| SearchLimits {
        max_confirm_bytes: n,
        ..SearchLimits::default()
    };
    agrees(&phrase, bytes(needed));
    refused(&phrase, bytes(needed - 1), "bytes to confirm");
    // Two phrases: the bytes of both count against one limit.
    let two = Query::Or(vec![
        phrase.clone(),
        Query::Phrase(vec!["everywhere".into(), "attrsonly".into()]),
    ]);
    let (_, both) = answer(&two, SearchLimits::default()).unwrap();
    assert!(both > needed);
    agrees(&two, bytes(both));
    refused(&two, bytes(both - 1), "bytes of two phrases");
}

/// A phrase matches inside one piece only: not across two lines of the
/// attributes, not from the body into the attributes, and not across a
/// merge that stores both pieces in one block.
#[test]
fn a_phrase_never_matches_across_two_pieces_of_a_row() {
    let mut rng = StdRng::seed_from_u64(10);
    let w = world(&mut rng);
    let mut model = rows(&mut rng, &w, 40, 2);
    for (i, m) in model.iter_mut().enumerate() {
        match i % 4 {
            0 => {
                m.body = Some(string_body("alpha beta"));
                m.attrs = b"gamma delta".to_vec();
            }
            1 => {
                m.body = None;
                m.attrs = b"alpha beta\ngamma delta".to_vec();
            }
            2 => {
                m.body = Some(string_body("beta gamma"));
                m.attrs.clear();
            }
            _ => {
                m.body = Some(string_body("alpha"));
                m.attrs = b"beta gamma delta".to_vec();
            }
        }
    }
    let tmp = tempfile::tempdir().unwrap();
    let (_, r) = write_part(tmp.path(), 1, &model, 7, options());
    let (_, a) = write_part(tmp.path(), 2, &model[..20], 7, options());
    let (_, b) = write_part(tmp.path(), 3, &model[20..], 7, options());
    let (meta, _) = nwdb_segment::merge_log_parts(
        &[&a, &b],
        tmp.path(),
        4,
        WINDOW_START,
        WINDOW_NS,
        nwdb_segment::MergeOptions::default(),
    )
    .unwrap();
    let m = nwdb_segment::LogPartReader::open(part_dir(tmp.path(), 4), &meta).unwrap();
    let phrase = |w: &[&str]| Query::Phrase(w.iter().map(|s| (*s).to_string()).collect());
    for q in [
        phrase(&["beta", "gamma"]),
        phrase(&["alpha", "beta", "gamma"]),
        phrase(&["alpha", "beta"]),
        phrase(&["gamma", "delta"]),
        phrase(&["beta", "gamma", "delta"]),
        Query::And(vec![
            phrase(&["alpha", "beta"]),
            phrase(&["gamma", "delta"]),
        ]),
    ] {
        let want = brute(&q, &model);
        for (what, reader) in [("written", &r), ("merged", &m)] {
            let (got, _) = reader.search_counted(&q, &SearchLimits::default()).unwrap();
            assert_eq!(got, want, "{what}: {q:?}");
        }
    }
}
