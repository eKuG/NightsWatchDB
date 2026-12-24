//! Writing a profile part and reading it back: the column types, every sample
//! and stack, the sort order, the directory, the window and the caps.

mod profile_support;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use nwdb_core::{Error, PartKind, frame_key, frame_label};
use nwdb_segment::{
    PROFILE_FORMAT_VERSION, PROFILE_LABEL_COLUMNS, ProfileEntry, ProfilePartReader,
    ProfilePartWriter, WriterOptions, profile_col, profile_cuts, profile_cuts_capped,
    profile_frame_at, profile_frames_schema, profile_samples_schema, profile_stacks_schema,
    sorted_profile_rows,
};
use nwdb_testkit::parts::MemParts;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use profile_support::*;
use std::collections::BTreeSet;

fn check_types(r: &ProfilePartReader) {
    let stacks: Vec<u32> = (0..r.stack_count() as u32).collect();
    let frames: Vec<u32> = (0..r.frame_count() as u32).collect();
    for (batches, schema) in [
        (
            r.samples(0, r.sample_count(), None).unwrap(),
            profile_samples_schema(),
        ),
        (r.stacks(&stacks, None).unwrap(), profile_stacks_schema()),
        (r.frames(&frames, None).unwrap(), profile_frames_schema()),
    ] {
        assert!(!batches.is_empty());
        for b in batches {
            let got: Vec<_> = b
                .schema()
                .fields()
                .iter()
                .map(|f| (f.name().clone(), f.data_type().clone()))
                .collect();
            let want: Vec<_> = schema
                .fields()
                .iter()
                .map(|f| (f.name().clone(), f.data_type().clone()))
                .collect();
            assert_eq!(got, want);
        }
    }
}

#[test]
fn parquet_returns_the_declared_types_from_disk_and_from_memory() {
    let tmp = tempfile::tempdir().unwrap();
    let pool = pool(1, 40, 30, 8);
    let meta = write_part(
        tmp.path(),
        1,
        &rows(2, 500, &pool),
        100,
        WriterOptions::default(),
    );
    check_types(&open(tmp.path(), &meta));
    let mem = MemParts::from_dir(&part_dir(tmp.path(), 1));
    check_types(&ProfilePartReader::open_from(&mem, &meta).unwrap());
    mem.set_remote(true);
    check_types(&ProfilePartReader::open_from(&mem, &meta).unwrap());
}

#[test]
fn every_sample_and_stack_comes_back_from_batches_that_share_stacks() {
    let tmp = tempfile::tempdir().unwrap();
    let pool = pool(3, 60, 50, 10);
    let model = rows(4, 3000, &pool);
    // Small row groups and many batches, so that stacks, frames and samples
    // cross both.
    let options = WriterOptions {
        row_group_bytes: 16 << 10,
        ..WriterOptions::default()
    };
    let meta = write_part(tmp.path(), 1, &model, 137, options);
    let r = open(tmp.path(), &meta);
    let want = sorted(&model);
    let got = read_back(&r);
    assert_eq!(got.len(), want.len());
    for (g, w) in got.iter().zip(&want) {
        assert_eq!(g, w);
    }
    // Each distinct stack and frame once.
    let stacks: BTreeSet<_> = model.iter().map(|r| r.stack.clone()).collect();
    let frames: BTreeSet<_> = model.iter().flat_map(|r| r.stack.clone()).collect();
    assert_eq!(r.stack_count(), stacks.len() as u64);
    assert_eq!(r.frame_count(), frames.len() as u64);
    assert_eq!(meta.kind, PartKind::Profiles);
    assert_eq!(meta.format_version, PROFILE_FORMAT_VERSION);
    assert_eq!(meta.rows, 3000);
    assert_eq!(meta.traces, r.stack_count());
    assert_eq!(
        meta.min_start_ns,
        model.iter().map(|r| r.start_ns).min().unwrap()
    );
    assert_eq!(
        meta.max_end_ns,
        model.iter().map(|r| r.time_ns).max().unwrap()
    );
    assert_eq!(meta.files.len(), 4);
    r.verify().unwrap();
}

#[test]
fn a_part_of_empty_stacks_alone_has_no_frames_and_negative_values_are_kept() {
    let tmp = tempfile::tempdir().unwrap();
    let mut row = Row::at(1, Vec::new());
    row.value = -7;
    row.values = vec![-7];
    row.service = None;
    let meta = write_part(tmp.path(), 1, &[row.clone()], 10, WriterOptions::default());
    let r = open(tmp.path(), &meta);
    assert_eq!((r.stack_count(), r.frame_count()), (1, 0));
    assert_eq!(read_back(&r), vec![row]);
    assert_eq!(entries(&r)[0].sum, -7);
    r.verify().unwrap();
}

#[test]
fn the_directory_has_one_entry_for_each_run_in_sort_order() {
    let tmp = tempfile::tempdir().unwrap();
    let pool = pool(5, 20, 10, 4);
    let model = rows(6, 2000, &pool);
    let meta = write_part(tmp.path(), 1, &model, 500, WriterOptions::default());
    let r = open(tmp.path(), &meta);
    let mut want: Vec<ProfileEntry> = Vec::new();
    let mut times = BTreeSet::new();
    for (i, row) in sorted(&model).iter().enumerate() {
        let new = want.last().is_none_or(|e| {
            (e.service_name.as_deref(), &*e.sample_type, e.period)
                != (row.service.as_deref(), row.sample_type.as_str(), row.period)
        });
        if new {
            times.clear();
            want.push(ProfileEntry {
                service_name: row.service.as_deref().map(Into::into),
                sample_type: row.sample_type.as_str().into(),
                sample_unit: row.sample_unit.as_str().into(),
                period_type: row.period_type.as_str().into(),
                period_unit: row.period_unit.as_str().into(),
                period: row.period,
                first_row: i as u64,
                min_time_ns: i64::MAX,
                max_time_ns: i64::MIN,
                min_start_ns: i64::MAX,
                ..ProfileEntry::default()
            });
        }
        let e = want.last_mut().unwrap();
        times.insert(row.time_ns);
        e.rows += 1;
        e.sum += i128::from(row.value);
        e.observations += if row.timestamps.is_empty() {
            row.values.len()
        } else {
            row.timestamps.len()
        } as u64;
        e.min_time_ns = e.min_time_ns.min(row.time_ns);
        e.max_time_ns = e.max_time_ns.max(row.time_ns);
        e.min_start_ns = e.min_start_ns.min(row.start_ns);
        e.max_duration_ns = e.max_duration_ns.max(row.duration_ns);
        e.times = times.len() as u64;
    }
    assert_eq!(want.len(), 6, "three services by two types");
    assert_eq!(entries(&r), want);
}

#[test]
fn a_directory_of_long_service_names_spans_blocks() {
    let tmp = tempfile::tempdir().unwrap();
    let model: Vec<Row> = (0..40)
        .map(|i| {
            let mut r = Row::at(i, vec![F::named("main")]);
            r.service = Some(format!("{i:03}{}", "s".repeat(40_000)));
            r
        })
        .collect();
    let meta = write_part(tmp.path(), 1, &model, 10, WriterOptions::default());
    let r = open(tmp.path(), &meta);
    let names: Vec<_> = entries(&r).into_iter().map(|e| e.service_name).collect();
    let want: Vec<Option<std::sync::Arc<str>>> = model
        .iter()
        .map(|r| r.service.as_deref().map(Into::into))
        .collect();
    assert_eq!(names, want);
    r.verify().unwrap();
}

#[test]
fn a_flush_is_cut_at_window_boundaries() {
    let mut a = Row::at(0, vec![F::named("a")]);
    a.time_ns = WINDOW_START + WINDOW_NS - 1;
    let mut b = a.clone();
    b.time_ns = WINDOW_START + WINDOW_NS;
    let mut c = a.clone();
    c.time_ns = WINDOW_START;
    let batches = batches(&[a, b.clone(), c], 2);
    let cols = columns(&batches);
    let refs = sorted_profile_rows(&cols, WINDOW_NS);
    let cuts = profile_cuts(&cols, &refs, WINDOW_NS);
    assert_eq!(
        cuts,
        vec![(WINDOW_START, 0..2), (WINDOW_START + WINDOW_NS, 2..3)]
    );
    assert_eq!(
        cols[refs[2].batch as usize].time_ns(refs[2].row as usize),
        b.time_ns
    );

    // The writer of the first window takes neither the row of the next nor
    // anything of a call that holds it.
    let tmp = tempfile::tempdir().unwrap();
    let mut w = ProfilePartWriter::create(
        tmp.path(),
        1,
        WINDOW_START,
        WINDOW_NS,
        WriterOptions::default(),
    )
    .unwrap();
    let err = w.write(&cols, &refs).unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err}");
    assert_eq!(w.samples(), 0);
    w.write(&cols, &refs[..2]).unwrap();
    assert_eq!(w.finish(0).unwrap().rows, 2);
}

#[test]
fn rows_out_of_order_are_refused_and_the_writer_stays_usable() {
    let tmp = tempfile::tempdir().unwrap();
    let model = [1, 2, 3].map(|k| Row::at(k, vec![F::named("f")]));
    let built = batches(&model, 10);
    let cols = columns(&built);
    let all = refs(3);
    let mut w = ProfilePartWriter::create(
        tmp.path(),
        1,
        WINDOW_START,
        WINDOW_NS,
        WriterOptions::default(),
    )
    .unwrap();
    // Within one call, and across calls.
    for bad in [[all[1], all[0]], [all[2], all[1]]] {
        let err = w.write(&cols, &bad).unwrap_err();
        assert!(err.to_string().contains("sorts after"), "{err}");
    }
    let missing = nwdb_segment::ProfileRowRef { batch: 0, row: 3 };
    assert!(w.write(&cols, &[missing]).is_err());
    let mut long = Row::at(4, Vec::new());
    long.service = Some("s".repeat(600_000));
    let long = batches(&[long], 1);
    let err = w.write(&columns(&long), &refs(1)).unwrap_err();
    assert!(err.to_string().contains("too long"), "{err}");
    assert_eq!(w.samples(), 0);
    w.write(&cols, &all[1..2]).unwrap();
    let err = w.write(&cols, &all[..1]).unwrap_err();
    assert!(err.to_string().contains("sorts after"), "{err}");
    // An equal key follows: there is no de-duplication.
    w.write(&cols, &all[1..]).unwrap();
    let meta = w.finish(0).unwrap();
    assert_eq!(meta.rows, 3);
    open(tmp.path(), &meta).verify().unwrap();
}

#[test]
fn a_writer_without_samples_leaves_nothing() {
    let tmp = tempfile::tempdir().unwrap();
    let w = ProfilePartWriter::create(
        tmp.path(),
        1,
        WINDOW_START,
        WINDOW_NS,
        WriterOptions::default(),
    )
    .unwrap();
    assert!(w.finish(0).is_err());
    assert_eq!(std::fs::read_dir(tmp.path()).unwrap().count(), 0);
}

#[test]
fn the_caps_cut_a_window_and_the_writer_refuses_to_pass_them() {
    // Stacks a a b c c d, one sample each.
    let model: Vec<Row> = ["a", "a", "b", "c", "c", "d"]
        .iter()
        .enumerate()
        .map(|(k, f)| Row::at(k as i64, vec![F::named(f)]))
        .collect();
    let batches = batches(&model, 4);
    let cols = columns(&batches);
    let refs = sorted_profile_rows(&cols, WINDOW_NS);
    let ranges = |samples, stacks| -> Vec<_> {
        profile_cuts_capped(&cols, &refs, WINDOW_NS, (samples, stacks, 100))
            .into_iter()
            .map(|(_, r)| r)
            .collect()
    };
    assert_eq!(ranges(100, 100), std::iter::once(0..6).collect::<Vec<_>>());
    assert_eq!(ranges(4, 100), [0..4, 4..6]);
    assert_eq!(ranges(100, 2), [0..3, 3..6]);

    let tmp = tempfile::tempdir().unwrap();
    let create = |id| {
        ProfilePartWriter::create(
            tmp.path(),
            id,
            WINDOW_START,
            WINDOW_NS,
            WriterOptions::default(),
        )
        .unwrap()
    };
    let mut w = create(1);
    w.set_caps(3, 100, 100);
    assert!(w.write(&cols, &refs[..4]).is_err());
    assert_eq!((w.samples(), w.is_full()), (0, false));
    w.write(&cols, &refs[..3]).unwrap();
    assert!(w.is_full());
    assert!(w.write(&cols, &refs[3..4]).is_err());

    let mut w = create(2);
    w.set_caps(100, 2, 100);
    assert!(w.write(&cols, &refs[..4]).is_err());
    assert_eq!(w.stacks(), 0);
    w.write(&cols, &refs[..3]).unwrap();
    assert!(w.is_full());
    assert!(w.write(&cols, &refs[3..4]).is_err());
    assert_eq!(w.finish(0).unwrap().traces, 2);
}

#[test]
fn samples_are_read_in_chunks_with_a_projection() {
    let tmp = tempfile::tempdir().unwrap();
    let pool = pool(7, 20, 10, 4);
    let model = rows(8, 1000, &pool);
    let meta = write_part(tmp.path(), 1, &model, 500, WriterOptions::default());
    let r = open(tmp.path(), &meta);
    let want: Vec<i64> = sorted(&model)[100..900].iter().map(|r| r.value).collect();
    let mut got = Vec::new();
    for chunk in r.sample_chunks(100..900, 64, Some(&["value", "stack"])) {
        let chunk = chunk.unwrap();
        assert!(chunk.iter().map(|b| b.num_rows()).sum::<usize>() <= 64);
        for b in chunk {
            assert_eq!(b.schema().field(0).name(), "value");
            assert_eq!(b.num_columns(), 2);
            got.extend_from_slice(
                b.column(0)
                    .as_primitive::<arrow_array::types::Int64Type>()
                    .values(),
            );
        }
    }
    assert_eq!(got, want);
    assert!(r.samples(999, 2, None).is_err());
    assert!(r.stacks(&[1, 0], None).is_err());
    assert!(r.frames(&[r.frame_count() as u32], None).is_err());
}

/// The sizes of the row groups of a table of part 1.
fn row_groups(root: &std::path::Path, file: &str) -> Vec<i64> {
    let file = std::fs::File::open(part_dir(root, 1).join(file)).unwrap();
    let builder = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
    let groups = builder.metadata().row_groups();
    groups.iter().map(|g| g.num_rows()).collect()
}

#[test]
fn a_shared_value_counts_once_and_each_own_value_counts() {
    let options = WriterOptions {
        row_group_bytes: 1 << 20,
        ..WriterOptions::default()
    };
    // Charged on every row, 60 KiB would close a group every 18 samples.
    let tmp = tempfile::tempdir().unwrap();
    let shared: Vec<Row> = (0..5000)
        .map(|k| {
            let mut r = Row::at(k, Vec::new());
            r.attrs = vec![7; 60_000];
            r.profile_attrs = vec![8; 60_000];
            r
        })
        .collect();
    write_part(tmp.path(), 1, &shared, 1000, options.clone());
    let groups = row_groups(tmp.path(), "samples.parquet");
    assert!(groups.len() <= 2, "{groups:?}");

    // Each sample its own 10 KiB of profile attributes: about 100 to 1 MiB.
    let tmp = tempfile::tempdir().unwrap();
    let own: Vec<Row> = (0..1000i64)
        .map(|k| {
            let mut r = Row::at(k, Vec::new());
            r.profile_attrs = vec![0; 10_240];
            r.profile_attrs[..8].copy_from_slice(&k.to_le_bytes());
            r
        })
        .collect();
    write_part(tmp.path(), 1, &own, 1000, options);
    let groups = row_groups(tmp.path(), "samples.parquet");
    assert!(
        groups.len() >= 9 && groups.iter().all(|&n| n <= 110),
        "{groups:?}"
    );
}

#[test]
fn the_label_columns_give_the_key_and_label_of_the_buffered_frame() {
    // An address alone, normalised, and a normalised address 0.
    let frames: Vec<F> = [0x40_0000, 0]
        .map(|address| F {
            mapping: "/usr/lib/a.so".to_string(),
            address,
            ..F::default()
        })
        .into();
    assert!(frames.iter().all(|f| f.get().address_is_normalised));
    let tmp = tempfile::tempdir().unwrap();
    let model = [Row::at(1, frames.clone())];
    let meta = write_part(tmp.path(), 1, &model, 1, WriterOptions::default());
    let r = open(tmp.path(), &meta);
    let batch = &r.frames(&[0, 1], Some(&PROFILE_LABEL_COLUMNS)).unwrap()[0];
    assert_eq!(batch.num_columns(), PROFILE_LABEL_COLUMNS.len());
    for (i, f) in frames.iter().enumerate() {
        let read = profile_frame_at(batch, i);
        assert_eq!(frame_key(&read), frame_key(&f.get()));
        assert_eq!(frame_label(&read), frame_label(&f.get()));
    }
}

#[test]
fn keys_that_differ_in_one_component_and_every_origin_column_are_kept() {
    let mut base = Row::at(10, vec![F::named("f")]);
    base.service = None;
    base.resource = Some(b"resource".to_vec());
    base.scope = Some(b"scope".to_vec());
    base.scope_name = Some("scope name".to_string());
    base.scope_version = Some("scope version".to_string());
    base.resource_url = Some("resource url".to_string());
    base.scope_url = Some("scope url".to_string());
    let edits: [fn(&mut Row); 10] = [
        |_| {},
        |r| r.service = Some(String::new()),
        |r| r.service = Some("\0".to_string()),
        |r| r.sample_type.push('x'),
        |r| r.sample_unit.push('x'),
        |r| r.period_type.push('x'),
        |r| r.period_unit.push('x'),
        |r| r.period += 1,
        |r| r.time_ns += 1,
        |r| r.time_ns -= 1,
    ];
    let model: Vec<Row> = edits
        .iter()
        .map(|edit| {
            let mut r = base.clone();
            edit(&mut r);
            r
        })
        .collect();
    let tmp = tempfile::tempdir().unwrap();
    let meta = write_part(tmp.path(), 1, &model, 3, WriterOptions::default());
    let r = open(tmp.path(), &meta);
    assert_eq!(read_back(&r), sorted(&model));
    // The three that differ only in time are one run.
    let all = entries(&r);
    assert_eq!(all.len(), 8);
    let mut names: Vec<_> = all.iter().map(|e| e.service_name.as_deref()).collect();
    names.dedup();
    assert_eq!(names, [None, Some(""), Some("\0")]);
    r.verify().unwrap();
}

#[test]
fn the_frame_cap_cuts_a_window_and_the_writer_refuses_to_pass_it() {
    // Frames of the stacks: a b, a b, c, b c, d e f.
    let model: Vec<Row> = ["ab", "ab", "c", "bc", "def"]
        .iter()
        .enumerate()
        .map(|(k, s)| {
            let frames = s.chars().map(|c| F::named(&c.to_string())).collect();
            Row::at(k as i64, frames)
        })
        .collect();
    let built = batches(&model, 2);
    let cols = columns(&built);
    let refs = sorted_profile_rows(&cols, WINDOW_NS);
    let ranges: Vec<_> = profile_cuts_capped(&cols, &refs, WINDOW_NS, (100, 100, 3))
        .into_iter()
        .map(|(_, r)| r)
        .collect();
    assert_eq!(ranges, [0..4, 4..5]);

    let tmp = tempfile::tempdir().unwrap();
    let mut w = ProfilePartWriter::create(
        tmp.path(),
        1,
        WINDOW_START,
        WINDOW_NS,
        WriterOptions::default(),
    )
    .unwrap();
    w.set_caps(100, 100, 2);
    let err = w.write(&cols, &refs[..3]).unwrap_err();
    assert!(err.to_string().contains("frames"), "{err}");
    assert_eq!((w.samples(), w.stacks(), w.frames()), (0, 0, 0));
    w.write(&cols, &refs[..2]).unwrap();
    assert!(w.is_full());
    assert!(w.write(&cols, &refs[2..3]).is_err());
    // A cap is only lowered.
    w.set_caps(u64::MAX, u64::MAX, u64::MAX);
    w.write(&cols, &refs[2..]).unwrap();
    assert_eq!(w.finish(0).unwrap().rows, 5);
}

#[test]
fn samples_with_long_lists_come_in_shorter_chunks_with_their_observations() {
    let model: Vec<Row> = (0..2000i64)
        .map(|k| {
            let mut r = Row::at(k, Vec::new());
            let list: Vec<i64> = (0..1000).collect();
            match k % 3 {
                0 => r.values = list,
                1 => r.timestamps = list[..999].to_vec(),
                _ => {
                    r.values = list.clone();
                    r.timestamps = list[..998].to_vec();
                }
            }
            r
        })
        .collect();
    let tmp = tempfile::tempdir().unwrap();
    let meta = write_part(tmp.path(), 1, &model, 100, WriterOptions::default());
    let r = open(tmp.path(), &meta);
    let columns = [
        profile_col::OBSERVATIONS,
        nwdb_core::col::VALUES,
        nwdb_core::col::TIMESTAMPS,
    ];
    for (chunk_rows, most) in [(100, 100), (u64::MAX, 1999)] {
        let mut got: Vec<i64> = Vec::new();
        let mut chunks = 0;
        for chunk in r.sample_chunks(0..2000, chunk_rows, Some(&columns[..])) {
            let chunk = chunk.unwrap();
            let rows: usize = chunk.iter().map(|b| b.num_rows()).sum();
            assert!(rows <= most, "{rows}");
            chunks += 1;
            for b in chunk {
                got.extend(b.column(0).as_primitive::<Int64Type>().values().iter());
            }
        }
        assert!(chunks >= 2);
        let want: Vec<i64> = (0..2000).map(|k| [1000, 999, 998][k % 3]).collect();
        assert_eq!(got, want);
    }
    assert!(
        r.sample_chunks(1999..2001, 10, None)
            .next()
            .unwrap()
            .is_err()
    );
    r.verify().unwrap();
}
