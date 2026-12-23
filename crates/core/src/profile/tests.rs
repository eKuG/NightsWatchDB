use super::*;
use crate::{Table, table_of};

fn encoded(f: &Frame<'_>) -> Vec<u8> {
    let mut out = Vec::new();
    f.encode(&mut out);
    out
}

fn named(name: &str) -> Vec<u8> {
    encoded(&Frame {
        function_name: name,
        ..Frame::default()
    })
}

fn record() -> ProfileRecord<'static> {
    ProfileRecord {
        profile_id: Some([9; 16]),
        profile_start_ns: 5,
        duration_ns: 10,
        sample_type: "cpu",
        sample_unit: "nanoseconds",
        period_type: "cpu",
        period_unit: "nanoseconds",
        period: 100,
        attrs: b"a",
        dropped_attributes_count: 2,
    }
}

/// Appends one row on a stack of these functions.
fn push(b: &mut ProfileBatchBuilder, stack: &[&str], time_ns: i64, link: Link) {
    let frames: Vec<FrameKey> = stack
        .iter()
        .map(|n| b.intern_frame(&named(n)).unwrap().0)
        .collect();
    let mut bytes = Vec::new();
    record().encode(&mut bytes);
    let row = ProfileRow {
        origin: b.intern_origin(&Origin {
            service_name: Some("svc"),
            ..Origin::default()
        }),
        profile: b.intern_profile(&bytes).unwrap(),
        attrs: b.intern_attrs(b"sample"),
        link: b.intern_link(link),
        stack: b.intern_stack(&frames),
        time_ns,
        value: 7,
        values: &[3, 4],
        timestamps: &[time_ns - 1, time_ns - 2],
    };
    b.append(&row);
}

fn linked() -> Link {
    Link {
        trace_id: Some(TraceId([1; 16])),
        span_id: None,
    }
}

#[test]
fn rows_read_back_and_shared_values_are_stored_once() {
    let mut b = ProfileBatchBuilder::new(BatchLimits::DEFAULT);
    push(&mut b, &["leaf", "root"], 100, linked());
    push(&mut b, &["root"], 101, Link::default());
    push(&mut b, &["leaf", "root"], 102, linked());
    push(&mut b, &[], 103, Link::default());
    let batch = b.finish();
    assert_eq!(table_of(&batch).unwrap(), Table::Profiles);
    let c = ProfileColumns::try_new(&batch).unwrap();
    assert_eq!((c.len(), c.stack_count(), c.frame_count()), (4, 3, 2));
    assert_eq!((c.profile_count(), c.attrs_count()), (1, 1));
    assert_eq!(c.profile(c.profile_key(0)), record());
    assert_eq!(c.attrs(c.attrs_key(3)), b"sample");
    assert_eq!(c.origin(1).service_name, Some("svc"));
    assert_eq!(c.link(0), Some(linked()));
    assert_eq!(c.link(1), None);
    assert_eq!((c.time_ns(2), c.value(2)), (102, 7));
    assert_eq!(c.values(2), [3, 4]);
    assert_eq!(c.timestamps(2), [101, 100]);
    assert_eq!(c.stack_key(0), c.stack_key(2));
    let names: Vec<_> = c
        .stack_frames(c.stack_key(0))
        .iter()
        .map(|&k| c.frame(k as usize).function_name)
        .collect();
    assert_eq!(names, ["leaf", "root"]);
    let ids = ["leaf", "root"].map(|n| frame_id(&Frame::decode(&named(n)).unwrap()));
    assert_eq!(c.stack_id(c.stack_key(0)), stack_id(&ids));
    assert_eq!(c.stack_id(c.stack_key(3)), stack_id(&[]));
    assert!(c.stack_frames(c.stack_key(3)).is_empty());

    // A slice reads its own rows.
    let slice = batch.slice(1, 2);
    let c = ProfileColumns::try_new(&slice).unwrap();
    assert_eq!((c.len(), c.time_ns(0), c.values(1)), (2, 101, &[3, 4][..]));
    assert_eq!(c.stack_frames(c.stack_key(1)).len(), 2);
}

#[test]
fn a_frame_is_one_by_its_identity_and_the_first_bytes_are_kept() {
    let mut b = ProfileBatchBuilder::new(BatchLimits::DEFAULT);
    let at = |raw_address| {
        encoded(&Frame {
            raw_address,
            ..Frame::default()
        })
    };
    let (first, _) = b.intern_frame(&at(1)).unwrap();
    let (second, _) = b.intern_frame(&at(2)).unwrap();
    assert_eq!(first, second);
    assert!(b.intern_frame(b"junk").is_err());
    assert!(b.intern_profile(b"junk").is_err());
    let batch = b.finish();
    let c = ProfileColumns::try_new(&batch).unwrap();
    assert_eq!(c.frame_count(), 1);
    assert_eq!(c.frame(0).raw_address, 1);
}

#[test]
fn bytes_are_counted_once_per_batch_and_add_up_across_a_cut() {
    let limits = BatchLimits {
        max_rows: 2,
        max_bytes: usize::MAX,
    };
    let mut b = ProfileBatchBuilder::new(limits);
    push(&mut b, &["a"], 1, linked());
    let one = b.value_bytes();
    push(&mut b, &["a"], 2, linked());
    assert_eq!(b.value_bytes() - one, ProfileBatchBuilder::row_bytes(2, 2));
    assert!(b.is_full());
    let first = b.value_bytes();
    let frame = b.intern_frame(&named("a")).unwrap().0;
    let stack = b.intern_stack(&[frame]);
    b.finish();
    assert!(!b.is_current_frame(frame));
    assert!(!b.is_current_stack(stack));
    assert_eq!((b.value_bytes(), b.bytes_written()), (0, first));
    push(&mut b, &["a"], 3, linked());
    assert_eq!(b.bytes_written(), first + one);
    assert!(!b.is_full());

    let mut b = ProfileBatchBuilder::new(BatchLimits {
        max_rows: 100,
        max_bytes: 1,
    });
    assert!(!b.is_full());
    b.intern_attrs(b"x");
    assert!(b.is_full());
}

#[test]
#[should_panic(expected = "a key from a batch that was already finished")]
fn a_key_from_a_finished_batch_is_not_accepted() {
    let mut b = ProfileBatchBuilder::new(BatchLimits::DEFAULT);
    let frame = b.intern_frame(&named("a")).unwrap().0;
    b.finish();
    b.intern_stack(&[frame]);
}

#[test]
fn profile_records_round_trip_and_bad_bytes_are_errors() {
    for r in [record(), ProfileRecord::default()] {
        let mut bytes = Vec::new();
        r.encode(&mut bytes);
        assert_eq!(ProfileRecord::decode(&bytes).unwrap(), r);
        for end in 0..bytes.len() {
            assert!(ProfileRecord::decode(&bytes[..end]).is_err());
        }
        bytes.push(0);
        assert!(ProfileRecord::decode(&bytes).is_err());
    }
}

fn every_field() -> Frame<'static> {
    Frame {
        function_name: "f",
        system_name: "_Zf",
        file_name: "f.c",
        start_line: 3,
        line: 4,
        column: 5,
        inlined: true,
        mapping_file_name: "/bin/app",
        mapping_attrs: b"m",
        address_is_normalised: true,
        address: 6,
        location_attrs: b"l",
        raw_address: 7,
        memory_start: 8,
        memory_limit: 9,
        file_offset: 10,
    }
}

#[test]
fn a_frame_comes_back_whole_and_shared_text_is_stored_once() {
    let mut b = ProfileBatchBuilder::new(BatchLimits::DEFAULT);
    let long = "/usr/lib/".repeat(100);
    let at = |address| Frame {
        mapping_file_name: &long,
        address,
        ..every_field()
    };
    let (first, _) = b.intern_frame(&encoded(&at(1))).unwrap();
    let one = b.value_bytes();
    assert!(one > long.len());
    let keys: Vec<FrameKey> = (2..=1000)
        .map(|n| b.intern_frame(&encoded(&at(n))).unwrap().0)
        .chain([first])
        .collect();
    assert_eq!(
        b.value_bytes() - one,
        999 * (FRAME_ENTRY_BYTES + OFFSET_BYTES)
    );
    b.intern_stack(&keys);
    let batch = b.finish();
    let c = ProfileColumns::try_new(&batch).unwrap();
    assert_eq!(c.frame_count(), 1000);
    assert_eq!(c.frame(0), at(1));
    assert_eq!(c.frame(999), at(1000));
}

/// The batch with its frame entries and stack members replaced.
fn with_frames(batch: &RecordBatch, entries: &[Vec<u8>], members: Vec<i32>) -> RecordBatch {
    let entries = entries.iter().map(|e| Some(e.as_slice()));
    let frames: ArrayRef = Arc::new(entries.collect::<LargeBinaryArray>());
    let lengths = [members.len()];
    let members = DictionaryArray::new(Int32Array::from(members), frames);
    let item = Arc::new(Field::new("item", members.data_type().clone(), false));
    let list = ListArray::new(
        item,
        OffsetBuffer::from_lengths(lengths),
        Arc::new(members),
        None,
    );
    let ids = FixedSizeBinaryArray::try_new(16, vec![0u8; 16].into(), None).unwrap();
    let stacks = StructArray::new(stack_fields(), vec![Arc::new(ids), Arc::new(list)], None);
    let mut columns = batch.columns().to_vec();
    columns[10] = Arc::new(DictionaryArray::new(
        Int32Array::from(vec![0]),
        Arc::new(stacks),
    ));
    RecordBatch::try_new(batch.schema(), columns).unwrap()
}

#[test]
fn entries_that_do_not_fit_together_are_refused() {
    let mut b = ProfileBatchBuilder::new(BatchLimits::DEFAULT);
    let (key, _) = b.intern_frame(&encoded(&every_field())).unwrap();
    push(&mut b, &[], 1, Link::default());
    let batch = b.finish();
    assert_eq!(key.key, 0);
    // One frame, then its mapping, function and attribute texts.
    let stacks: &DictionaryArray<Int32Type> = batch.column(10).as_any().downcast_ref().unwrap();
    let values: &StructArray = stacks.values().as_any().downcast_ref().unwrap();
    let lists: &ListArray = values.column(1).as_any().downcast_ref().unwrap();
    let members: &DictionaryArray<Int32Type> = lists.values().as_any().downcast_ref().unwrap();
    let frames: &LargeBinaryArray = members.values().as_any().downcast_ref().unwrap();
    let good: Vec<Vec<u8>> = frames.iter().map(|e| e.unwrap().to_vec()).collect();
    assert_eq!(good.len(), 4);
    let refused = |entries: &[Vec<u8>], members: Vec<i32>| {
        let batch = with_frames(&batch, entries, members);
        ProfileColumns::try_new(&batch).is_err()
    };
    assert!(!refused(&good, vec![0]));
    // A stack naming a text.
    assert!(refused(&good, vec![1]));
    assert!(refused(&good, vec![3]));
    // A key past the values cannot be made: Arrow refuses it first.
    // A reference outside the texts, or to a text of another kind.
    for (at, number) in [(2, 3u32), (2, u32::MAX), (2, 1), (6, 0), (10, 0)] {
        let mut bad = good.clone();
        bad[0][at..at + 4].copy_from_slice(&number.to_le_bytes());
        assert!(refused(&bad, vec![0]), "{at} {number}");
    }
    // Every entry cut short, or with a byte more.
    for i in 0..good.len() {
        for end in 0..good[i].len() {
            let mut bad = good.clone();
            bad[i].truncate(end);
            assert!(refused(&bad, vec![0]), "entry {i} cut to {end}");
        }
        let mut bad = good.clone();
        bad[i].push(0);
        assert!(refused(&bad, vec![0]), "entry {i}");
    }
    // A frame after the texts.
    let mut bad = good.clone();
    bad.push(good[0].clone());
    assert!(refused(&bad, vec![0]));
}

/// Pins name, type and nullability of every column, in order.
#[test]
fn profile_columns_are_golden() {
    let got: Vec<String> = profile_schema()
        .fields()
        .iter()
        .map(|f| {
            let null = if f.is_nullable() { "null" } else { "required" };
            format!("{}:{}:{null}", f.name(), f.data_type())
        })
        .collect();
    let stack = dict_of(DataType::Struct(stack_fields()));
    let want = [
        "service_name:Dictionary(Int32, Utf8):null".to_string(),
        "scope_name:Dictionary(Int32, Utf8):null".to_string(),
        "scope_version:Dictionary(Int32, Utf8):null".to_string(),
        "resource_schema_url:Dictionary(Int32, Utf8):null".to_string(),
        "scope_schema_url:Dictionary(Int32, Utf8):null".to_string(),
        "resource:Dictionary(Int32, LargeBinary):null".to_string(),
        "scope:Dictionary(Int32, LargeBinary):null".to_string(),
        "profile:Dictionary(Int32, LargeBinary):required".to_string(),
        "attrs:Dictionary(Int32, LargeBinary):required".to_string(),
        "link:Dictionary(Int32, LargeBinary):null".to_string(),
        format!("stack:{stack}:required"),
        "time_ns:Int64:required".to_string(),
        "value:Int64:required".to_string(),
        format!("values:{}:required", list_of(DataType::Int64)),
        format!("timestamps:{}:required", list_of(DataType::Int64)),
    ];
    assert_eq!(got, want);
}

#[test]
fn a_batch_with_another_stack_type_is_refused() {
    let mut b = ProfileBatchBuilder::new(BatchLimits::DEFAULT);
    push(&mut b, &["a"], 1, Link::default());
    let batch = b.finish();
    // The stack column replaced by the attrs column: a dictionary of bytes.
    let mut fields = profile_schema().fields().to_vec();
    let mut columns = batch.columns().to_vec();
    fields[10] = Arc::new(Field::new(col::STACK, fields[8].data_type().clone(), false));
    columns[10] = columns[8].clone();
    let other = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    let message = |e: Error| e.to_string();
    assert!(message(ProfileColumns::try_new(&other).err().unwrap()).contains("`stack` has type"));
    assert!(matches!(table_of(&other), Err(Error::InvalidArgument(_))));
    assert!(ProfileColumns::try_new(&batch.project(&[0, 1]).unwrap()).is_err());
}

#[test]
fn a_null_attribute_set_frame_or_stack_is_refused() {
    let mut b = ProfileBatchBuilder::new(BatchLimits::DEFAULT);
    push(&mut b, &["a"], 1, Link::default());
    let batch = b.finish();
    let refused = |column: usize, array: ArrayRef| {
        let mut columns = batch.columns().to_vec();
        columns[column] = array;
        let batch = RecordBatch::try_new(batch.schema(), columns).unwrap();
        let error = ProfileColumns::try_new(&batch).err().unwrap().to_string();
        assert!(error.contains("a null attribute set"), "{error}");
    };
    let keys = || Int32Array::from(vec![0]);
    let nothing: ArrayRef = Arc::new(LargeBinaryArray::from(vec![None::<&[u8]>]));
    refused(8, Arc::new(DictionaryArray::new(keys(), nothing.clone())));

    let stack: &DictionaryArray<Int32Type> = batch.column(10).as_any().downcast_ref().unwrap();
    let values: &StructArray = stack.values().as_any().downcast_ref().unwrap();
    let nulls = arrow_buffer::NullBuffer::new_null(1);
    let null_stack = StructArray::new(stack_fields(), values.columns().to_vec(), Some(nulls));
    refused(
        10,
        Arc::new(DictionaryArray::new(keys(), Arc::new(null_stack))),
    );

    // A null frame cannot even be put into the list: its items are not
    // nullable, which the schema check holds a batch to.
    let members = DictionaryArray::new(keys(), nothing);
    let item = Arc::new(Field::new("item", members.data_type().clone(), false));
    let list = ListArray::try_new(
        item,
        OffsetBuffer::from_lengths([1]),
        Arc::new(members),
        None,
    );
    assert!(list.is_err());
}
