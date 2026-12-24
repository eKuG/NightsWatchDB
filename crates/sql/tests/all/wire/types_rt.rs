//! Column and parameter types in text and binary format.

use super::client::*;
use super::fixtures::*;

const COLS: [&str; 15] = [
    "b", "i2", "i4", "i8", "f4", "f8", "t", "ts_ns", "ts_us", "ts_ms", "ts_s", "o", "ai8", "af8",
    "at",
];
const OIDS: [u32; 15] = [
    16, 21, 23, 20, 700, 701, 25, 1184, 1184, 1184, 1184, 26, 1016, 1022, 1009,
];

fn n(s: &str) -> Option<String> {
    Some(s.to_string())
}

/// Text format, as PostgreSQL prints the values: row by row, column by column.
fn expected_text() -> Vec<Vec<Option<String>>> {
    let r0 = [
        "t",
        "-32768",
        "-2147483648",
        "-9223372036854775808",
        "3.4028235e+38",
        "1.7976931348623157e+308",
        "h\u{e9}llo \u{2713} \u{1d11e}",
        "2023-11-14 22:13:20.123456+00",
        "2023-11-14 22:13:20.123456+00",
        "1969-12-31 23:59:59.999000+00",
        "2000-01-01 00:00:00.000000+00",
        "4294967295",
        "{-9223372036854775808,0,9223372036854775807}",
        "{1.5,2.2250738585072014e-308}",
        "{a,\"b c\",\"NULL\",\"x,y\",\"\\\"q\\\"\",\"\\\\\",\"\"}",
    ];
    let r1 = [
        "f",
        "32767",
        "2147483647",
        "9223372036854775807",
        "-3.4028235e+38",
        "-1.7976931348623157e+308",
        "",
        "1970-01-01 00:00:00.000000+00",
        "2000-01-01 00:00:00.000001+00",
        "2000-01-01 00:00:00.123000+00",
        "0001-01-01 00:00:00.000000+00",
        "0",
        "{}",
        "{}",
        "{}",
    ];
    let r3 = [
        None,
        Some("0"),
        Some("-1"),
        Some("1"),
        Some("NaN"),
        Some("-Infinity"),
        Some("line1\nline2 'q' \"dq\" \\"),
        Some("2262-04-11 23:47:16.854775+00"),
        Some("2000-01-01 00:00:00.000000+00"),
        Some("1970-01-01 00:00:00.000000+00"),
        Some("9999-12-31 23:59:59.000000+00"),
        Some("7"),
        Some("{1,NULL,3}"),
        Some("{NaN,Infinity,-Infinity}"),
        Some("{NULL,x}"),
    ];
    vec![
        r0.iter().map(|s| n(s)).collect(),
        r1.iter().map(|s| n(s)).collect(),
        vec![None; 15],
        r3.iter().map(|s| s.and_then(n)).collect(),
    ]
}

/// What `decode` makes of the binary cells: floats and arrays as Rust prints them, timestamps as the
/// raw microseconds since 2000-01-01.
fn expected_binary() -> Vec<Vec<Option<String>>> {
    let list = |v: &[Option<&str>]| {
        format!(
            "{:?}",
            v.iter().map(|s| s.map(str::to_string)).collect::<Vec<_>>()
        )
    };
    let r0 = vec![
        "t".to_string(),
        "-32768".into(),
        "-2147483648".into(),
        "-9223372036854775808".into(),
        "3.4028235e38".into(),
        "1.7976931348623157e308".into(),
        "h\u{e9}llo \u{2713} \u{1d11e}".into(),
        "753315200123456".into(),
        "753315200123456".into(),
        "-946684800001000".into(),
        "0".into(),
        "4294967295".into(),
        list(&[
            Some("-9223372036854775808"),
            Some("0"),
            Some("9223372036854775807"),
        ]),
        list(&[Some("1.5"), Some("2.2250738585072014e-308")]),
        list(&[
            Some("a"),
            Some("b c"),
            Some("NULL"),
            Some("x,y"),
            Some("\"q\""),
            Some("\\"),
            Some(""),
        ]),
    ];
    let r1 = vec![
        "f".to_string(),
        "32767".into(),
        "2147483647".into(),
        "9223372036854775807".into(),
        "-3.4028235e38".into(),
        "-1.7976931348623157e308".into(),
        "".into(),
        "-946684800000000".into(),
        "1".into(),
        "123000".into(),
        "-63082281600000000".into(),
        "0".into(),
        list(&[]),
        list(&[]),
        list(&[]),
    ];
    let r3 = vec![
        None,
        n("0"),
        n("-1"),
        n("1"),
        n("NaN"),
        n("-inf"),
        n("line1\nline2 'q' \"dq\" \\"),
        n("8276687236854775"),
        n("0"),
        n("-946684800000000"),
        n("252455615999000000"),
        n("7"),
        Some(list(&[Some("1"), None, Some("3")])),
        Some(list(&[Some("NaN"), Some("inf"), Some("-inf")])),
        Some(list(&[None, Some("x")])),
    ];
    vec![
        r0.into_iter().map(Some).collect(),
        r1.into_iter().map(Some).collect(),
        vec![None; 15],
        r3,
    ]
}

pub(crate) fn array_elements(oid: u32, mut b: &[u8]) -> Vec<Option<String>> {
    let int = |x: &mut &[u8]| {
        let v = i32::from_be_bytes(x[..4].try_into().unwrap());
        *x = &x[4..];
        v
    };
    let ndim = int(&mut b);
    let _flags = int(&mut b);
    let elem = int(&mut b) as u32;
    let expect = match oid {
        1016 => 20,
        1022 => 701,
        1009 => 25,
        other => panic!("array oid {other}"),
    };
    assert_eq!(elem, expect, "the element type of the array");
    if ndim == 0 {
        assert!(
            b.is_empty(),
            "an empty array has no dimension and no elements"
        );
        return vec![];
    }
    assert_eq!(ndim, 1);
    let len = int(&mut b);
    assert_eq!(int(&mut b), 1, "lower bound");
    let mut out = vec![];
    for _ in 0..len {
        let l = int(&mut b);
        if l < 0 {
            out.push(None);
        } else {
            out.push(Some(decode(expect, &b[..l as usize])));
            b = &b[l as usize..];
        }
    }
    assert!(b.is_empty());
    out
}

/// A binary cell as a string; panics when its length does not fit the declared type.
fn decode(oid: u32, b: &[u8]) -> String {
    match oid {
        16 => {
            assert_eq!(b.len(), 1);
            if b[0] == 1 { "t" } else { "f" }.to_string()
        }
        21 => i16::from_be_bytes(b.try_into().expect("int2 is 2 bytes")).to_string(),
        23 => i32::from_be_bytes(b.try_into().expect("int4 is 4 bytes")).to_string(),
        20 => i64::from_be_bytes(b.try_into().expect("int8 is 8 bytes")).to_string(),
        26 => u32::from_be_bytes(b.try_into().expect("oid is 4 bytes")).to_string(),
        700 => format!(
            "{:?}",
            f32::from_be_bytes(b.try_into().expect("float4 is 4 bytes"))
        ),
        701 => format!(
            "{:?}",
            f64::from_be_bytes(b.try_into().expect("float8 is 8 bytes"))
        ),
        25 => String::from_utf8(b.to_vec()).expect("text is UTF-8"),
        1184 => i64::from_be_bytes(b.try_into().expect("timestamptz is 8 bytes")).to_string(),
        1016 | 1022 | 1009 => format!("{:?}", array_elements(oid, b)),
        other => panic!("no decoder for oid {other}"),
    }
}

async fn fetch(c: &mut Client, result_formats: &[i16]) -> (Vec<Field>, Vec<Row>) {
    let sql = format!("select id, {} from types order by id", COLS.join(", "));
    c.send_all(&[
        parse("", &sql, &[]),
        bind("", "", &[], &[], result_formats),
        describe(b'P', ""),
        execute("", 0),
        sync(),
    ])
    .await;
    let r = c.until_ready().await;
    assert!(r.errors().is_empty(), "{:?}", r.errors());
    let rows = r.sets()[0].rows.clone();
    (r.fields(), rows)
}

#[tokio::test(flavor = "multi_thread")]
async fn every_type_in_text_format() {
    limited(60, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        let (fields, rows) = fetch(&mut c, &[]).await;
        assert_eq!(fields[0].oid, 23);
        for (i, f) in fields[1..].iter().enumerate() {
            assert_eq!(f.oid, OIDS[i], "declared type of {}", COLS[i]);
            assert_eq!(f.format, 0);
            assert_eq!(f.name, COLS[i]);
        }
        let want = expected_text();
        assert_eq!(rows.len(), 4);
        for (r, row) in rows.iter().enumerate() {
            for (i, cell) in row[1..].iter().enumerate() {
                assert_eq!(text(cell), want[r][i], "row {r}, column {}", COLS[i]);
            }
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn every_type_in_binary_format() {
    limited(60, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        let (fields, rows) = fetch(&mut c, &[1]).await;
        assert!(
            fields.iter().all(|f| f.format == 1),
            "Describe reports the formats of Bind"
        );
        let want = expected_binary();
        for (r, row) in rows.iter().enumerate() {
            for (i, cell) in row[1..].iter().enumerate() {
                // The oid the column was declared with decides how the bytes are read.
                let got = cell.as_ref().map(|b| decode(fields[i + 1].oid, b));
                assert_eq!(got, want[r][i], "row {r}, column {}", COLS[i]);
            }
        }
        // Declared sizes match what was written for the fixed-width types.
        let sizes: Vec<i16> = fields.iter().map(|f| f.size).collect();
        assert_eq!(sizes[..6], [4, 1, 2, 4, 8, 4]);
        // Text and binary per column.
        let mixed: Vec<i16> = (0..16).map(|i| (i % 2) as i16).collect();
        let (fields, rows) = fetch(&mut c, &mixed).await;
        assert_eq!(
            rows[0][1].as_deref(),
            Some(&[1u8][..]),
            "column 1 is binary"
        );
        assert_eq!(
            text(&rows[0][2]).as_deref(),
            Some("-32768"),
            "column 2 is text"
        );
        assert_eq!(fields.iter().map(|f| f.format).collect::<Vec<_>>(), mixed);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn empty_arrays_are_zero_dimensional_in_binary() {
    limited(30, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        c.send_all(&[
            parse("", "select ai8 from types where id = 1", &[]),
            bind("", "", &[], &[], &[1]),
            execute("", 0),
            sync(),
        ])
        .await;
        let r = c.until_ready().await;
        let row = row_of(&r.msgs.iter().find(|m| m.tag == b'D').unwrap().body);
        let mut want = 0i32.to_be_bytes().to_vec();
        want.extend(0i32.to_be_bytes());
        want.extend(20u32.to_be_bytes());
        assert_eq!(row[0], Some(want));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_null_type_is_text_with_null_values() {
    limited(30, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        for fmt in [0i16, 1] {
            c.send_all(&[
                parse("", "select null as n", &[]),
                bind("", "", &[], &[], &[fmt]),
                describe(b'P', ""),
                execute("", 0),
                sync(),
            ])
            .await;
            let r = c.until_ready().await;
            assert_eq!(r.fields()[0].oid, 25);
            assert_eq!(r.sets()[0].rows, vec![vec![None]]);
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn binary_for_a_type_the_wire_cannot_send_is_refused_at_bind() {
    limited(30, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        let sql = "select cast(1.5 as decimal(10, 2)) as d, 1 as one";
        // Text works: the value is sent as text, declared text.
        let r = c.ext(sql, &[]).await;
        assert_eq!(r.rows()[0][0].as_deref(), Some("1.50"));
        assert_eq!(r.fields()[0].oid, 25);
        // Binary for that column is an error at Bind, not wrong bytes later.
        for formats in [vec![1i16], vec![1, 1], vec![1, 0]] {
            c.send_all(&[
                parse("", sql, &[]),
                bind("", "", &[], &[], &formats),
                execute("", 0),
                sync(),
            ])
            .await;
            let r = c.until_ready().await;
            assert_eq!(r.tags(), "1EZ", "{formats:?}");
            assert_eq!(r.code().as_deref(), Some("0A000"));
        }
        // Binary for the columns that do have it, with text for the other.
        c.send_all(&[
            parse("", sql, &[]),
            bind("", "", &[], &[], &[0, 1]),
            execute("", 0),
            sync(),
        ])
        .await;
        assert!(c.until_ready().await.errors().is_empty());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn timestamps_beyond_the_range_of_the_wire_are_an_error() {
    limited(30, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        for fmt in [0i16, 1] {
            let one = |id: i32| {
                vec![
                    parse("", &format!("select ts from edge where id = {id}"), &[]),
                    bind("", "", &[], &[], &[fmt]),
                    execute("", 0),
                    sync(),
                ]
            };
            // The last and the first second the wire carries.
            for (id, text_form, micros) in [
                (0, "9999-12-31 23:59:59.000000+00", "252455615999000000"),
                (2, "0001-01-01 00:00:00.000000+00", "-63082281600000000"),
            ] {
                c.send_all(&one(id)).await;
                let r = c.until_ready().await;
                assert!(r.errors().is_empty(), "{:?}", r.errors());
                let cell = &r.sets()[0].rows[0][0];
                if fmt == 0 {
                    assert_eq!(text(cell).as_deref(), Some(text_form));
                } else {
                    assert_eq!(decode(1184, cell.as_ref().unwrap()), micros);
                }
            }
            // One second further out: an error, never a wrong value.
            for id in [1, 3] {
                c.send_all(&one(id)).await;
                let r = c.until_ready().await;
                assert_eq!(r.code().as_deref(), Some("22008"), "id {id}, format {fmt}");
                assert!(r.rows().is_empty());
            }
        }
        assert_eq!(c.col("select 1").await, ["1"]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn text_with_a_nul_byte_is_an_error() {
    limited(30, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        for fmt in [0i16, 1] {
            for (id, ok) in [(0, false), (1, true), (2, false), (3, true)] {
                c.send_all(&[
                    parse("", &format!("select t from edge where id = {id}"), &[]),
                    bind("", "", &[], &[], &[fmt]),
                    execute("", 0),
                    sync(),
                ])
                .await;
                let r = c.until_ready().await;
                if ok {
                    assert!(r.errors().is_empty(), "{:?}", r.errors());
                } else {
                    assert_eq!(r.code().as_deref(), Some("22021"), "id {id}");
                    assert!(r.rows().is_empty());
                }
            }
        }
        // Simple protocol: the error ends the text, the connection lives.
        let r = c.simple("select t from edge where id = 0; select 2").await;
        assert_eq!(r.code().as_deref(), Some("22021"));
        assert_eq!(c.col("select 3").await, ["3"]);
    })
    .await;
}

fn bin_array(elem_oid: u32, elems: &[Option<Vec<u8>>]) -> Vec<u8> {
    let mut b = vec![];
    if elems.is_empty() {
        b.extend(0i32.to_be_bytes());
        b.extend(0i32.to_be_bytes());
        b.extend(elem_oid.to_be_bytes());
        return b;
    }
    b.extend(1i32.to_be_bytes());
    b.extend(i32::from(elems.iter().any(Option::is_none)).to_be_bytes());
    b.extend(elem_oid.to_be_bytes());
    b.extend((elems.len() as i32).to_be_bytes());
    b.extend(1i32.to_be_bytes());
    for e in elems {
        match e {
            None => b.extend((-1i32).to_be_bytes()),
            Some(v) => {
                b.extend((v.len() as i32).to_be_bytes());
                b.extend(v);
            }
        }
    }
    b
}

/// `select $1` with a parameter of the declared type, sent in `pfmt`, read back in `rfmt`.
async fn echo(c: &mut Client, oid: u32, value: Option<&[u8]>, pfmt: i16, rfmt: i16) -> Reply {
    c.send_all(&[
        parse("", "select $1 as v", &[oid]),
        bind("", "", &[pfmt], &[value], &[rfmt]),
        describe(b'P', ""),
        execute("", 0),
        sync(),
    ])
    .await;
    c.until_ready().await
}

#[tokio::test(flavor = "multi_thread")]
async fn binary_parameters_of_every_type_round_trip() {
    limited(60, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        let ts = 753_315_200_123_456i64;
        // (declared oid, bytes, the text result, the binary result decoded)
        let cases: Vec<(u32, Vec<u8>, &str, String)> = vec![
            (16, vec![1], "t", "t".into()),
            (16, vec![0], "f", "f".into()),
            (21, (-5i16).to_be_bytes().to_vec(), "-5", "-5".into()),
            (
                23,
                i32::MIN.to_be_bytes().to_vec(),
                "-2147483648",
                "-2147483648".into(),
            ),
            (
                20,
                i64::MIN.to_be_bytes().to_vec(),
                "-9223372036854775808",
                "-9223372036854775808".into(),
            ),
            (
                26,
                u32::MAX.to_be_bytes().to_vec(),
                "4294967295",
                "4294967295".into(),
            ),
            (700, 0.1f32.to_be_bytes().to_vec(), "0.1", "0.1".into()),
            (
                700,
                f32::MAX.to_be_bytes().to_vec(),
                "3.4028235e+38",
                "3.4028235e38".into(),
            ),
            (
                701,
                f64::MAX.to_be_bytes().to_vec(),
                "1.7976931348623157e+308",
                "1.7976931348623157e308".into(),
            ),
            (701, f64::NAN.to_be_bytes().to_vec(), "NaN", "NaN".into()),
            (
                701,
                f64::NEG_INFINITY.to_be_bytes().to_vec(),
                "-Infinity",
                "-inf".into(),
            ),
            (
                25,
                "h\u{e9}llo".as_bytes().to_vec(),
                "h\u{e9}llo",
                "h\u{e9}llo".into(),
            ),
            (
                1043,
                "varchar".as_bytes().to_vec(),
                "varchar",
                "varchar".into(),
            ),
            (
                1184,
                ts.to_be_bytes().to_vec(),
                "2023-11-14 22:13:20.123456+00",
                ts.to_string(),
            ),
            (
                1184,
                0i64.to_be_bytes().to_vec(),
                "2000-01-01 00:00:00.000000+00",
                "0".into(),
            ),
            (
                1184,
                1i64.to_be_bytes().to_vec(),
                "2000-01-01 00:00:00.000001+00",
                "1".into(),
            ),
            (
                1184,
                (-1i64).to_be_bytes().to_vec(),
                "1999-12-31 23:59:59.999999+00",
                "-1".into(),
            ),
            (
                1016,
                bin_array(
                    20,
                    &[
                        Some(i64::MIN.to_be_bytes().to_vec()),
                        None,
                        Some(7i64.to_be_bytes().to_vec()),
                    ],
                ),
                "{-9223372036854775808,NULL,7}",
                format!(
                    "{:?}",
                    vec![
                        Some("-9223372036854775808".to_string()),
                        None,
                        Some("7".to_string())
                    ]
                ),
            ),
            (1016, bin_array(20, &[]), "{}", "[]".into()),
            (
                1022,
                bin_array(
                    701,
                    &[
                        Some(1.5f64.to_be_bytes().to_vec()),
                        Some(f64::INFINITY.to_be_bytes().to_vec()),
                    ],
                ),
                "{1.5,Infinity}",
                format!(
                    "{:?}",
                    vec![Some("1.5".to_string()), Some("inf".to_string())]
                ),
            ),
            (
                1009,
                bin_array(
                    25,
                    &[
                        Some(b"a b".to_vec()),
                        Some(b"NULL".to_vec()),
                        None,
                        Some(b"".to_vec()),
                    ],
                ),
                "{\"a b\",\"NULL\",NULL,\"\"}",
                format!(
                    "{:?}",
                    vec![
                        Some("a b".to_string()),
                        Some("NULL".to_string()),
                        None,
                        Some("".to_string())
                    ]
                ),
            ),
        ];
        for (oid, bytes, want_text, want_bin) in &cases {
            let r = echo(&mut c, *oid, Some(bytes), 1, 0).await;
            assert!(r.errors().is_empty(), "oid {oid}: {:?}", r.errors());
            assert_eq!(
                text(&r.sets()[0].rows[0][0]).as_deref(),
                Some(*want_text),
                "oid {oid} binary in, text out"
            );
            let r = echo(&mut c, *oid, Some(bytes), 1, 1).await;
            assert!(r.errors().is_empty(), "oid {oid}: {:?}", r.errors());
            let f = &r.fields()[0];
            assert_eq!(
                decode(f.oid, r.sets()[0].rows[0][0].as_ref().unwrap()),
                *want_bin,
                "oid {oid} binary in, binary out"
            );
            // The same value as text goes in as that text.
            let r = echo(&mut c, *oid, Some(want_text.as_bytes()), 0, 0).await;
            assert!(r.errors().is_empty(), "oid {oid} text in: {:?}", r.errors());
            assert_eq!(
                text(&r.sets()[0].rows[0][0]).as_deref(),
                Some(*want_text),
                "oid {oid} text in"
            );
        }
        // NULL in both formats.
        for pfmt in [0i16, 1] {
            let r = echo(&mut c, 23, None, pfmt, 1).await;
            assert_eq!(r.sets()[0].rows[0][0], None);
        }
        // Per-parameter formats, and the type the planner inferred when none was declared.
        let one = 1i32.to_be_bytes();
        c.send_all(&[
            parse(
                "",
                "select kind, service_name from spans where kind = $1 and service_name = $2",
                &[],
            ),
            bind("", "", &[1, 0], &[Some(&one[..]), Some(&b"svc"[..])], &[]),
            execute("", 0),
            sync(),
        ])
        .await;
        let r = c.until_ready().await;
        assert!(r.errors().is_empty(), "{:?}", r.errors());
        assert_eq!(r.rows().len(), 1);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn bad_parameters_are_refused_at_bind() {
    limited(30, async {
        let srv = start().await;
        let mut c = Client::connect(srv.addr).await;
        // The wrong number of bytes for the declared type.
        let r = echo(&mut c, 23, Some(&[1, 2, 3]), 1, 0).await;
        assert_eq!(r.code().as_deref(), Some("22P03"));
        let r = echo(&mut c, 16, Some(&[1, 2]), 1, 0).await;
        assert_eq!(r.code().as_deref(), Some("22P03"));
        // An array whose element count cannot fit in what was sent.
        let mut huge = bin_array(20, &[Some(1i64.to_be_bytes().to_vec())]);
        huge[12..16].copy_from_slice(&i32::MAX.to_be_bytes());
        let r = echo(&mut c, 1016, Some(&huge), 1, 0).await;
        assert_eq!(r.code().as_deref(), Some("22P03"));
        // Another element type than the declared one.
        let r = echo(&mut c, 1016, Some(&bin_array(701, &[])), 1, 0).await;
        assert_eq!(r.code().as_deref(), Some("22P03"));
        // Text that is not UTF-8, or holds a NUL.
        for bad in [&[0xff, 0xfe][..], b"a\0b"] {
            for pfmt in [0i16, 1] {
                let r = echo(&mut c, 25, Some(bad), pfmt, 0).await;
                assert_eq!(r.code().as_deref(), Some("22021"), "{bad:?} format {pfmt}");
            }
        }
        // Binary for a type the wire does not know; as text it passes.
        let r = echo(&mut c, 1700, Some(&[0, 1, 0, 0, 0, 0, 0, 0]), 1, 0).await;
        assert_eq!(r.code().as_deref(), Some("0A000"));
        let r = echo(&mut c, 1700, Some(b"1.5"), 0, 0).await;
        assert_eq!(text(&r.sets()[0].rows[0][0]).as_deref(), Some("1.5"));
        // A value the declared type cannot hold as text.
        let r = echo(&mut c, 23, Some(b"not a number"), 0, 0).await;
        assert!(r.code().is_some());
        assert_eq!(c.col("select 1").await, ["1"]);
    })
    .await;
}
