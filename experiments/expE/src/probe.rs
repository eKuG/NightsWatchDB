//! Which encodings the pinned writer can write for which physical type, by trying:
//! write 3000 values with the encoding forced, read them back, compare.

use arrow_array::{ArrayRef, Float32Array, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::Encoding;
use parquet::file::properties::WriterProperties;
use parquet::schema::types::ColumnPath;
use std::sync::Arc;

pub fn run() {
    std::panic::set_hook(Box::new(|_| {}));
    let n = 3000usize;
    let cols: Vec<(&str, ArrayRef)> = vec![
        ("INT32", Arc::new(Int32Array::from((0..n as i32).map(|i| i * 7 % 1000).collect::<Vec<_>>()))),
        ("INT64", Arc::new(Int64Array::from((0..n as i64).map(|i| i * 60_000_000_003).collect::<Vec<_>>()))),
        ("FLOAT", Arc::new(Float32Array::from((0..n).map(|i| i as f32 * 0.25).collect::<Vec<_>>()))),
        ("DOUBLE", Arc::new(Float64Array::from((0..n).map(|i| i as f64 * 0.25 + 1e-3).collect::<Vec<_>>()))),
        ("BYTE_ARRAY", Arc::new(StringArray::from((0..n).map(|i| format!("v{}", i % 97)).collect::<Vec<_>>()))),
    ];
    let encs = [
        Encoding::PLAIN,
        Encoding::RLE_DICTIONARY,
        Encoding::DELTA_BINARY_PACKED,
        Encoding::DELTA_LENGTH_BYTE_ARRAY,
        Encoding::DELTA_BYTE_ARRAY,
        Encoding::BYTE_STREAM_SPLIT,
        Encoding::ALP,
    ];
    for (ty, arr) in &cols {
        for e in encs {
            let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| try_one(arr, e)));
            let res = match r {
                Ok(Ok(())) => "writes and reads back".to_string(),
                Ok(Err(m)) => format!("NOT SUPPORTED: {m}"),
                Err(_) => "NOT SUPPORTED: panic".to_string(),
            };
            println!("{}", serde_json::json!({"type":"probe","physical":ty,"encoding":format!("{e}"),"result":res}));
        }
    }
}

fn try_one(arr: &ArrayRef, e: Encoding) -> Result<(), String> {
    let schema = Arc::new(Schema::new(vec![Field::new("c", arr.data_type().clone(), false)]));
    let mut b = WriterProperties::builder();
    let p = ColumnPath::from("c");
    b = if e == Encoding::RLE_DICTIONARY {
        b.set_column_dictionary_enabled(p, true)
    } else {
        b.set_column_dictionary_enabled(p.clone(), false).set_column_encoding(p, e)
    };
    let mut out = Vec::new();
    let batch = RecordBatch::try_new(schema.clone(), vec![arr.clone()]).unwrap();
    let mut w = ArrowWriter::try_new(&mut out, schema, Some(b.build())).map_err(|x| x.to_string())?;
    w.write(&batch).map_err(|x| x.to_string())?;
    let meta = w.close().map_err(|x| x.to_string())?;
    let used: Vec<Encoding> = meta.row_group(0).column(0).encodings().collect();
    if e != Encoding::PLAIN && !used.contains(&e) {
        return Err(format!("not used, file has {used:?}"));
    }
    let r = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(out)).map_err(|x| x.to_string())?;
    let mut rd = r.with_batch_size(10000).build().map_err(|x| x.to_string())?;
    let got = rd.next().unwrap().map_err(|x| x.to_string())?;
    if got.column(0).as_ref() != arr.as_ref() {
        return Err("read back differs".into());
    }
    let _ = DataType::Null;
    Ok(())
}
