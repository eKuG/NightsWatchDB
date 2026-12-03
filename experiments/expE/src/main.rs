//! Storage measurement for metric points: see README.md.
//!
//!   expe probe                      which encodings the pinned writer can write, by type
//!   expe refs FILE NAME             raw and zstd references of a request stream
//!   expe layouts FILE NAME PLAN     facts, then the layouts (PLAN = variants | final CFG)
//!
//! Throwaway code: errors are panics.

mod data;
mod layouts;
mod probe;
mod props;

use std::io::{BufReader, Read, Write};

fn main() {
    let a: Vec<String> = std::env::args().collect();
    match a.get(1).map(|s| s.as_str()) {
        Some("probe") => probe::run(),
        Some("refs") => refs(&a[2], &a[3]),
        Some("layouts") => layouts::run(&a[2], &a[3], &a[4], a.get(5).map(|s| s.as_str())),
        _ => panic!("usage: expe probe | refs FILE NAME | layouts FILE NAME PLAN [CFG]"),
    }
}

struct Count(u64);
impl Write for Count {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0 += b.len() as u64;
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Raw bytes, zstd 3 and 19 of the whole stream, zstd 3 per request.
fn refs(path: &str, name: &str) {
    let mut f = BufReader::with_capacity(1 << 20, std::fs::File::open(path).unwrap());
    let mut z3 = zstd::stream::Encoder::new(Count(0), 3).unwrap();
    let mut z19 = zstd::stream::Encoder::new(Count(0), 19).unwrap();
    let (mut raw, mut per, mut n) = (0u64, 0u64, 0u64);
    let (mut t3, mut t19, mut tp) = (0f64, 0f64, 0f64);
    let mut buf = Vec::new();
    loop {
        let mut l = [0u8; 4];
        if f.read_exact(&mut l).is_err() {
            break;
        }
        buf.resize(u32::from_be_bytes(l) as usize, 0);
        f.read_exact(&mut buf).unwrap();
        raw += buf.len() as u64;
        n += 1;
        let t = std::time::Instant::now();
        z3.write_all(&buf).unwrap();
        t3 += t.elapsed().as_secs_f64();
        let t = std::time::Instant::now();
        z19.write_all(&buf).unwrap();
        t19 += t.elapsed().as_secs_f64();
        let t = std::time::Instant::now();
        per += zstd::bulk::compress(&buf, 3).unwrap().len() as u64;
        tp += t.elapsed().as_secs_f64();
    }
    let s3 = z3.finish().unwrap().0;
    let s19 = z19.finish().unwrap().0;
    println!(
        "{}",
        serde_json::json!({"type":"refs","dataset":name,"requests":n,"raw":raw,"zstd3_stream":s3,
            "zstd19_stream":s19,"zstd3_per_request":per,"secs":{"z3":t3,"z19":t19,"per":tp}})
    );
}
