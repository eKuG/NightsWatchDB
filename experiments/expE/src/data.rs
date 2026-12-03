//! Loads a request stream into series (sorted as in the design) and columnar points.

use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{any_value, KeyValue};
use opentelemetry_proto::tonic::metrics::v1::{metric::Data as MD, number_data_point::Value};
use prost::Message;
use std::collections::HashMap;
use std::io::{BufReader, Read};

pub const TARGET: &str = "system.cpu.time";
pub const HOST: &str = "host-0025";

pub struct SeriesMeta {
    pub name: String,
    pub unit: String,
    pub desc: String,
    pub metadata: Option<Vec<u8>>,
    pub kind: u8,
    pub temp: u8,
    pub mono: bool,
    pub id: [u8; 16],
    pub resource: Vec<u8>,
    pub service: Option<String>,
    pub res_url: String,
    pub scope: Vec<u8>,
    pub scope_name: String,
    pub scope_ver: String,
    pub scope_url: String,
    pub attrs: Vec<u8>,
    /// Digest of resource and scope (for the host-adjacent ordering).
    pub rs: [u8; 16],
}

#[derive(Default, Clone, PartialEq)]
pub struct Hist {
    pub count: u64,
    pub sum: Option<f64>,
    pub min: Option<f64>,
    pub max: Option<f64>,
    pub bounds: Option<Vec<f64>>,
    pub buckets: Option<Vec<u64>>,
    pub scale: Option<i32>,
    pub zc: Option<u64>,
    pub zt: Option<f64>,
    pub po: Option<i32>,
    pub no: Option<i32>,
    pub pos: Option<Vec<u64>>,
    pub neg: Option<Vec<u64>>,
    pub ex: Option<Vec<u8>>,
}

/// vk: 0 int number, 1 double number, 2 histogram, 3 exponential histogram.
/// `val`: the value bits of a number, or the index in `hist`.
pub struct Data {
    pub series: Vec<SeriesMeta>,
    pub off: Vec<usize>,
    pub time: Vec<i64>,
    pub start: Vec<i64>,
    pub flags: Vec<u32>,
    pub vk: Vec<u8>,
    pub val: Vec<u64>,
    pub hist: Vec<Hist>,
    pub checksum: u64,
    pub requests: u64,
    pub wire_bytes: u64,
    pub exemplars: u64,
    pub sel_all: Vec<bool>,
    pub sel_host: Vec<bool>,
}

#[derive(Default, Clone)]
pub struct RowF {
    pub int: Option<i64>,
    pub dbl: Option<f64>,
    pub h: Hist,
}

pub fn mix(h: u64, x: u64) -> u64 {
    let mut z = (h ^ x).wrapping_add(0x9E3779B97F4A7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D049BB133111EB);
    z ^ (z >> 31)
}
fn mo<T>(h: u64, v: Option<T>, f: impl Fn(T) -> u64) -> u64 {
    match v {
        None => mix(h, 0x1111),
        Some(x) => mix(mix(h, 0x2222), f(x)),
    }
}
fn mlist<T: Copy>(h: u64, v: &Option<Vec<T>>, f: impl Fn(T) -> u64) -> u64 {
    match v {
        None => mix(h, 0x3333),
        Some(v) => {
            let mut h = mix(mix(h, 0x4444), v.len() as u64);
            for &x in v {
                h = mix(h, f(x));
            }
            h
        }
    }
}

/// Hash of one point over (series identity, time, every stored value). The sum
/// of these over all points is the checksum, so it does not depend on order.
pub fn hash_point(sid: &[u8; 16], t: i64, s: i64, fl: u32, r: &RowF) -> u64 {
    let mut h = mix(0, u64::from_le_bytes(sid[..8].try_into().unwrap()));
    h = mix(h, u64::from_le_bytes(sid[8..].try_into().unwrap()));
    h = mix(mix(mix(h, t as u64), s as u64), fl as u64);
    h = mo(h, r.int, |x| x as u64);
    h = mo(h, r.dbl, f64::to_bits);
    if r.int.is_some() || r.dbl.is_some() {
        return h;
    }
    let x = &r.h;
    h = mix(h, x.count);
    h = mo(h, x.sum, f64::to_bits);
    h = mo(h, x.min, f64::to_bits);
    h = mo(h, x.max, f64::to_bits);
    h = mlist(h, &x.bounds, f64::to_bits);
    h = mlist(h, &x.buckets, |v| v);
    h = mo(h, x.scale, |v| v as u64);
    h = mo(h, x.zc, |v| v);
    h = mo(h, x.zt, f64::to_bits);
    h = mo(h, x.po, |v| v as u64);
    h = mo(h, x.no, |v| v as u64);
    h = mlist(h, &x.pos, |v| v);
    h = mlist(h, &x.neg, |v| v);
    match &x.ex {
        None => mix(h, 0x5555),
        Some(b) => {
            let mut h = mix(h, b.len() as u64);
            for c in b.chunks(8) {
                let mut w = [0u8; 8];
                w[..c.len()].copy_from_slice(c);
                h = mix(h, u64::from_le_bytes(w));
            }
            h
        }
    }
}

#[derive(Clone, Copy)]
struct H128 {
    a: u64,
    b: u64,
}
impl H128 {
    fn new() -> Self {
        H128 { a: 0xcbf29ce484222325, b: 0x6c62272e07bb0142 }
    }
    fn w(&mut self, bytes: &[u8]) {
        for &x in bytes {
            self.a = (self.a ^ x as u64).wrapping_mul(0x100000001b3);
            self.b = (self.b.rotate_left(5) ^ x as u64).wrapping_mul(0x9E3779B97F4A7C15);
        }
    }
    fn lp(&mut self, bytes: &[u8]) {
        self.w(&(bytes.len() as u32).to_le_bytes());
        self.w(bytes);
    }
    fn fin(self) -> [u8; 16] {
        let mut o = [0u8; 16];
        o[..8].copy_from_slice(&mix(self.a, self.b).to_le_bytes());
        o[8..].copy_from_slice(&mix(self.b, self.a ^ 0xabcdef).to_le_bytes());
        o
    }
}

/// Sorted attribute bytes into the hash: count, then each encoded KeyValue.
fn sorted_kvs(h: &mut H128, kvs: &[KeyValue], buf: &mut Vec<u8>) {
    let mut idx: Vec<usize> = (0..kvs.len()).collect();
    idx.sort_by(|&a, &b| kvs[a].key.cmp(&kvs[b].key));
    h.w(&(kvs.len() as u32).to_le_bytes());
    for i in idx {
        buf.clear();
        kvs[i].encode(buf).unwrap();
        h.lp(buf);
    }
}

fn exemplar_blob(ex: &[opentelemetry_proto::tonic::metrics::v1::Exemplar]) -> Option<Vec<u8>> {
    if ex.is_empty() {
        return None;
    }
    let mut b = Vec::new();
    for e in ex {
        e.encode_length_delimited(&mut b).unwrap();
    }
    Some(b)
}

fn kvs_blob(kvs: &[KeyValue]) -> Vec<u8> {
    let mut b = Vec::new();
    for k in kvs {
        k.encode_length_delimited(&mut b).unwrap();
    }
    b
}

pub fn contains(h: &[u8], n: &[u8]) -> bool {
    h.windows(n.len()).any(|w| w == n)
}

pub fn load(path: &str) -> Data {
    let mut f = BufReader::with_capacity(1 << 20, std::fs::File::open(path).unwrap());
    let mut sm: Vec<SeriesMeta> = Vec::new();
    let mut by_id: HashMap<[u8; 16], u32> = HashMap::new();
    let (mut sid, mut time, mut start, mut flags, mut vk, mut val) = (vec![], vec![], vec![], vec![], vec![], vec![]);
    let mut hist: Vec<Hist> = Vec::new();
    let (mut requests, mut wire, mut exemplars) = (0u64, 0u64, 0u64);
    let mut buf = Vec::new();
    let mut kb = Vec::new();
    loop {
        let mut l = [0u8; 4];
        if f.read_exact(&mut l).is_err() {
            break;
        }
        buf.resize(u32::from_be_bytes(l) as usize, 0);
        f.read_exact(&mut buf).unwrap();
        requests += 1;
        wire += buf.len() as u64;
        let req = ExportMetricsServiceRequest::decode(&buf[..]).unwrap();
        for rm in &req.resource_metrics {
            let res_attrs: &[KeyValue] = rm.resource.as_ref().map(|r| &r.attributes[..]).unwrap_or(&[]);
            let mut rh = H128::new();
            sorted_kvs(&mut rh, res_attrs, &mut kb);
            let rd = rh.fin();
            for s in &rm.scope_metrics {
                let mut sh = H128::new();
                let (sn, sv, sa): (&str, &str, &[KeyValue]) = match &s.scope {
                    Some(c) => (&c.name, &c.version, &c.attributes),
                    None => ("", "", &[]),
                };
                sh.lp(sn.as_bytes());
                sh.lp(sv.as_bytes());
                sorted_kvs(&mut sh, sa, &mut kb);
                let sd = sh.fin();
                for m in &s.metrics {
                    let (kind, temp, mono) = match &m.data {
                        Some(MD::Gauge(_)) => (5u8, 0u8, false),
                        Some(MD::Sum(x)) => (7, x.aggregation_temporality as u8, x.is_monotonic),
                        Some(MD::Histogram(x)) => (9, x.aggregation_temporality as u8, false),
                        Some(MD::ExponentialHistogram(x)) => (10, x.aggregation_temporality as u8, false),
                        _ => panic!("summary or empty metric: not generated, not handled"),
                    };
                    let mut base = H128::new();
                    base.w(&rd);
                    base.w(&sd);
                    base.lp(m.name.as_bytes());
                    base.lp(m.unit.as_bytes());
                    base.w(&[kind, temp, mono as u8]);
                    // One closure per point: identity, series lookup, push the common columns.
                    let mut point = |attrs: &[KeyValue], t: u64, st: u64, fl: u32, k: u8, v: u64| {
                        let mut h = base;
                        sorted_kvs(&mut h, attrs, &mut kb);
                        let id = h.fin();
                        let si = *by_id.entry(id).or_insert_with(|| {
                            sm.push(SeriesMeta {
                                name: m.name.clone(),
                                unit: m.unit.clone(),
                                desc: m.description.clone(),
                                metadata: if m.metadata.is_empty() { None } else { Some(kvs_blob(&m.metadata)) },
                                kind,
                                temp,
                                mono,
                                id,
                                resource: rm.resource.as_ref().map(|r| r.encode_to_vec()).unwrap_or_default(),
                                service: res_attrs.iter().find(|k| k.key == "service.name").and_then(|k| {
                                    match k.value.as_ref().and_then(|v| v.value.as_ref()) {
                                        Some(any_value::Value::StringValue(s)) => Some(s.clone()),
                                        _ => None,
                                    }
                                }),
                                res_url: rm.schema_url.clone(),
                                scope: s.scope.as_ref().map(|c| c.encode_to_vec()).unwrap_or_default(),
                                scope_name: sn.to_string(),
                                scope_ver: sv.to_string(),
                                scope_url: s.schema_url.clone(),
                                attrs: kvs_blob(attrs),
                                rs: { let mut h = H128::new(); h.w(&rd); h.w(&sd); h.fin() },
                            });
                            (sm.len() - 1) as u32
                        });
                        sid.push(si);
                        time.push(t as i64);
                        start.push(st as i64);
                        flags.push(fl);
                        vk.push(k);
                        val.push(v);
                    };
                    match &m.data {
                        Some(MD::Gauge(g)) => {
                            for p in &g.data_points {
                                assert!(p.exemplars.is_empty());
                                let (k, v) = nv(p.value.as_ref());
                                point(&p.attributes, p.time_unix_nano, p.start_time_unix_nano, p.flags, k, v);
                            }
                        }
                        Some(MD::Sum(g)) => {
                            for p in &g.data_points {
                                assert!(p.exemplars.is_empty());
                                let (k, v) = nv(p.value.as_ref());
                                point(&p.attributes, p.time_unix_nano, p.start_time_unix_nano, p.flags, k, v);
                            }
                        }
                        Some(MD::Histogram(g)) => {
                            for p in &g.data_points {
                                exemplars += p.exemplars.len() as u64;
                                hist.push(Hist {
                                    count: p.count,
                                    sum: p.sum,
                                    min: p.min,
                                    max: p.max,
                                    bounds: Some(p.explicit_bounds.clone()),
                                    buckets: Some(p.bucket_counts.clone()),
                                    ex: exemplar_blob(&p.exemplars),
                                    ..Default::default()
                                });
                                point(&p.attributes, p.time_unix_nano, p.start_time_unix_nano, p.flags, 2, (hist.len() - 1) as u64);
                            }
                        }
                        Some(MD::ExponentialHistogram(g)) => {
                            for p in &g.data_points {
                                exemplars += p.exemplars.len() as u64;
                                hist.push(Hist {
                                    count: p.count,
                                    sum: p.sum,
                                    min: p.min,
                                    max: p.max,
                                    scale: Some(p.scale),
                                    zc: Some(p.zero_count),
                                    zt: Some(p.zero_threshold),
                                    po: p.positive.as_ref().map(|b| b.offset),
                                    pos: p.positive.as_ref().map(|b| b.bucket_counts.clone()),
                                    no: p.negative.as_ref().map(|b| b.offset),
                                    neg: p.negative.as_ref().map(|b| b.bucket_counts.clone()),
                                    ex: exemplar_blob(&p.exemplars),
                                    ..Default::default()
                                });
                                point(&p.attributes, p.time_unix_nano, p.start_time_unix_nano, p.flags, 3, (hist.len() - 1) as u64);
                            }
                        }
                        _ => unreachable!(),
                    }
                }
            }
        }
    }
    // Series in the order of the design: (name, kind, temporality, monotonic, unit, id).
    let mut ord: Vec<usize> = (0..sm.len()).collect();
    // env ORDER=host: inside a stream, series sort by (resource-and-scope digest, id).
    let host = std::env::var("ORDER").is_ok_and(|v| v == "host");
    ord.sort_by(|&a, &b| {
        let (x, y) = (&sm[a], &sm[b]);
        let (rx, ry) = if host { (x.rs, y.rs) } else { ([0; 16], [0; 16]) };
        (&x.name, x.kind, x.temp, x.mono, &x.unit, rx, x.id).cmp(&(&y.name, y.kind, y.temp, y.mono, &y.unit, ry, y.id))
    });
    let mut rank = vec![0u32; sm.len()];
    for (new, &old) in ord.iter().enumerate() {
        rank[old] = new as u32;
    }
    let mut cnt = vec![0usize; sm.len()];
    for &s in &sid {
        cnt[rank[s as usize] as usize] += 1;
    }
    let mut off = vec![0usize; sm.len() + 1];
    for i in 0..sm.len() {
        off[i + 1] = off[i] + cnt[i];
    }
    let mut cur = off.clone();
    let n = sid.len();
    let mut pos = vec![0u32; n];
    for (i, &s) in sid.iter().enumerate() {
        let r = rank[s as usize] as usize;
        pos[i] = cur[r] as u32;
        cur[r] += 1;
    }
    drop(sid);
    fn scatter<T: Copy + Default>(src: Vec<T>, pos: &[u32]) -> Vec<T> {
        let mut o = vec![T::default(); src.len()];
        for (i, &v) in src.iter().enumerate() {
            o[pos[i] as usize] = v;
        }
        o
    }
    let time = scatter(time, &pos);
    let start = scatter(start, &pos);
    let flags = scatter(flags, &pos);
    let vk = scatter(vk, &pos);
    let val = scatter(val, &pos);
    drop(pos);
    let mut slots: Vec<Option<SeriesMeta>> = sm.into_iter().map(Some).collect();
    let series: Vec<SeriesMeta> = ord.iter().map(|&o| slots[o].take().unwrap()).collect();
    let sel_all: Vec<bool> = series.iter().map(|s| s.name == TARGET).collect();
    let sel_host: Vec<bool> = series.iter().map(|s| s.name == TARGET && contains(&s.resource, HOST.as_bytes())).collect();
    let mut d = Data { series, off, time, start, flags, vk, val, hist, checksum: 0, requests, wire_bytes: wire, exemplars, sel_all, sel_host };
    let mut sum = 0u64;
    for s in 0..d.series.len() {
        for i in d.off[s]..d.off[s + 1] {
            if i > d.off[s] {
                assert!(d.time[i] > d.time[i - 1], "times not strictly increasing in series {s}");
            }
            sum = sum.wrapping_add(hash_point(&d.series[s].id, d.time[i], d.start[i], d.flags[i], &d.row(i)));
        }
    }
    d.checksum = sum;
    d
}

/// Sensitivity run only: env DECIMAL=n rounds double values to n decimals.
fn round_dec(x: f64) -> f64 {
    static D: std::sync::OnceLock<Option<f64>> = std::sync::OnceLock::new();
    match D.get_or_init(|| std::env::var("DECIMAL").ok().filter(|s| !s.is_empty()).map(|s| 10f64.powi(s.parse().unwrap()))) {
        Some(m) => (x * m).round() / m,
        None => x,
    }
}

fn nv(v: Option<&Value>) -> (u8, u64) {
    match v {
        Some(Value::AsInt(i)) => (0, *i as u64),
        Some(Value::AsDouble(x)) => (1, round_dec(*x).to_bits()),
        None => panic!("point without a value: not generated, not handled"),
    }
}

impl Data {
    pub fn row(&self, i: usize) -> RowF {
        match self.vk[i] {
            0 => RowF { int: Some(self.val[i] as i64), ..Default::default() },
            1 => RowF { dbl: Some(f64::from_bits(self.val[i])), ..Default::default() },
            _ => RowF { h: self.hist[self.val[i] as usize].clone(), ..Default::default() },
        }
    }
    pub fn points(&self) -> usize {
        self.time.len()
    }
    pub fn expected(&self, host: bool) -> u64 {
        let sel = if host { &self.sel_host } else { &self.sel_all };
        (0..self.series.len()).filter(|&s| sel[s]).map(|s| (self.off[s + 1] - self.off[s]) as u64).sum()
    }

    /// Facts: series and points per kind, exemplars, how often a point repeats the previous one.
    pub fn facts(&self, name: &str) -> serde_json::Value {
        let mut ser = [0u64; 4];
        let mut pts = [0u64; 4];
        let mut kinds = std::collections::BTreeMap::new();
        for (s, m) in self.series.iter().enumerate() {
            let k = match m.kind {
                5 => 0,
                7 => 1,
                9 => 2,
                _ => 3,
            };
            ser[k] += 1;
            pts[k] += (self.off[s + 1] - self.off[s]) as u64;
            *kinds.entry(format!("{} kind {} temp {}", m.name, m.kind, m.temp)).or_insert(0u64) += 1;
        }
        let (mut hs, mut hd, mut ns, mut nd) = (0u64, 0u64, 0u64, 0u64);
        let (mut hi, mut he) = (0u64, 0u64);
        let (mut zero_start, mut dt_exact, mut dts) = (0u64, 0u64, 0u64);
        for s in 0..self.series.len() {
            for i in self.off[s]..self.off[s + 1] {
                if self.vk[i] >= 2 && self.hist[self.val[i] as usize].ex.is_some() {
                    he += 1;
                }
                if self.vk[i] >= 2 {
                    hi += 1;
                }
                if self.start[i] == 0 {
                    zero_start += 1;
                }
                if i == self.off[s] {
                    continue;
                }
                let same = if self.vk[i] >= 2 {
                    let (mut a, mut b) = (self.hist[self.val[i] as usize].clone(), self.hist[self.val[i - 1] as usize].clone());
                    a.ex = None;
                    b.ex = None;
                    a == b
                } else {
                    self.val[i] == self.val[i - 1] && self.vk[i] == self.vk[i - 1]
                };
                let dt = self.time[i] - self.time[i - 1];
                dts += 1;
                if dt % 1_000_000 == 0 {
                    dt_exact += 1;
                }
                if self.vk[i] >= 2 {
                    hs += 1;
                    hd += !same as u64;
                } else {
                    ns += 1;
                    nd += !same as u64;
                }
            }
        }
        let _ = (dt_exact, dts);
        serde_json::json!({"type":"facts","dataset":name,"requests":self.requests,"wire_bytes":self.wire_bytes,
            "series":{"gauge":ser[0],"sum":ser[1],"histogram":ser[2],"exp_histogram":ser[3],"total":self.series.len()},
            "points":{"gauge":pts[0],"sum":pts[1],"histogram":pts[2],"exp_histogram":pts[3],"total":self.points()},
            "exemplars":self.exemplars,"hist_points_with_exemplars":he,"hist_points":hi,
            "streams":kinds,
            "hist_vs_previous":{"compared":hs,"differ":hd,"fraction_differ":hd as f64/hs.max(1) as f64},
            "number_vs_previous":{"compared":ns,"differ":nd,"fraction_differ":nd as f64/ns.max(1) as f64},
            "points_with_start_zero":zero_start,"checksum":format!("{:016x}",self.checksum)})
    }
}
