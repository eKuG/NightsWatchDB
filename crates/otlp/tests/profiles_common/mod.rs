//! Profiles requests built the way a sender that follows the standard builds
//! them (entry 0 of every table is the zero value), and the rows they give.

#![allow(dead_code)]

use arrow_array::RecordBatch;
use nwdb_core::{BatchLimits, Frame, Link, ProfileColumns, ProfileRecord};
use nwdb_otlp::{DecodeStats, ProfileDecoder};
use opentelemetry_proto::tonic::collector::profiles::v1development::ExportProfilesServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value};
use opentelemetry_proto::tonic::profiles::v1development::{
    Function, KeyValueAndUnit, Line, Link as ProtoLink, Location, Mapping, Profile,
    ProfilesDictionary, ResourceProfiles, Sample, ScopeProfiles, Stack, ValueType,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;

pub const T0: u64 = 1_700_000_000_000_000_000;
pub const SECOND: u64 = 1_000_000_000;

pub fn any(v: Value) -> AnyValue {
    AnyValue { value: Some(v) }
}

pub fn str_val(s: &str) -> Value {
    Value::StringValue(s.to_string())
}

pub fn kv(key: &str, v: Value) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(any(v)),
        ..KeyValue::default()
    }
}

pub struct Req {
    pub dict: ProfilesDictionary,
    pub resource: Option<Resource>,
    pub profiles: Vec<Profile>,
}

impl Default for Req {
    fn default() -> Self {
        Self::new()
    }
}

impl Req {
    pub fn new() -> Self {
        Self {
            dict: ProfilesDictionary {
                mapping_table: vec![Mapping::default()],
                location_table: vec![Location::default()],
                function_table: vec![Function::default()],
                link_table: vec![ProtoLink {
                    trace_id: vec![0; 16],
                    span_id: vec![0; 8],
                }],
                string_table: vec![String::new()],
                attribute_table: vec![KeyValueAndUnit::default()],
                stack_table: vec![Stack::default()],
            },
            resource: None,
            profiles: Vec::new(),
        }
    }

    pub fn string(&mut self, s: &str) -> i32 {
        let t = &mut self.dict.string_table;
        match t.iter().position(|x| x == s) {
            Some(i) => i as i32,
            None => {
                t.push(s.to_string());
                t.len() as i32 - 1
            }
        }
    }

    pub fn function(&mut self, name: &str) -> i32 {
        let f = Function {
            name_strindex: self.string(name),
            ..Function::default()
        };
        self.dict.function_table.push(f);
        self.dict.function_table.len() as i32 - 1
    }

    pub fn mapping(&mut self, m: Mapping) -> i32 {
        self.dict.mapping_table.push(m);
        self.dict.mapping_table.len() as i32 - 1
    }

    pub fn location(&mut self, l: Location) -> i32 {
        self.dict.location_table.push(l);
        self.dict.location_table.len() as i32 - 1
    }

    /// A location with one line for each name, leaf first.
    pub fn named_location(&mut self, names: &[&str]) -> i32 {
        let lines = names
            .iter()
            .map(|n| Line {
                function_index: self.function(n),
                line: 1,
                column: 0,
            })
            .collect();
        self.location(Location {
            lines,
            ..Location::default()
        })
    }

    pub fn stack_of(&mut self, location_indices: Vec<i32>) -> i32 {
        self.dict.stack_table.push(Stack { location_indices });
        self.dict.stack_table.len() as i32 - 1
    }

    /// A stack of one location for each name, leaf first.
    pub fn stack(&mut self, names: &[&str]) -> i32 {
        let locations = names.iter().map(|n| self.named_location(&[n])).collect();
        self.stack_of(locations)
    }

    pub fn attr(&mut self, key: &str, v: Value) -> i32 {
        let a = KeyValueAndUnit {
            key_strindex: self.string(key),
            value: Some(any(v)),
            unit_strindex: 0,
        };
        self.dict.attribute_table.push(a);
        self.dict.attribute_table.len() as i32 - 1
    }

    pub fn link(&mut self, trace_id: Vec<u8>, span_id: Vec<u8>) -> i32 {
        self.dict.link_table.push(ProtoLink { trace_id, span_id });
        self.dict.link_table.len() as i32 - 1
    }

    pub fn value_type(&mut self, kind: &str, unit: &str) -> ValueType {
        ValueType {
            type_strindex: self.string(kind),
            unit_strindex: self.string(unit),
        }
    }

    /// A CPU profile of ten seconds starting at [`T0`].
    pub fn cpu(&mut self, samples: Vec<Sample>) -> Profile {
        Profile {
            sample_type: Some(self.value_type("cpu", "nanoseconds")),
            period_type: Some(self.value_type("cpu", "nanoseconds")),
            period: 10_000_000,
            time_unix_nano: T0,
            duration_nano: 10 * SECOND,
            samples,
            ..Profile::default()
        }
    }

    pub fn add_cpu(&mut self, samples: Vec<Sample>) {
        let p = self.cpu(samples);
        self.profiles.push(p);
    }

    pub fn request(&self) -> ExportProfilesServiceRequest {
        ExportProfilesServiceRequest {
            resource_profiles: vec![ResourceProfiles {
                resource: self.resource.clone(),
                scope_profiles: vec![ScopeProfiles {
                    profiles: self.profiles.clone(),
                    ..ScopeProfiles::default()
                }],
                ..ResourceProfiles::default()
            }],
            dictionary: Some(self.dict.clone()),
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        self.request().encode_to_vec()
    }
}

pub fn sample(stack_index: i32, value: i64) -> Sample {
    Sample {
        stack_index,
        values: vec![value],
        ..Sample::default()
    }
}

/// The trace and span id of a link.
type Ids = (Option<[u8; 16]>, Option<[u8; 8]>);

/// One stored row with everything its keys stand for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row {
    pub service: Option<String>,
    pub resource: Option<Vec<u8>>,
    pub scope: Option<Vec<u8>>,
    pub record: Vec<u8>,
    pub attrs: Vec<u8>,
    pub link: Option<Ids>,
    pub stack_id: [u8; 16],
    pub frames: Vec<Vec<u8>>,
    pub time_ns: i64,
    pub value: i64,
    pub values: Vec<i64>,
    pub timestamps: Vec<i64>,
}

impl Row {
    pub fn record(&self) -> ProfileRecord<'_> {
        ProfileRecord::decode(&self.record).unwrap()
    }

    pub fn frames(&self) -> Vec<Frame<'_>> {
        self.frames
            .iter()
            .map(|f| Frame::decode(f).unwrap())
            .collect()
    }

    pub fn names(&self) -> Vec<&str> {
        self.frames().iter().map(|f| f.function_name).collect()
    }
}

pub fn rows(batches: &[RecordBatch]) -> Vec<Row> {
    let mut out = Vec::new();
    for batch in batches {
        let c = ProfileColumns::try_new(batch).unwrap();
        for i in 0..c.len() {
            let origin = c.origin(i);
            let stack = c.stack_key(i);
            let link = c
                .link(i)
                .map(|l: Link| (l.trace_id.map(|t| t.0), l.span_id.map(|s| s.0)));
            out.push(Row {
                service: origin.service_name.map(str::to_string),
                resource: origin.resource.map(<[u8]>::to_vec),
                scope: origin.scope.map(<[u8]>::to_vec),
                record: {
                    let mut bytes = Vec::new();
                    c.profile(c.profile_key(i)).encode(&mut bytes);
                    bytes
                },
                attrs: c.attrs(c.attrs_key(i)).to_vec(),
                link,
                stack_id: c.stack_id(stack),
                frames: c
                    .stack_frames(stack)
                    .iter()
                    .map(|&k| {
                        let mut bytes = Vec::new();
                        c.frame(k as usize).encode(&mut bytes);
                        bytes
                    })
                    .collect(),
                time_ns: c.time_ns(i),
                value: c.value(i),
                values: c.values(i).to_vec(),
                timestamps: c.timestamps(i).to_vec(),
            });
        }
    }
    out
}

pub fn decode(bytes: &[u8]) -> (Vec<Row>, DecodeStats) {
    let decoder = ProfileDecoder::new(BatchLimits::DEFAULT);
    let (batches, stats) = decoder.decode_with_stats(bytes).unwrap();
    (rows(&batches), stats)
}

/// The reason the only rejection of a request gave.
pub fn refusal(stats: &DecodeStats) -> &str {
    stats.rejected_reason.as_deref().unwrap_or("")
}

/// The attributes of an `attrs` value.
pub fn attributes(mut bytes: &[u8]) -> Vec<KeyValue> {
    let mut out = Vec::new();
    while !bytes.is_empty() {
        out.push(KeyValue::decode_length_delimited(&mut bytes).unwrap());
    }
    out
}
