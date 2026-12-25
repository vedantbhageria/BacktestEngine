//! Wire contract defined in proto/control.proto.
#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
pub enum Operation {
    Unspecified = 0,
    ListSymbols = 1,
    RunBacktest = 2,
    GetChartData = 3,
    ClearReplayIndex = 4,
    ReleaseArrow = 5,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Request {
    #[prost(uint32, tag = "1")]
    pub version: u32,
    #[prost(enumeration = "Operation", tag = "2")]
    pub operation: i32,
    #[prost(string, tag = "3")]
    pub universe: String,
    #[prost(uint32, tag = "4")]
    pub fast: u32,
    #[prost(uint32, tag = "5")]
    pub slow: u32,
    #[prost(uint64, tag = "6")]
    pub quantity_lots: u64,
    #[prost(string, tag = "7")]
    pub run_id: String,
    #[prost(string, tag = "8")]
    pub symbol: String,
    #[prost(uint32, tag = "9")]
    pub days: u32,
    #[prost(uint64, tag = "10")]
    pub offset: u64,
    #[prost(uint32, tag = "11")]
    pub rows: u32,
    #[prost(string, tag = "12")]
    pub arrow_mapping: String,
    #[prost(uint64, tag = "13")]
    pub request_id: u64,
    #[prost(string, tag = "14")]
    pub start_date: String,
    #[prost(string, tag = "15")]
    pub end_date: String,
    #[prost(bool, tag = "16")]
    pub summary_only: bool,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Reply {
    #[prost(uint32, tag = "1")]
    pub version: u32,
    #[prost(string, tag = "2")]
    pub error: String,
    #[prost(bytes = "vec", tag = "3")]
    pub metadata_json: Vec<u8>,
    #[prost(string, tag = "4")]
    pub arrow_path: String,
    #[prost(uint64, tag = "5")]
    pub arrow_bytes: u64,
    #[prost(string, tag = "6")]
    pub arrow_mapping: String,
    #[prost(uint64, tag = "7")]
    pub request_id: u64,
}
