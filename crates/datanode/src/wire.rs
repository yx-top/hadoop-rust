//! Field numbers are the Hadoop 3.5 hdfs.proto/datatransfer.proto wire schema.
use prost::Message;
#[derive(Clone, PartialEq, Message)]
pub struct ExtendedBlock {
    #[prost(string, required, tag = "1")]
    pub pool_id: String,
    #[prost(uint64, required, tag = "2")]
    pub block_id: u64,
    #[prost(uint64, required, tag = "3")]
    pub generation_stamp: u64,
    #[prost(uint64, optional, tag = "4")]
    pub num_bytes: Option<u64>,
}
#[derive(Clone, PartialEq, Message)]
pub struct BaseHeader {
    #[prost(message, required, tag = "1")]
    pub block: ExtendedBlock,
    #[prost(message, optional, tag = "2")]
    pub token: Option<hadoop_protocol::TokenProto>,
}
#[derive(Clone, PartialEq, Message)]
pub struct ClientHeader {
    #[prost(message, required, tag = "1")]
    pub base_header: BaseHeader,
    #[prost(string, required, tag = "2")]
    pub client_name: String,
}
#[derive(Clone, PartialEq, Message)]
pub struct NodeId {
    #[prost(string, required, tag = "1")]
    pub ip_addr: String,
    #[prost(string, required, tag = "2")]
    pub host_name: String,
    #[prost(string, required, tag = "3")]
    pub uuid: String,
    #[prost(uint32, required, tag = "4")]
    pub xfer_port: u32,
    #[prost(uint32, required, tag = "5")]
    pub info_port: u32,
    #[prost(uint32, required, tag = "6")]
    pub ipc_port: u32,
}
#[derive(Clone, PartialEq, Message)]
pub struct Node {
    #[prost(message, required, tag = "1")]
    pub id: NodeId,
}
#[derive(Clone, PartialEq, Message)]
pub struct Checksum {
    #[prost(int32, required, tag = "1")]
    pub kind: i32,
    #[prost(uint32, required, tag = "2")]
    pub bytes_per_checksum: u32,
}
#[derive(Clone, PartialEq, Message)]
pub struct WriteBlock {
    #[prost(message, required, tag = "1")]
    pub header: ClientHeader,
    #[prost(message, repeated, tag = "2")]
    pub targets: Vec<Node>,
    #[prost(int32, required, tag = "4")]
    pub stage: i32,
    #[prost(uint32, required, tag = "5")]
    pub pipeline_size: u32,
    #[prost(uint64, required, tag = "6")]
    pub min_bytes_rcvd: u64,
    #[prost(uint64, required, tag = "7")]
    pub max_bytes_rcvd: u64,
    #[prost(uint64, required, tag = "8")]
    pub latest_generation_stamp: u64,
    #[prost(message, required, tag = "9")]
    pub requested_checksum: Checksum,
}
#[derive(Clone, PartialEq, Message)]
pub struct ReadBlock {
    #[prost(message, required, tag = "1")]
    pub header: ClientHeader,
    #[prost(uint64, required, tag = "2")]
    pub offset: u64,
    #[prost(uint64, required, tag = "3")]
    pub len: u64,
    #[prost(bool, optional, tag = "4")]
    pub send_checksums: Option<bool>,
}
#[derive(Clone, PartialEq, Message)]
pub struct PacketHeader {
    #[prost(sfixed64, required, tag = "1")]
    pub offset: i64,
    #[prost(sfixed64, required, tag = "2")]
    pub seqno: i64,
    #[prost(bool, required, tag = "3")]
    pub last: bool,
    #[prost(sfixed32, required, tag = "4")]
    pub data_len: i32,
    #[prost(bool, optional, tag = "5")]
    pub sync: Option<bool>,
}
#[derive(Clone, PartialEq, Message)]
pub struct Ack {
    #[prost(sint64, required, tag = "1")]
    pub seqno: i64,
    #[prost(int32, repeated, packed = "false", tag = "2")]
    pub reply: Vec<i32>,
    #[prost(uint32, repeated, packed = "true", tag = "4")]
    pub flag: Vec<u32>,
}
#[derive(Clone, PartialEq, Message)]
pub struct ReadChecksum {
    #[prost(message, required, tag = "1")]
    pub checksum: Checksum,
    #[prost(uint64, required, tag = "2")]
    pub chunk_offset: u64,
}
#[derive(Clone, PartialEq, Message)]
pub struct Response {
    #[prost(int32, required, tag = "1")]
    pub status: i32,
    #[prost(string, optional, tag = "2")]
    pub first_bad_link: Option<String>,
    #[prost(message, optional, tag = "4")]
    pub read_checksum: Option<ReadChecksum>,
    #[prost(string, optional, tag = "5")]
    pub message: Option<String>,
}
#[derive(Clone, PartialEq, Message)]
pub struct ReadStatus {
    #[prost(int32, required, tag = "1")]
    pub status: i32,
}
