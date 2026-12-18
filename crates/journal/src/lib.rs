pub mod hdfs {
    include!(concat!(env!("OUT_DIR"), "/hadoop.hdfs.rs"));
    pub mod qjournal {
        include!(concat!(env!("OUT_DIR"), "/hadoop.hdfs.qjournal.rs"));
    }
}
pub mod common {
    include!(concat!(env!("OUT_DIR"), "/hadoop.common.rs"));
}

pub mod store;
pub use store::{Error, Journal, PROTOCOL, Result};

pub mod network;
pub use network::{JournalServer, QuorumJournal};

pub mod native;
pub use native::{NativeCheckpoint, NativeQuorum, OpaqueTransaction};

mod native_storage;
