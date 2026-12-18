//! Hadoop 3.5.0 YARN protobuf messages and native AM resource lifecycle.
pub mod hadoop {
    pub mod common {
        include!(concat!(env!("OUT_DIR"), "/hadoop.common.rs"));
    }
    pub mod yarn {
        include!(concat!(env!("OUT_DIR"), "/hadoop.yarn.rs"));
    }
}
mod service;
pub use service::{ProtocolOptions, Service, listen};
