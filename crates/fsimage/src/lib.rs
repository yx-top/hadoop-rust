pub mod common {
    include!(concat!(env!("OUT_DIR"), "/hadoop.common.rs"));
}
pub mod hdfs {
    include!(concat!(env!("OUT_DIR"), "/hadoop.hdfs.rs"));
    pub mod fsimage {
        include!(concat!(env!("OUT_DIR"), "/hadoop.hdfs.fsimage.rs"));
    }
}
pub use hdfs::fsimage as fs;

pub mod reader;
pub use reader::{AclEntry, Block, Entry, Error, Image, Result};
