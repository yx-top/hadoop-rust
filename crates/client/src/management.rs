//! Hadoop snapshot listing, access checks and explicit lease recovery RPCs.
use super::*;
impl HdfsClient {
    pub fn snapshottable_directories(&mut self) -> Result<Vec<SnapshottableDirectoryStatusProto>> {
        let response: GetSnapshottableDirListingResponseProto = self.rpc(
            "getSnapshottableDirListing",
            &GetSnapshottableDirListingRequestProto {},
        )?;
        Ok(response
            .snapshottable_dir_list
            .map(|l| l.snapshottable_dir_listing)
            .unwrap_or_default())
    }
    pub fn snapshots(&mut self, path: &str) -> Result<Vec<SnapshotStatusProto>> {
        let response: GetSnapshotListingResponseProto = self.rpc(
            "getSnapshotListing",
            &GetSnapshotListingRequestProto {
                snapshot_root: path.into(),
            },
        )?;
        Ok(response
            .snapshot_list
            .map(|l| l.snapshot_listing)
            .unwrap_or_default())
    }
    /// Request one recovery attempt. False means recovery has not yet completed.
    /// This can finalize a writer's lease, so it is never treated as a read retry.
    pub fn recover_lease(&mut self, path: &str) -> Result<bool> {
        self.require_plain("lease recovery")?;
        let response: RecoverLeaseResponseProto = self.rpc(
            "recoverLease",
            &RecoverLeaseRequestProto {
                src: path.into(),
                client_name: self.client_name.clone(),
            },
        )?;
        Ok(response.result)
    }
    /// Server authorization check: read=4, write=2, execute=1, combinations 0..7.
    pub fn check_access(&mut self, path: &str, mode: u32) -> Result<()> {
        if mode > 7 {
            return Err(invalid("access mode must be 0..7"));
        }
        let _: CheckAccessResponseProto = self.rpc(
            "checkAccess",
            &CheckAccessRequestProto {
                path: path.into(),
                mode: mode as i32,
            },
        )?;
        Ok(())
    }
    pub fn access_test(&mut self, path: &str, mode: u32) -> Result<bool> {
        match self.check_access(path, mode) {
            Ok(()) => Ok(true),
            Err(Error::NotFound(_)) => Ok(false),
            Err(Error::Ipc(hadoop_ipc::Error::Remote(e)))
                if matches!(
                    e.class_name.as_str(),
                    "org.apache.hadoop.security.AccessControlException"
                        | "java.io.FileNotFoundException"
                        | "org.apache.hadoop.fs.FileNotFoundException"
                ) =>
            {
                Ok(false)
            }
            Err(e) => Err(e),
        }
    }
}
