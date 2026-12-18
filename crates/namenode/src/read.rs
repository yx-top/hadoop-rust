use super::*;
use namespace::*;
pub(crate) fn decode<T: Message + Default>(r: &Request) -> Result<T> {
    T::decode(&*r.message).map_err(|e| RpcError::new(INVALID, e.to_string()).into())
}
impl Namespace {
    pub(crate) fn query(
        &self,
        r: &Request,
        u: &str,
        replication: u32,
        signer: Option<&BlockTokenSigner>,
    ) -> Result<Option<Vec<u8>>> {
        let sign = |loc: &mut LocatedBlocksProto| -> Result<()> {
            if let Some(signer) = signer {
                for block in loc.blocks.iter_mut().chain(&mut loc.last_block) {
                    authorize(signer, block, u, BlockAccess::Read)?;
                }
            }
            Ok(())
        };
        let status =
            |path: &str, local: bool, locations: bool| -> Result<Option<HdfsFileStatusProto>> {
                // Listing a directory grants no read rights to its children.
                let allowed = locations && self.inode(path)?.check(u, 4).is_ok();
                let mut info = self.status(path, local, allowed);
                if let Some(loc) = info.as_mut().and_then(|i| i.locations.as_mut()) {
                    sign(loc)?;
                }
                Ok(info)
            };
        let resolve = |s: &str| -> Result<String> {
            let p = read_path(s)?;
            self.traverse(&p, u)?;
            Ok(p)
        };
        if let Some(body) = self.acl_query(r, u)? {
            return Ok(Some(body));
        }
        if let Some(body) = self.snapshot_query(r, u)? {
            return Ok(Some(body));
        }
        if let Some(body) = self.xattr_query(r, u)? {
            return Ok(Some(body));
        }
        let result = match r.method.as_str() {
            "getFileInfo" | "getFileLinkInfo" => {
                let p = resolve(&decode::<GetFileInfoRequestProto>(r)?.src)?;
                GetFileInfoResponseProto {
                    fs: self.status(&p, false, false),
                }
                .encode_to_vec()
            }
            "getLocatedFileInfo" => {
                let p = resolve(
                    &decode::<GetLocatedFileInfoRequestProto>(r)?
                        .src
                        .unwrap_or_default(),
                )?;
                if let Some(f) = self.files.get(&p) {
                    f.check(u, 4)?;
                }
                GetLocatedFileInfoResponseProto {
                    fs: status(&p, false, true)?,
                }
                .encode_to_vec()
            }
            "getListing" => {
                let q = decode::<GetListingRequestProto>(r)?;
                let p = resolve(&q.src)?;
                let list = if let Some(f) = self.files.get(&p) {
                    if f.dir() {
                        f.check(u, 5)?;
                    }
                    let keys: Vec<_> = if f.dir() {
                        self.children(&p)
                            .filter(|k| name(k).as_bytes() > q.start_after.as_slice())
                            .collect()
                    } else {
                        vec![p.as_str()]
                    };
                    let entries = keys
                        .iter()
                        .take(1000)
                        .filter_map(|k| status(k, f.dir(), q.need_location).transpose())
                        .collect::<Result<Vec<_>>>()?;
                    Some(DirectoryListingProto {
                        partial_listing: entries,
                        remaining_entries: keys.len().saturating_sub(1000) as u32,
                    })
                } else {
                    None
                };
                GetListingResponseProto { dir_list: list }.encode_to_vec()
            }
            "getBlockLocations" => {
                let q = decode::<GetBlockLocationsRequestProto>(r)?;
                let p = resolve(&q.src)?;
                let f = self.inode(&p)?;
                f.check(u, 4)?;
                require(!f.dir(), NOENT, &p)?;
                let mut loc = f.locations(&self.pool, q.offset, q.length);
                sign(&mut loc)?;
                GetBlockLocationsResponseProto {
                    locations: Some(loc),
                }
                .encode_to_vec()
            }
            "getServerDefaults" => {
                decode::<GetServerDefaultsRequestProto>(r)?;
                GetServerDefaultsResponseProto {
                    server_defaults: FsServerDefaultsProto {
                        block_size: 128 << 20,
                        bytes_per_checksum: 512,
                        write_packet_size: 65536,
                        replication,
                        file_buffer_size: 4096,
                        checksum_type: Some(2),
                        ..Default::default()
                    },
                }
                .encode_to_vec()
            }
            "isFileClosed" => {
                let p = resolve(&decode::<IsFileClosedRequestProto>(r)?.src)?;
                IsFileClosedResponseProto {
                    result: self.inode(&p)?.writer.is_none(),
                }
                .encode_to_vec()
            }
            "getPreferredBlockSize" => {
                let p = resolve(&decode::<GetPreferredBlockSizeRequestProto>(r)?.filename)?;
                GetPreferredBlockSizeResponseProto {
                    bsize: self.inode(&p)?.block_size,
                }
                .encode_to_vec()
            }
            "checkAccess" => {
                let q = decode::<CheckAccessRequestProto>(r)?;
                require((0..=7).contains(&q.mode), INVALID, "bad mode")?;
                self.inode(&resolve(&q.path)?)?.check(u, q.mode as u32)?;
                vec![]
            }
            "getContentSummary" | "getQuotaUsage" => {
                let p = resolve(&decode::<GetContentSummaryRequestProto>(r)?.path)?;
                for (k, f) in &self.files {
                    if f.dir() && inside(k, &p) {
                        f.check(u, 5)?;
                    }
                }
                let s = self.summary(&p)?;
                if r.method == "getContentSummary" {
                    GetContentSummaryResponseProto { summary: s }.encode_to_vec()
                } else {
                    GetQuotaUsageResponseProto {
                        usage: QuotaUsageProto {
                            file_and_directory_count: s.file_count + s.directory_count,
                            quota: s.quota,
                            space_consumed: s.space_consumed,
                            space_quota: s.space_quota,
                            ..Default::default()
                        },
                    }
                    .encode_to_vec()
                }
            }
            "setSafeMode" if decode::<SetSafeModeRequestProto>(r)?.action == 3 => {
                SetSafeModeResponseProto { result: self.safe }.encode_to_vec()
            }
            _ => return Ok(None),
        };
        Ok(Some(result))
    }
}
