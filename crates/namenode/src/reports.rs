use super::*;
use namespace::*;
use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};

const LIVE: Duration = Duration::from_secs(30);
impl NameNode {
    pub(crate) fn report(
        &self,
        state: &Namespace,
        r: &Request,
        user: &str,
    ) -> Result<Option<Vec<u8>>> {
        match r.method.as_str() {
            "getDatanodeReport" | "getDatanodeStorageReport" => {
                require(admin(user), DENIED, "administrator required")?;
                let kind = read::decode::<GetDatanodeReportRequestProto>(r)?.r#type;
                require((1..=6).contains(&kind), INVALID, "unknown report type")?;
                let mut reports = Vec::new();
                for n in self.registry.snapshots() {
                    let elapsed = n.last_heartbeat.elapsed();
                    if !(kind == 1
                        || (kind == 2 && elapsed <= LIVE)
                        || (kind == 3 && elapsed > LIVE))
                    {
                        continue;
                    }
                    let mut info = DatanodeInfoProto {
                        id: n.registration.datanode_id,
                        location: Some("/default-rack".into()),
                        last_update: Some(now().saturating_sub(elapsed.as_millis() as u64)),
                        num_blocks: Some(n.reports.values().map(Vec::len).sum::<usize>() as u32),
                        ..Default::default()
                    };
                    for s in &n.storage_reports {
                        for (slot, amount) in [
                            (&mut info.capacity, s.capacity),
                            (&mut info.dfs_used, s.dfs_used),
                            (&mut info.remaining, s.remaining),
                            (&mut info.block_pool_used, s.block_pool_used),
                        ] {
                            if let Some(v) = amount {
                                *slot = Some(slot.unwrap_or_default().saturating_add(v));
                            }
                        }
                    }
                    reports.push(DatanodeStorageReportProto {
                        datanode_info: info,
                        storage_reports: n.storage_reports,
                    });
                }
                reports.sort_by(|a, b| {
                    a.datanode_info
                        .id
                        .datanode_uuid
                        .cmp(&b.datanode_info.id.datanode_uuid)
                });
                Ok(Some(if r.method == "getDatanodeReport" {
                    GetDatanodeReportResponseProto {
                        di: reports.into_iter().map(|e| e.datanode_info).collect(),
                    }
                    .encode_to_vec()
                } else {
                    GetDatanodeStorageReportResponseProto {
                        datanode_storage_reports: reports,
                    }
                    .encode_to_vec()
                }))
            }
            "getFsStats" => {
                read::decode::<GetFsStatusRequestProto>(r)?;
                let mut out = GetFsStatsResponseProto {
                    pending_deletion_blocks: Some(state.retired.len() as u64),
                    ..Default::default()
                };
                let mut seen: HashMap<(u64, u64, u64), HashSet<_>> = HashMap::new();
                let mut corrupt = HashSet::new();
                for n in self.registry.live_nodes(LIVE) {
                    for s in n.storage_reports {
                        out.capacity = out.capacity.saturating_add(s.capacity.unwrap_or_default());
                        out.used = out.used.saturating_add(s.dfs_used.unwrap_or_default());
                        out.remaining = out
                            .remaining
                            .saturating_add(s.remaining.unwrap_or_default());
                    }
                    for b in n
                        .reports
                        .values()
                        .flatten()
                        .filter(|b| b.id.pool_id == state.pool)
                    {
                        if b.corrupt {
                            corrupt.insert((b.id.block_id, b.id.generation_stamp));
                        } else {
                            seen.entry((b.id.block_id, b.id.generation_stamp, b.len))
                                .or_default()
                                .insert(n.registration.datanode_id.clone());
                        }
                    }
                }
                let mut counted = HashSet::new();
                for f in state.files.values() {
                    for b in f
                        .blocks
                        .iter()
                        .filter(|b| b.len > 0 && counted.insert(b.id))
                    {
                        let count = seen
                            .get(&(b.id, b.generation(), b.len))
                            .map_or(0, HashSet::len);
                        out.missing_blocks += u64::from(count == 0);
                        out.under_replicated += u64::from(count < f.replication as usize);
                        out.corrupt_blocks += u64::from(corrupt.contains(&(b.id, b.generation())));
                    }
                }
                Ok(Some(out.encode_to_vec()))
            }
            _ => Ok(None),
        }
    }
}
