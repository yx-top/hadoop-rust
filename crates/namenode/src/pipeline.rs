//! Recovery for finalized, immutable CREATE replicas. A proposed target must
//! belong to this pool. Publishing the new pipeline verifies every replica.
use super::*;
use namespace::{INVALID, path, require};
use std::collections::BTreeSet;

fn endpoint(id: &DatanodeIdProto) -> Result<SocketAddr> {
    let port = u16::try_from(id.xfer_port)?;
    require(port > 0, INVALID, "zero transfer port")?;
    Ok(SocketAddr::new(id.ip_addr.parse()?, port))
}
fn identity(pool: &str, id: u64, block: &ExtendedBlockProto) -> bool {
    block.pool_id == pool && block.block_id == id && block.generation_stamp == id
}
fn verify_ids(nodes: &[SocketAddr], ids: &[String]) -> Result<()> {
    require(
        ids.is_empty()
            || (ids.len() == nodes.len()
                && nodes.iter().zip(ids).all(|(a, s)| *s == format!("DS-{a}"))),
        INVALID,
        "storage IDs do not match transfer addresses",
    )
}
impl Namespace {
    /// For a writer that vanished after the final DN sync but before fsync or
    /// complete. Do not guess the valid prefix of a partial RBW replica.
    pub(crate) fn recover_finalized_tail(
        &mut self,
        p: &str,
        tls: Option<&ClientIdentity>,
    ) -> Result<()> {
        let f = self.inode(p)?;
        let Some(last) = f.blocks.last().filter(|b| b.len == 0) else {
            return Ok(());
        };
        require(
            last.nodes.len() == f.replication as usize && f.replication > 0,
            IO,
            "unconfirmed pipeline",
        )?;
        let id = BlockId::new(&self.pool, last.id, last.generation());
        let mut agreed = None;
        for &addr in &last.nodes {
            let mut hash = Sha256::new();
            let mut offset = 0u64;
            while offset < f.block_size {
                let size = (1 << 20).min(f.block_size - offset);
                let chunk =
                    hadoop_datanode::transfer::read_block_with_tls(addr, &id, offset, size, tls)?;
                hash.update(&chunk);
                offset += chunk.len() as u64;
                if (chunk.len() as u64) < size {
                    break;
                }
            }
            require(offset > 0, IO, "empty unsealed block")?;
            let fingerprint = (offset, hash.finalize());
            require(
                agreed.is_none_or(|v| v == fingerprint),
                IO,
                "recovered replicas disagree",
            )?;
            agreed = Some(fingerprint);
        }
        let mut tail = last.as_proto(&self.pool);
        tail.num_bytes = agreed.map(|v| v.0);
        self.files
            .get_mut(p)
            .unwrap()
            .seal(&self.pool, Some(tail), tls)
    }
    pub(crate) fn additional(
        &mut self,
        q: GetAdditionalDatanodeRequestProto,
        user: &str,
        targets: &[SocketAddr],
    ) -> Result<Vec<u8>> {
        let p = path(&q.src)?;
        self.traverse(&p, user)?;
        let file = self.inode(&p)?;
        file.check(user, 2)?;
        file.lease(&q.client_name, q.file_id, user)?;
        let current = file
            .blocks
            .last()
            .ok_or_else(|| anyhow!("no writable block"))?;
        require(
            current.len == 0 && identity(&self.pool, current.id, &q.blk),
            IO,
            "not the active block",
        )?;
        let excluded = q
            .excludes
            .iter()
            .map(|n| endpoint(&n.id))
            .collect::<Result<BTreeSet<_>>>()?;
        let mut nodes = q
            .existings
            .iter()
            .map(|n| endpoint(&n.id))
            .collect::<Result<Vec<_>>>()?;
        verify_ids(&nodes, &q.existing_storage_uuids)?;
        let desired = file.replication as usize;
        require(
            q.num_additional_nodes > 0
                && nodes.len().checked_add(q.num_additional_nodes as usize) == Some(desired),
            INVALID,
            "invalid replacement count",
        )?;
        let mut seen = BTreeSet::new();
        require(
            nodes.iter().all(|a| {
                targets.contains(a)
                    && current.nodes.contains(a)
                    && !excluded.contains(a)
                    && seen.insert(*a)
            }),
            INVALID,
            "duplicate, excluded or unknown existing target",
        )?;
        for &a in targets {
            if nodes.len() == desired {
                break;
            }
            if !excluded.contains(&a) && seen.insert(a) {
                nodes.push(a);
            }
        }
        require(
            nodes.len() == desired,
            IO,
            "insufficient replacement datanodes",
        )?;
        let offset = file.length();
        let block = self.files.get_mut(&p).unwrap().blocks.last_mut().unwrap();
        block.nodes = nodes;
        let resp = GetAdditionalDatanodeResponseProto {
            block: block.located(&self.pool, offset),
        };
        self.leases
            .insert(namespace::lease_key(user, &q.client_name), namespace::now());
        Ok(resp.encode_to_vec())
    }
    pub(crate) fn update_pipeline(
        &mut self,
        q: UpdatePipelineRequestProto,
        user: &str,
        targets: &[SocketAddr],
        tls: Option<&ClientIdentity>,
    ) -> Result<Vec<u8>> {
        let id = q.old_block.block_id;
        require(
            identity(&self.pool, id, &q.old_block) && identity(&self.pool, id, &q.new_block),
            IO,
            "immutable pipeline changed block identity",
        )?;
        let p = self
            .files
            .iter()
            .find_map(|(p, f)| {
                (f.writer.is_some() && f.blocks.last().is_some_and(|b| b.id == id && b.len == 0))
                    .then(|| p.clone())
            })
            .ok_or_else(|| anyhow!("no matching open block"))?;
        self.traverse(&p, user)?;
        let f = self.inode(&p)?;
        f.check(user, 2)?;
        f.lease(&q.client_name, None, user)?;
        let mut seen = BTreeSet::new();
        let current = &f.blocks.last().unwrap().nodes;
        let nodes = q
            .new_nodes
            .iter()
            .map(endpoint)
            .collect::<Result<Vec<_>>>()?;
        verify_ids(&nodes, &q.storage_i_ds)?;
        require(
            nodes.len() == f.replication as usize
                && nodes
                    .iter()
                    .all(|a| targets.contains(a) && current.contains(a) && seen.insert(*a)),
            INVALID,
            "pipeline must use distinct allocated replicas",
        )?;
        let len = q.new_block.num_bytes.unwrap_or(0);
        require(
            len > 0 && len <= f.block_size,
            INVALID,
            "invalid recovered length",
        )?;
        // A successful TCP write alone is not proof that two replayed replicas
        // agree. Compare all CRC-verified ranges before publishing.
        let block_id = BlockId::new(&self.pool, id, id);
        let mut digest = None;
        for &addr in &nodes {
            let mut hash = Sha256::new();
            for offset in (0..len).step_by(1024 * 1024) {
                let size = (len - offset).min(1024 * 1024);
                let data = hadoop_datanode::transfer::read_block_with_tls(
                    addr, &block_id, offset, size, tls,
                )?;
                require(data.len() as u64 == size, IO, "short recovered replica")?;
                hash.update(data);
            }
            let sum = hash.finalize();
            require(
                digest.is_none_or(|prior| prior == sum),
                IO,
                "recovered replicas disagree",
            )?;
            digest = Some(sum);
        }
        let f = self.files.get_mut(&p).unwrap();
        f.blocks.last_mut().unwrap().nodes = nodes;
        f.seal(&self.pool, Some(q.new_block), tls)?;
        self.leases
            .insert(namespace::lease_key(user, &q.client_name), namespace::now());
        Ok(Vec::new())
    }
}
