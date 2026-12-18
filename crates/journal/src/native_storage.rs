use crate::{
    Error, Result,
    native::{Accepted, MAX_LEASE_MS, MAX_RECORD, NativeState, PAGE_SIZE, Request},
};
use redb::{Database, ReadableTable, TableDefinition};
use sha2::{Digest, Sha256};
const META: TableDefinition<&str, &[u8]> = TableDefinition::new("native_metadata_v2");
const LEGACY_META: TableDefinition<&str, &[u8]> = TableDefinition::new("native_metadata_v1");
const LOG: TableDefinition<u64, &[u8]> = TableDefinition::new("native_transactions_v1");
fn db_error(error: impl std::fmt::Display) -> Error {
    Error::Invalid(format!("native database: {error}"))
}
fn require(ok: bool, msg: &str) -> Result<()> {
    if ok {
        Ok(())
    } else {
        Err(Error::Invalid(msg.into()))
    }
}
fn record(entry: &Accepted) -> Result<()> {
    require(
        !entry.transaction.records.is_empty() && entry.transaction.records.len() <= MAX_RECORD,
        "invalid record length",
    )
}
#[derive(Default)]
pub(crate) struct LeaseClock {
    initialized: bool,
    deadline: Option<std::time::Instant>,
}
pub(crate) fn apply(
    database: &Database,
    clock: &mut LeaseClock,
    request: Request,
) -> Result<NativeState> {
    let mut transaction = database.begin_write().map_err(db_error)?;
    transaction.set_durability(redb::Durability::Immediate);
    let mut metadata = transaction.open_table(META).map_err(db_error)?;
    let mut legacy_metadata = transaction.open_table(LEGACY_META).map_err(db_error)?;
    let mut log = transaction.open_table(LOG).map_err(db_error)?;
    let old = metadata
        .get("state")
        .map_err(db_error)?
        .map(|v| v.value().to_vec());
    let migrated = old.is_none();
    let old = match old {
        Some(raw) => Some(raw),
        None => legacy_metadata
            .get("state")
            .map_err(db_error)?
            .map(|v| v.value().to_vec()),
    };
    let mut state: NativeState = if let Some(raw) = old {
        serde_json::from_slice(&raw)?
    } else {
        NativeState {
            cluster_id: request.cluster_id.clone(),
            journal_id: request.journal_id.clone(),
            membership: request.membership.clone(),
            ..Default::default()
        }
    };
    require(
        !request.cluster_id.is_empty()
            && request.cluster_id.len() <= 128
            && !request.journal_id.is_empty()
            && request.journal_id.len() <= 128,
        "invalid identity",
    )?;
    require(
        (3..=9).contains(&request.membership.len())
            && request.membership.windows(2).all(|w| w[0] < w[1]),
        "invalid fixed membership",
    )?;
    require(
        state.cluster_id == request.cluster_id
            && state.journal_id == request.journal_id
            && state.membership == request.membership,
        "native identity/membership mismatch",
    )?;
    if !clock.initialized {
        // Restart quarantines durable leases for the maximum grant duration.
        if state.lease_mode {
            clock.deadline =
                Some(std::time::Instant::now() + std::time::Duration::from_millis(MAX_LEASE_MS));
        }
        clock.initialized = true;
    }
    let live = clock
        .deadline
        .is_some_and(|d| std::time::Instant::now() < d);
    let owner_matches = !request.owner.is_empty() && request.owner == state.lease_owner;
    if state.lease_mode
        && !matches!(request.operation.as_str(), "read" | "prepare" | "join")
        && !(request.operation == "scan" && request.epoch == 0)
    {
        require(
            owner_matches && live,
            "native lease expired or owned by another writer",
        )?;
    }
    let mut grant = false;
    state.checkpoint = None;
    state.accepted.clear();
    let mut mutate = migrated;
    match request.operation.as_str() {
        "read" => {}
        "checkpoint_get" => {
            if state.checkpoint_txid > 0 {
                let raw = metadata
                    .get("checkpoint")
                    .map_err(db_error)?
                    .ok_or_else(|| Error::Invalid("missing durable checkpoint".into()))?;
                let image: crate::native::NativeCheckpoint = serde_json::from_slice(raw.value())?;
                require(
                    image.txid == state.checkpoint_txid
                        && Sha256::digest(&image.records).as_slice() == state.checkpoint_digest,
                    "checkpoint checksum mismatch",
                )?;
                state.checkpoint = Some(image);
            }
        }
        "checkpoint" | "checkpoint_install" => {
            require(
                request.epoch == state.promised && request.epoch > 0,
                "checkpoint epoch fenced",
            )?;
            let image = request
                .checkpoint
                .as_ref()
                .ok_or_else(|| Error::Invalid("missing checkpoint".into()))?;
            require(
                image.txid > 0 && !image.records.is_empty() && image.records.len() <= MAX_RECORD,
                "invalid checkpoint",
            )?;
            require(image.txid >= state.checkpoint_txid, "checkpoint rollback")?;
            let digest = Sha256::digest(&image.records).to_vec();
            if image.txid == state.checkpoint_txid {
                require(digest == state.checkpoint_digest, "conflicting checkpoint")?;
            }
            if request.operation == "checkpoint" {
                require(
                    state.ready && image.txid <= state.committed,
                    "checkpoint exceeds committed prefix",
                )?;
            }
            let raw = serde_json::to_vec(image)?;
            metadata
                .insert("checkpoint", raw.as_slice())
                .map_err(db_error)?;
            log.retain_in(..=image.txid, |_, _| false)
                .map_err(db_error)?;
            state.checkpoint_txid = image.txid;
            state.checkpoint_digest = digest;
            state.installed_through = state.installed_through.max(image.txid);
            state.last_accepted = state.last_accepted.max(image.txid);
            state.committed = state.committed.max(image.txid);
            mutate = true;
        }
        "scan" => {
            require(
                request.epoch == 0 || request.epoch == state.promised,
                "scan epoch fenced",
            )?;
            require(
                request.from > state.checkpoint_txid
                    && request.limit > 0
                    && request.limit <= PAGE_SIZE,
                "invalid page",
            )?;
            let mut bytes = 0;
            for index in request.from
                ..=state
                    .last_accepted
                    .min(request.from.saturating_add(request.limit as u64 - 1))
            {
                let value = log
                    .get(index)
                    .map_err(db_error)?
                    .ok_or_else(|| Error::Invalid("durable log hole".into()))?;
                let entry: Accepted = serde_json::from_slice(value.value())?;
                if !state.accepted.is_empty()
                    && bytes + entry.transaction.records.len() > MAX_RECORD
                {
                    break;
                }
                bytes += entry.transaction.records.len();
                state.accepted.push(entry);
            }
        }
        "prepare" | "join" => {
            require(
                !state.lease_mode || (!request.owner.is_empty() && request.lease_ms > 0),
                "leased journal forbids manual writer downgrade",
            )?;
            if request.epoch > state.promised {
                require(!live, "native writer lease is still live")?;
            } else if state.lease_mode {
                require(
                    owner_matches && live,
                    "native lease expired or owned by another writer",
                )?;
            }
            if !request.owner.is_empty() {
                require(
                    request.owner.len() == 32 && (1_000..=MAX_LEASE_MS).contains(&request.lease_ms),
                    "invalid native lease grant",
                )?;
            }
            if request.operation == "prepare" {
                require(request.epoch > state.promised, "native epoch fenced")?;
            } else {
                require(
                    request.epoch >= state.promised && request.epoch > 0,
                    "native epoch fenced",
                )?;
            }
            if request.epoch > state.promised {
                state.promised = request.epoch;
                if !request.owner.is_empty() {
                    state.lease_mode = true;
                    state.lease_owner = request.owner.clone();
                    grant = true;
                }
                state.installed_through = state.checkpoint_txid;
                state.ready = false;
                mutate = true;
            }
        }
        "renew" => {
            require(
                state.lease_mode && owner_matches && live && request.epoch == state.promised,
                "cannot renew expired/fenced lease",
            )?;
            require(
                (1_000..=MAX_LEASE_MS).contains(&request.lease_ms),
                "invalid lease duration",
            )?;
            grant = true;
            mutate = true;
        }
        "check" => require(
            request.epoch == state.promised && state.ready,
            "native epoch fenced or recovery incomplete",
        )?,
        "install" => {
            require(
                request.epoch == state.promised && request.epoch > 0,
                "native epoch fenced",
            )?;
            require(
                !request.entries.is_empty() && request.entries.len() <= PAGE_SIZE,
                "invalid install page",
            )?;
            for entry in &request.entries {
                record(entry)?;
                require(entry.epoch == request.epoch, "install ballot mismatch")?;
                let index = entry.transaction.txid;
                require(
                    index > state.checkpoint_txid
                        && index <= state.installed_through.saturating_add(1),
                    "noncontiguous install page",
                )?;
                if let Some(old) = log.get(index).map_err(db_error)? {
                    let old: Accepted = serde_json::from_slice(old.value())?;
                    if index <= state.committed || old.epoch == request.epoch {
                        require(
                            old.transaction == entry.transaction,
                            "cannot replace chosen/current-epoch value",
                        )?;
                    }
                }
                let raw = serde_json::to_vec(entry)?;
                log.insert(index, raw.as_slice()).map_err(db_error)?;
                state.installed_through = state.installed_through.max(index);
                state.last_accepted = state.last_accepted.max(index);
            }
            mutate = true;
        }
        "seal" => {
            require(
                request.epoch == state.promised && request.epoch > 0,
                "native epoch fenced",
            )?;
            require(
                state.installed_through == request.committed
                    && request.committed >= state.committed,
                "incomplete recovery prefix",
            )?;
            if request.committed < state.last_accepted {
                let range = request.committed + 1..=state.last_accepted;
                for item in log.range(range.clone()).map_err(db_error)? {
                    let (_, data) = item.map_err(db_error)?;
                    let entry: Accepted = serde_json::from_slice(data.value())?;
                    require(
                        entry.epoch < request.epoch,
                        "cannot truncate current epoch accepted value",
                    )?;
                }
                log.retain_in(range, |_, _| false).map_err(db_error)?;
            }
            state.last_accepted = request.committed;
            state.ready = true;
            mutate = true;
        }
        "append" => {
            require(
                request.epoch == state.promised && state.ready,
                "native epoch fenced or recovery incomplete",
            )?;
            let entry = Accepted {
                epoch: request.epoch,
                transaction: request
                    .transaction
                    .ok_or_else(|| Error::Invalid("missing transaction".into()))?,
            };
            record(&entry)?;
            require(
                state.last_accepted.checked_add(1) == Some(entry.transaction.txid),
                "native txid gap/duplicate",
            )?;
            let bytes = serde_json::to_vec(&entry)?;
            log.insert(entry.transaction.txid, bytes.as_slice())
                .map_err(db_error)?;
            state.last_accepted = entry.transaction.txid;
            state.installed_through = state.last_accepted;
            mutate = true;
        }
        "commit" => {
            require(
                request.epoch == state.promised && state.ready,
                "native epoch fenced or recovery incomplete",
            )?;
            require(
                request.committed >= state.committed && request.committed <= state.last_accepted,
                "invalid committed watermark",
            )?;
            state.committed = request.committed;
            mutate = true;
        }
        _ => return Err(Error::Invalid("unknown native operation".into())),
    }
    if mutate {
        let bytes = serde_json::to_vec(&state)?;
        metadata
            .insert("state", bytes.as_slice())
            .map_err(db_error)?;
        // A v1 binary must refuse this directory rather than ignore checkpoint/
        // lease metadata and silently resurrect compacted records or drop fencing.
        legacy_metadata
            .insert("state", b"native-v2: downgrade forbidden".as_slice())
            .map_err(db_error)?;
    }
    drop(log);
    drop(metadata);
    drop(legacy_metadata);
    if mutate {
        transaction.commit().map_err(db_error)?;
        if grant {
            clock.deadline = Some(
                std::time::Instant::now() + std::time::Duration::from_millis(request.lease_ms),
            );
        }
    } else {
        transaction.abort().map_err(db_error)?;
    }
    Ok(state)
}
