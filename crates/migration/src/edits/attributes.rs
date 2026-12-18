//! Finalized Hadoop layout -67 SET_ACL, SET_XATTR and REMOVE_XATTR.
//! Verify required fields and exact wire roundtrip before projecting metadata.
use super::{BTreeMap, Input, Op, Result, bad, require};
use hadoop_fsimage::{
    AclEntry, Entry,
    reader::{validate_acl, validate_xattrs},
};
use prost::Message;

#[derive(Clone, PartialEq, Message)]
struct Edit {
    #[prost(string, optional, tag = "1")]
    path: Option<String>,
    #[prost(bytes = "vec", repeated, tag = "2")]
    items: Vec<Vec<u8>>,
}

#[derive(Clone, PartialEq, Message)]
struct Access {
    #[prost(int32, optional, tag = "1")]
    kind: Option<i32>,
    #[prost(int32, optional, tag = "2")]
    scope: Option<i32>,
    #[prost(uint32, optional, tag = "3")]
    permission: Option<u32>,
    #[prost(string, optional, tag = "4")]
    name: Option<String>,
}

#[derive(Clone, PartialEq, Message)]
struct Attribute {
    #[prost(int32, optional, tag = "1")]
    namespace: Option<i32>,
    #[prost(string, optional, tag = "2")]
    name: Option<String>,
    #[prost(bytes = "vec", optional, tag = "3")]
    value: Option<Vec<u8>>,
}

fn exact<M: Message + Default>(bytes: &[u8]) -> Result<M> {
    let value = M::decode(bytes).map_err(|_| bad("invalid attribute protobuf"))?;
    require(
        value.encode_to_vec() == bytes,
        "unsupported or duplicate attribute fields",
    )?;
    Ok(value)
}

pub(super) fn decode(input: &mut Input<'_>, code: u8) -> Result<Op> {
    let len = prost::decode_length_delimiter(&mut input.0)
        .map_err(|_| bad("invalid edit protobuf length"))?;
    require((1..=640 * 1024).contains(&len), "oversized attribute edit")?;
    let edit: Edit = exact(input.take(len)?)?;
    let path = edit
        .path
        .ok_or_else(|| bad("missing attribute edit path"))?;
    if code == 40 {
        require(edit.items.len() <= 64, "oversized ACL edit")?;
        let mut entries = vec![];
        for raw in edit.items {
            let item: Access = exact(&raw)?;
            entries.push(AclEntry {
                scope: item.scope.ok_or_else(|| bad("missing ACL scope"))?,
                kind: item.kind.ok_or_else(|| bad("missing ACL type"))?,
                name: item.name,
                permissions: item
                    .permission
                    .ok_or_else(|| bad("missing ACL permission"))?,
            });
        }
        return Ok(Op::Acl(path, entries));
    }
    input.rpc()?;
    require((1..=32).contains(&edit.items.len()), "invalid xattr count")?;
    let mut attrs = BTreeMap::new();
    for raw in edit.items {
        let item: Attribute = exact(&raw)?;
        let ns = match item.namespace {
            Some(0) => "user",
            Some(1) => "trusted",
            _ => return Err(bad("unsupported xattr namespace")),
        };
        let name = item.name.ok_or_else(|| bad("missing xattr name"))?;
        require(code != 44 || item.value.is_none(), "value in REMOVE_XATTR")?;
        require(
            attrs
                .insert(format!("{ns}.{name}"), item.value.unwrap_or_default())
                .is_none(),
            "duplicate xattr",
        )?;
    }
    validate_xattrs(&attrs)?;
    Ok(Op::Xattrs(path, attrs, code == 44))
}

pub(super) fn set_acl(e: &mut Entry, acl: Vec<AclEntry>) -> Result<()> {
    require(e.kind != "symlink", "ACL on symlink unsupported")?;
    let old = u16::from_str_radix(&e.mode, 8).map_err(|_| bad("invalid inode mode"))?;
    let permission = |list: &[AclEntry], kind| {
        list.iter()
            .find(|a| a.scope == 0 && a.kind == kind && a.name.is_none())
            .map(|a| a.permissions as u16)
    };
    let mode = if acl.is_empty() {
        // OP_SET_ACL with an empty list removes the existing ACL. Restore
        // the actual group permissions that the mask replaced in the mode.
        let group = permission(&e.acl, 1).unwrap_or((old >> 3) & 7);
        (old & !0o070) | (group << 3)
    } else {
        let owner = permission(&acl, 0).ok_or_else(|| bad("missing ACL owner"))?;
        let group = permission(&acl, 2)
            .or_else(|| permission(&acl, 1))
            .ok_or_else(|| bad("missing ACL group"))?;
        let other = permission(&acl, 3).ok_or_else(|| bad("missing ACL other"))?;
        (old & 0o7000) | (owner << 6) | (group << 3) | other
    };
    validate_acl(&acl, mode, e.kind == "directory")?;
    e.mode = format!("{mode:04o}");
    e.acl = acl;
    Ok(())
}
