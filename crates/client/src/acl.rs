//! Native ClientProtocol ACL calls and Hadoop ACL text syntax.
use crate::{HdfsClient, Result, invalid};
use hadoop_protocol::*;
impl HdfsClient {
    pub fn get_acl_status(&mut self, path: &str) -> Result<AclStatusProto> {
        let r: GetAclStatusResponseProto = self.rpc(
            "getAclStatus",
            &GetAclStatusRequestProto { src: path.into() },
        )?;
        Ok(r.result)
    }
    pub fn set_acl(&mut self, path: &str, entries: Vec<AclEntryProto>) -> Result<()> {
        let _: SetAclResponseProto = self.rpc(
            "setAcl",
            &SetAclRequestProto {
                src: path.into(),
                acl_spec: entries,
            },
        )?;
        Ok(())
    }
    pub fn modify_acl_entries(&mut self, path: &str, entries: Vec<AclEntryProto>) -> Result<()> {
        let _: ModifyAclEntriesResponseProto = self.rpc(
            "modifyAclEntries",
            &ModifyAclEntriesRequestProto {
                src: path.into(),
                acl_spec: entries,
            },
        )?;
        Ok(())
    }
    pub fn remove_acl_entries(&mut self, path: &str, entries: Vec<AclEntryProto>) -> Result<()> {
        let _: RemoveAclEntriesResponseProto = self.rpc(
            "removeAclEntries",
            &RemoveAclEntriesRequestProto {
                src: path.into(),
                acl_spec: entries,
            },
        )?;
        Ok(())
    }
    pub fn remove_acl(&mut self, path: &str) -> Result<()> {
        let _: RemoveAclResponseProto =
            self.rpc("removeAcl", &RemoveAclRequestProto { src: path.into() })?;
        Ok(())
    }
    pub fn remove_default_acl(&mut self, path: &str) -> Result<()> {
        let _: RemoveDefaultAclResponseProto = self.rpc(
            "removeDefaultAcl",
            &RemoveDefaultAclRequestProto { src: path.into() },
        )?;
        Ok(())
    }
}
pub fn permission_text(bits: u32) -> String {
    [
        if bits & 4 != 0 { 'r' } else { '-' },
        if bits & 2 != 0 { 'w' } else { '-' },
        if bits & 1 != 0 { 'x' } else { '-' },
    ]
    .iter()
    .collect()
}
/// Parse comma-separated [default:]user|group|mask|other:NAME[:rwx].
/// Removal specifications omit permissions. Named groups require server-side group resolution.
pub fn parse_acl_spec(spec: &str, require_permissions: bool) -> Result<Vec<AclEntryProto>> {
    if spec.is_empty() {
        return Err(invalid("empty ACL specification"));
    }
    let mut entries = Vec::new();
    for text in spec.split(',') {
        let mut parts: Vec<_> = text.split(':').collect();
        let scope = if matches!(parts.first(), Some(&"default" | &"d")) {
            parts.remove(0);
            1
        } else {
            0
        };
        let expected = if require_permissions { 3 } else { 2 };
        if parts.len() != expected {
            return Err(invalid(
                "ACL syntax: [default:]user|group|mask|other:NAME[:rwx]",
            ));
        }
        let kind = match parts[0] {
            "user" | "u" => 0,
            "group" | "g" => 1,
            "mask" | "m" => 2,
            "other" | "o" => 3,
            _ => return Err(invalid("invalid ACL type")),
        };
        let name = (!parts[1].is_empty()).then(|| parts[1].to_string());
        if kind >= 2 && name.is_some() {
            return Err(invalid("mask/other ACL entries cannot have a name"));
        }
        let permissions = if require_permissions {
            let p = parts[2].as_bytes();
            if p.len() != 3
                || !matches!(p[0], b'r' | b'-')
                || !matches!(p[1], b'w' | b'-')
                || !matches!(p[2], b'x' | b'-')
            {
                return Err(invalid(
                    "ACL permissions require rwx with '-' for absent bits",
                ));
            }
            i32::from(p[0] == b'r') * 4 + i32::from(p[1] == b'w') * 2 + i32::from(p[2] == b'x')
        } else {
            0
        };
        entries.push(AclEntryProto {
            r#type: kind,
            scope,
            permissions,
            name,
        });
        if entries.len() > 64 {
            return Err(invalid("too many ACL entries"));
        }
    }
    Ok(entries)
}
pub fn format_acl_entry(e: &AclEntryProto) -> Result<String> {
    let scope = match e.scope {
        0 => "",
        1 => "default:",
        _ => return Err(invalid("invalid ACL scope")),
    };
    let kind = match e.r#type {
        0 => "user",
        1 => "group",
        2 => "mask",
        3 => "other",
        _ => return Err(invalid("invalid ACL type")),
    };
    if !(0..=7).contains(&e.permissions) {
        return Err(invalid("invalid ACL permissions"));
    }
    Ok(format!(
        "{scope}{kind}:{}:{}",
        e.name.as_deref().unwrap_or(""),
        permission_text(e.permissions as u32)
    ))
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn acl_text_roundtrip() {
        let entries =
            parse_acl_spec("u::rwx,u:alice:r-x,g::r--,m::r-x,o::---,d:u:bob:rwx", true).unwrap();
        assert_eq!(entries[1].name.as_deref(), Some("alice"));
        assert_eq!(entries[1].permissions, 5);
        assert_eq!(
            format_acl_entry(&entries[5]).unwrap(),
            "default:user:bob:rwx"
        );
        assert_eq!(parse_acl_spec("u:alice,d:u:bob", false).unwrap().len(), 2);
        for text in ["u:a:rrr", "m:alice:rwx", "u:a:rw", "u:a:rwx:extra"] {
            assert!(parse_acl_spec(text, true).is_err());
        }
    }
}
