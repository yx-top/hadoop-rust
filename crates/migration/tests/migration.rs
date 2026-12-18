use hadoop_fsimage::{Image, fs, hdfs};
use hadoop_migration::{MigrationSnapshot, migrate};
use prost::Message;
use sha2::Digest;
use std::path::PathBuf;
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        let mut r = [0; 16];
        getrandom::fill(&mut r).unwrap();
        let p = std::env::temp_dir().join(format!("hadoop-migration-{:x?}", r));
        std::fs::create_dir(&p).unwrap();
        Self(p)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn image(txid: u64, quota: bool) -> Vec<u8> {
    let permission = (1u64 << 40) | (2u64 << 16) | 0o755;
    let mut strings = fs::StringTableSection {
        num_entry: Some(2),
        mask_bits: Some(0),
    }
    .encode_length_delimited_to_vec();
    for (id, s) in [(1, "root"), (2, "supergroup")] {
        strings.extend(
            fs::string_table_section::Entry {
                id: Some(id),
                str: Some(s.into()),
            }
            .encode_length_delimited_to_vec(),
        );
    }
    let mut inodes = fs::INodeSection {
        last_inode_id: Some(16388),
        num_inodes: Some(1),
    }
    .encode_length_delimited_to_vec();
    inodes.extend(
        fs::i_node_section::INode {
            r#type: 2,
            id: 16385,
            name: Some(vec![]),
            directory: Some(fs::i_node_section::INodeDirectory {
                permission: Some(permission),
                ns_quota: quota.then_some(100),
                ..Default::default()
            }),
            ..Default::default()
        }
        .encode_length_delimited_to_vec(),
    );
    let sections = vec![
        (
            "NS_INFO",
            fs::NameSystemSection {
                namespace_id: Some(42),
                transaction_id: Some(txid),
                last_allocated_block_id: Some(1073741824),
                genstamp_v1: Some(1000),
                genstamp_v2: Some(1000),
                genstamp_v1_limit: Some(1000),
                ..Default::default()
            }
            .encode_length_delimited_to_vec(),
        ),
        ("STRING_TABLE", strings),
        ("INODE", inodes),
        ("INODE_DIR", vec![]),
    ];
    let mut data = b"HDFSIMG1".to_vec();
    let mut indexes = Vec::new();
    for (name, bytes) in sections {
        indexes.push(fs::file_summary::Section {
            name: Some(name.into()),
            offset: Some(data.len() as u64),
            length: Some(bytes.len() as u64),
        });
        data.extend(bytes);
    }
    let summary = fs::FileSummary {
        ondisk_version: 1,
        layout_version: (-67i32) as u32,
        codec: None,
        sections: indexes,
    }
    .encode_length_delimited_to_vec();
    let len = summary.len() as u32;
    data.extend(summary);
    data.extend(len.to_be_bytes());
    data
}
fn version() -> &'static [u8] {
    b"# Hadoop NameNode VERSION\nstorageType=NAME_NODE\nclusterID=CID-real\nnamespaceID=42\nblockpoolID=BP-original\nlayoutVersion=-67\ncTime=0\n"
}
fn write_image(path: &std::path::Path, bytes: &[u8]) {
    std::fs::write(path, bytes).unwrap();
    let digest = md5::Md5::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>();
    let mut checksum = path.as_os_str().to_os_string();
    checksum.push(".md5");
    std::fs::write(
        checksum,
        format!(
            "{} *{}\n",
            digest,
            path.file_name().unwrap().to_str().unwrap()
        ),
    )
    .unwrap();
}
fn image_with_defaults_and_codec(bytes: &[u8], codec: Option<&str>) -> Vec<u8> {
    use std::io::Write;
    let length = u32::from_be_bytes(bytes[bytes.len() - 4..].try_into().unwrap()) as usize;
    let mut summary =
        fs::FileSummary::decode_length_delimited(&bytes[bytes.len() - 4 - length..bytes.len() - 4])
            .unwrap();
    let mut parts: Vec<_> = summary
        .sections
        .iter()
        .map(|s| {
            (
                s.name.clone().unwrap(),
                bytes[s.offset.unwrap() as usize..(s.offset.unwrap() + s.length.unwrap()) as usize]
                    .to_vec(),
            )
        })
        .collect();
    parts.push((
        "ERASURE_CODING".into(),
        fs::ErasureCodingSection {
            policies: (1..=5)
                .map(|id| hdfs::ErasureCodingPolicyProto {
                    id,
                    name: None,
                    schema: None,
                    cell_size: None,
                    state: Some(1),
                })
                .collect(),
        }
        .encode_length_delimited_to_vec(),
    ));
    parts.push((
        "CACHE_MANAGER".into(),
        fs::CacheManagerSection {
            next_directive_id: 1,
            num_pools: 0,
            num_directives: 0,
        }
        .encode_length_delimited_to_vec(),
    ));
    let mut out = b"HDFSIMG1".to_vec();
    summary.sections.clear();
    summary.codec = codec.map(str::to_owned);
    for (name, mut payload) in parts {
        if let Some(codec) = codec {
            payload = if codec.ends_with("GzipCodec") {
                let mut e =
                    flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
                e.write_all(&payload).unwrap();
                e.finish().unwrap()
            } else {
                let mut e =
                    flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
                e.write_all(&payload).unwrap();
                e.finish().unwrap()
            };
        }
        summary.sections.push(fs::file_summary::Section {
            name: Some(name),
            offset: Some(out.len() as u64),
            length: Some(payload.len() as u64),
        });
        out.extend(payload);
    }
    let raw = summary.encode_length_delimited_to_vec();
    let len = raw.len() as u32;
    out.extend(raw);
    out.extend(len.to_be_bytes());
    out
}
#[test]
fn default_ec_cache_and_compressed_images_convert_without_schema_changes() {
    for codec in [
        None,
        Some("org.apache.hadoop.io.compress.GzipCodec"),
        Some("org.apache.hadoop.io.compress.DefaultCodec"),
    ] {
        let t = Temp::new();
        let (ip, vp, ep) = inputs(&t, 23, Some(&upstream_range(25, 30)));
        let bytes = image_with_defaults_and_codec(&image(23, false), codec);
        write_image(&ip, &bytes);
        let snapshot = migrate(&ip, &vp, &ep).unwrap();
        assert_eq!(snapshot.transaction_id, 31);
        assert!(snapshot.entries.iter().any(|e| e.path == "/file_create"));
        let output = t.0.join("compressed.migration");
        snapshot.save(&output).unwrap();
        assert_eq!(MigrationSnapshot::load(output).unwrap(), snapshot);
    }
}
#[test]
fn image_checksum_is_required_and_detects_structurally_valid_corruption() {
    let t = Temp::new();
    let (ip, vp, ep) = inputs(&t, 23, None);
    let mut changed = image(23, false);
    let position = changed.windows(4).position(|b| b == b"root").unwrap();
    changed[position..position + 4].copy_from_slice(b"evil");
    assert!(Image::parse_for_migration(&changed).is_ok());
    std::fs::write(&ip, changed).unwrap();
    assert!(
        migrate(&ip, &vp, &ep)
            .unwrap_err()
            .to_string()
            .contains("MD5")
    );
    std::fs::remove_file(t.0.join("fsimage.md5")).unwrap();
    assert!(migrate(ip, vp, &ep).is_err());
}
fn frame(code: u8, txid: u64, payload: &[u8]) -> Vec<u8> {
    let mut b = vec![code];
    b.extend((12u32 + payload.len() as u32).to_be_bytes());
    b.extend(txid.to_be_bytes());
    b.extend(payload);
    let crc = crc32fast::hash(&b);
    b.extend(crc.to_be_bytes());
    b
}
fn upstream_range(first: u64, last: u64) -> Vec<u8> {
    let raw = include_bytes!("fixtures/upstream-editsStored.bin");
    let mut out = raw[..8].to_vec();
    out.extend(frame(24, first - 1, &[]));
    let mut p = 8;
    while p < raw.len() && raw[p] != 255 {
        let n = u32::from_be_bytes(raw[p + 1..p + 5].try_into().unwrap()) as usize + 5;
        let txid = u64::from_be_bytes(raw[p + 5..p + 13].try_into().unwrap());
        if (first..=last).contains(&txid) {
            out.extend(&raw[p..p + n]);
        }
        p += n;
    }
    out.extend(frame(23, last + 1, &[]));
    out
}
fn inputs(temp: &Temp, txid: u64, edits: Option<&[u8]>) -> (PathBuf, PathBuf, Vec<PathBuf>) {
    let image_path = temp.0.join("fsimage");
    let version_path = temp.0.join("VERSION");
    write_image(&image_path, &image(txid, false));
    std::fs::write(&version_path, version()).unwrap();
    let paths = if let Some(edits) = edits {
        let p = temp.0.join("edits");
        std::fs::write(&p, edits).unwrap();
        vec![p]
    } else {
        vec![]
    };
    (image_path, version_path, paths)
}
#[test]
fn original_append_and_symlink_records_are_replayed() {
    let t = Temp::new();
    let (ip, vp, ep) = inputs(&t, 2, Some(&upstream_range(4, 7)));
    write_image(&ip, &image_with_watermark(image(2, false), 16385));
    let snapshot = migrate(&ip, &vp, &ep).unwrap();
    let file = snapshot
        .entries
        .iter()
        .find(|e| e.path == "/file_create")
        .unwrap();
    assert_eq!(file.id, 16386);
    assert_eq!(file.modification_time, Some(1512607197516));
    assert_eq!(snapshot.transaction_id, 8);
    let t = Temp::new();
    let (ip, vp, ep) = inputs(&t, 75, Some(&upstream_range(77, 77)));
    let snapshot = migrate(ip, vp, &ep).unwrap();
    let link = snapshot
        .entries
        .iter()
        .find(|e| e.path == "/file_symlink")
        .unwrap();
    assert_eq!(link.id, 16394);
    assert_eq!(link.kind, "symlink");
    assert_eq!(link.symlink_target.as_deref(), Some("/file_concat_target"));
    assert_eq!(link.mode, "0777");
}
#[test]
fn acl_masks_and_binary_xattrs_roundtrip_and_invalid_metadata_is_rejected() {
    use hadoop_fsimage::AclEntry;
    let t = Temp::new();
    let (ip, vp, _) = inputs(&t, 23, None);
    let mut snapshot = migrate(ip, vp, &[]).unwrap();
    let root = &mut snapshot.entries[0];
    root.mode = "0750".into();
    root.acl = [
        (0, None, 7),
        (0, Some("bob"), 7),
        (1, None, 7),
        (2, None, 5),
        (3, None, 0),
    ]
    .into_iter()
    .map(|(kind, name, permissions)| AclEntry {
        scope: 0,
        kind,
        name: name.map(str::to_owned),
        permissions,
    })
    .collect();
    root.xattrs.insert("user.binary".into(), vec![0, 255, 1]);
    root.xattrs.insert("trusted.empty".into(), vec![]);
    let output = t.0.join("permissions.migration");
    snapshot.save(&output).unwrap();
    assert_eq!(MigrationSnapshot::load(output).unwrap(), snapshot);
    let valid = snapshot.clone();
    snapshot.entries[0].mode = "0770".into();
    assert!(snapshot.validate().is_err());
    snapshot = valid.clone();
    let duplicate = snapshot.entries[0].acl[0].clone();
    snapshot.entries[0].acl.push(duplicate);
    assert!(snapshot.validate().is_err());
    snapshot = valid;
    snapshot.entries[0]
        .xattrs
        .insert("system.hdfs.ec.policy".into(), vec![1]);
    assert!(snapshot.validate().is_err());
}
#[test]
fn original_hadoop_attribute_records_convert_persist_and_verify() {
    let t = Temp::new();
    let (ip, vp, ep) = inputs(&t, 23, Some(&upstream_range(25, 30)));
    let migrated = migrate(ip, vp, &ep).unwrap();
    assert_eq!(migrated.transaction_id, 31);
    assert_eq!(migrated.last_inode_id, 16389);
    assert_eq!(migrated.last_allocated_block_id, 1073741824);
    let f = migrated
        .entries
        .iter()
        .find(|e| e.path == "/file_create")
        .unwrap();
    assert_eq!(f.id, 16389);
    assert_eq!(f.owner, "newOwner");
    assert_eq!(f.group, "supergroup");
    assert_eq!(f.mode, "0777");
    assert_eq!(f.replication, Some(1));
    assert_eq!(f.modification_time, Some(1285195527000));
    let output = t.0.join("migration.snapshot");
    migrated.save(&output).unwrap();
    assert_eq!(MigrationSnapshot::load(&output).unwrap(), migrated);
    assert!(migrated.save(&output).is_err());
    let mut bytes = std::fs::read(&output).unwrap();
    let n = bytes.len();
    bytes[n - 1] ^= 1;
    std::fs::write(&output, bytes).unwrap();
    assert!(MigrationSnapshot::load(output).is_err());
}
#[test]
fn original_hadoop_compact_blocks_replay_without_allocator_reuse() {
    let t = Temp::new();
    let (ip, vp, ep) = inputs(&t, 6, Some(&upstream_range(8, 14)));
    // These original records allocate inode 16387; the image high watermark is 16386.
    let mut bytes = image(6, false);
    let parsed = Image::parse(&bytes).unwrap();
    assert_eq!(parsed.last_inode_id, 16388);
    // Rewrite just the test image header using its protobuf sections, preserving format.
    // The dedicated image builder below takes its watermark from a byte-safe message re-encode.
    bytes = image_with_watermark(bytes, 16386);
    write_image(&ip, &bytes);
    let s = migrate(ip, vp, &ep).unwrap();
    assert_eq!(s.transaction_id, 15);
    assert_eq!(s.last_allocated_block_id, 1073741825);
    assert_eq!(s.generation_stamp_v2, 1001);
    let e = s
        .entries
        .iter()
        .find(|e| e.path == "/update_blocks")
        .unwrap();
    assert_eq!(e.id, 16387);
    assert_eq!(e.size, 0);
    assert!(e.blocks.is_empty());
}
fn image_with_watermark(mut bytes: Vec<u8>, watermark: u64) -> Vec<u8> {
    // All values here fit the same varint width (three bytes).
    let old = fs::INodeSection {
        last_inode_id: Some(16388),
        num_inodes: Some(1),
    }
    .encode_length_delimited_to_vec();
    let new = fs::INodeSection {
        last_inode_id: Some(watermark),
        num_inodes: Some(1),
    }
    .encode_length_delimited_to_vec();
    assert_eq!(old.len(), new.len());
    let pos = bytes.windows(old.len()).position(|p| p == old).unwrap();
    bytes[pos..pos + old.len()].copy_from_slice(&new);
    bytes
}
#[test]
fn original_acl_and_xattr_edits_preserve_mask_and_roll_back_invalid_namespace() {
    let t = Temp::new();
    let (ip, vp, ep) = inputs(&t, 32, Some(&upstream_range(34, 44)));
    let mut s = migrate(ip, vp, &ep).unwrap();
    // Simulate a checkpoint at tx91 with the original replicated file.
    s.transaction_id = 91;
    let log = t.0.join("attrs");
    std::fs::write(&log, upstream_range(93, 96)).unwrap();
    hadoop_migration::edits::replay(&mut s, std::slice::from_ref(&log)).unwrap();
    let f = s
        .entries
        .iter()
        .find(|e| e.path == "/file_concat_target")
        .unwrap();
    assert_eq!(s.transaction_id, 97);
    assert_eq!(f.mode, "0660");
    assert_eq!(f.acl.len(), 5);
    assert_eq!(f.acl[1].name.as_deref(), Some("user"));
    assert_eq!(f.acl[2].permissions, 2);
    assert_eq!(f.acl[3].permissions, 6);
    assert_eq!(f.xattrs.len(), 1);
    assert_eq!(f.xattrs["user.a1"], b"123");
    let mut input = upstream_range(93, 96);
    let offset = input
        .windows(6)
        .position(|s| s == [8, 0, 18, 2, b'a', b'2'])
        .unwrap();
    input[offset + 1] = 2;
    let mut pos = 8;
    while pos < input.len() {
        let n = u32::from_be_bytes(input[pos + 1..pos + 5].try_into().unwrap()) as usize + 5;
        if pos <= offset && offset < pos + n {
            let crc = crc32fast::hash(&input[pos..pos + n - 4]);
            input[pos + n - 4..pos + n].copy_from_slice(&crc.to_be_bytes());
            break;
        }
        pos += n;
    }
    std::fs::write(&log, input).unwrap();
    s.transaction_id = 91;
    let f = s
        .entries
        .iter_mut()
        .find(|e| e.path == "/file_concat_target")
        .unwrap();
    f.acl.clear();
    f.xattrs.clear();
    let before = s.clone();
    let err = hadoop_migration::edits::replay(&mut s, &[log]).unwrap_err();
    assert!(err.to_string().contains("unsupported xattr namespace"));
    assert_eq!(s, before);
}
#[test]
fn original_hadoop_three_block_file_preserves_ids_lengths_and_generations() {
    let t = Temp::new();
    let (ip, vp, ep) = inputs(&t, 32, Some(&upstream_range(34, 44)));
    let s = migrate(ip, vp, &ep).unwrap();
    let file = s
        .entries
        .iter()
        .find(|e| e.path == "/file_concat_target")
        .unwrap();
    assert_eq!(file.size, 1536);
    assert_eq!(
        file.blocks
            .iter()
            .map(|b| (b.id, b.generation_stamp, b.bytes))
            .collect::<Vec<_>>(),
        vec![
            (1073741826, 1002, 512),
            (1073741827, 1003, 512),
            (1073741828, 1004, 512)
        ]
    );
    assert_eq!(s.last_allocated_block_id, 1073741828);
    assert_eq!(s.generation_stamp_v2, 1004);
}
#[test]
fn corruption_missing_txids_and_unknown_ops_leave_no_artifact() {
    let t = Temp::new();
    let mut log = upstream_range(25, 30);
    log[35] ^= 1;
    let (ip, vp, ep) = inputs(&t, 23, Some(&log));
    assert!(migrate(&ip, &vp, &ep).is_err());
    std::fs::write(&ep[0], upstream_range(25, 30)).unwrap();
    write_image(&ip, &image(22, false));
    assert!(migrate(&ip, &vp, &ep).is_err());
    write_image(&ip, &image(0, false));
    std::fs::write(&ep[0], include_bytes!("fixtures/upstream-editsStored.bin")).unwrap();
    assert!(migrate(&ip, &vp, &ep).is_err());
    assert!(!t.0.join("migration.snapshot").exists());
}
#[test]
fn replay_failure_is_transactional_after_a_valid_create() {
    let t = Temp::new();
    let (ip, vp, _) = inputs(&t, 23, None);
    let mut snapshot = migrate(ip, vp, &[]).unwrap();
    let original = snapshot.clone();
    let mut bytes = upstream_range(25, 25);
    bytes.truncate(bytes.len() - 17);
    bytes.extend(frame(250, 26, &[]));
    bytes.extend(frame(23, 27, &[]));
    let path = t.0.join("unsupported-edits");
    std::fs::write(&path, bytes).unwrap();
    assert!(hadoop_migration::edits::replay(&mut snapshot, &[path]).is_err());
    assert_eq!(snapshot, original);
}
#[test]
fn command_converts_and_verifies_a_durable_artifact() {
    let t = Temp::new();
    let (ip, vp, ep) = inputs(&t, 23, Some(&upstream_range(25, 30)));
    let output = t.0.join("cli.migration");
    let result = std::process::Command::new(env!("CARGO_BIN_EXE_hdfs-migrate"))
        .arg("--image")
        .arg(ip)
        .arg("--version")
        .arg(vp)
        .arg("--edits")
        .arg(&ep[0])
        .arg("--output")
        .arg(&output)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert!(String::from_utf8_lossy(&result.stdout).contains("verified txid=31"));
    let verify = std::process::Command::new(env!("CARGO_BIN_EXE_hdfs-migrate"))
        .arg("--verify")
        .arg(output)
        .output()
        .unwrap();
    assert!(verify.status.success());
}
#[test]
fn viewer_can_list_quota_image_but_migration_rejects_loss() {
    let bytes = image(0, true);
    assert!(Image::parse(&bytes).is_ok());
    assert!(Image::parse_for_migration(&bytes).is_err());
}
#[test]
fn wrong_version_identity_and_unknown_properties_are_rejected() {
    let t = Temp::new();
    let (ip, vp, ep) = inputs(&t, 23, None);
    let wrong = String::from_utf8(version().to_vec())
        .unwrap()
        .replace("namespaceID=42", "namespaceID=43");
    std::fs::write(&vp, wrong).unwrap();
    assert!(migrate(ip, &vp, &ep).is_err());
    assert!(hadoop_migration::parse_version(b"unknown=1").is_err());
}
