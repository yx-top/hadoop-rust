use hadoop_fsimage::{Image, fs, hdfs};
use prost::Message;
fn delimited<M: Message>(m: &M) -> Vec<u8> {
    m.encode_length_delimited_to_vec()
}
const GZIP: &str = "org.apache.hadoop.io.compress.GzipCodec";
const ZLIB: &str = "org.apache.hadoop.io.compress.DefaultCodec";
fn compressed(parts: Vec<(String, Vec<u8>)>, codec: &str) -> Vec<(String, Vec<u8>)> {
    use std::io::Write;
    parts
        .into_iter()
        .map(|(name, raw)| {
            let encoded = if codec == GZIP {
                let mut encoder =
                    flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
                encoder.write_all(&raw).unwrap();
                encoder.finish().unwrap()
            } else {
                let mut encoder =
                    flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
                encoder.write_all(&raw).unwrap();
                encoder.finish().unwrap()
            };
            (name, encoded)
        })
        .collect()
}
fn default_policies(expanded: bool) -> Vec<hdfs::ErasureCodingPolicyProto> {
    [
        (1, "RS-6-3-1024k", "rs", 6, 3),
        (2, "RS-3-2-1024k", "rs", 3, 2),
        (3, "RS-LEGACY-6-3-1024k", "rs-legacy", 6, 3),
        (4, "XOR-2-1-1024k", "xor", 2, 1),
        (5, "RS-10-4-1024k", "rs", 10, 4),
    ]
    .into_iter()
    .map(
        |(id, name, codec, data, parity)| hdfs::ErasureCodingPolicyProto {
            id,
            name: expanded.then(|| name.into()),
            cell_size: expanded.then_some(1024 * 1024),
            schema: expanded.then(|| hdfs::EcSchemaProto {
                codec_name: codec.into(),
                data_units: data,
                parity_units: parity,
                options: vec![],
            }),
            state: Some(1),
        },
    )
    .collect()
}
#[test]
fn default_ec_registry_and_empty_cache_are_safe_in_strict_mode() {
    for expanded in [false, true] {
        let mut parts = sections(nodes(), 0);
        parts.push((
            "ERASURE_CODING".into(),
            delimited(&fs::ErasureCodingSection {
                policies: default_policies(expanded),
            }),
        ));
        parts.push((
            "CACHE_MANAGER".into(),
            delimited(&fs::CacheManagerSection {
                next_directive_id: 1,
                num_pools: 0,
                num_directives: 0,
            }),
        ));
        assert!(Image::parse_for_migration(&image(parts, None, -67)).is_ok());
    }
    for invalid in 0..6 {
        let mut policies = default_policies(true);
        match invalid {
            0 => policies[0].cell_size = Some(512),
            1 => policies[1].state = Some(2),
            2 => policies[4].id = 64,
            3 => policies[0].schema.as_mut().unwrap().data_units = 7,
            4 => policies[4].id = 1,
            _ => policies[0].state = None,
        }
        let mut parts = sections(nodes(), 0);
        parts.push((
            "ERASURE_CODING".into(),
            delimited(&fs::ErasureCodingSection { policies }),
        ));
        assert!(Image::parse_for_migration(&image(parts, None, -67)).is_err());
    }
    for (next, pools, directives) in [(0, 0, 0), (1, 1, 0), (1, 0, 1)] {
        let mut parts = sections(nodes(), 0);
        parts.push((
            "CACHE_MANAGER".into(),
            delimited(&fs::CacheManagerSection {
                next_directive_id: next,
                num_pools: pools,
                num_directives: directives,
            }),
        ));
        assert!(Image::parse_for_migration(&image(parts, None, -67)).is_err());
    }
}
fn permission_sections(mask: u32) -> Vec<(String, Vec<u8>)> {
    let mut n = nodes();
    n[2].file.as_mut().unwrap().acl = Some(fs::i_node_section::AclFeatureProto {
        entries: vec![(3 << 6) | 7, (1 << 3) | 4],
    });
    n[2].file.as_mut().unwrap().x_attrs = Some(fs::i_node_section::XAttrFeatureProto {
        x_attrs: vec![
            fs::i_node_section::XAttrCompactProto {
                name: 4 << 6,
                value: Some(vec![0, 255, 1]),
            },
            fs::i_node_section::XAttrCompactProto {
                name: (1 << 30) | (5 << 6),
                value: None,
            },
        ],
    });
    n[1].directory.as_mut().unwrap().acl = Some(fs::i_node_section::AclFeatureProto {
        entries: vec![
            (1 << 5) | 7,
            (1 << 5) | (1 << 3) | 4,
            (1 << 5) | (2 << 3) | 4,
            (1 << 5) | (3 << 3),
            (3 << 6) | (1 << 5) | 7,
        ],
    });
    let mut parts = sections(n, mask);
    let raw = &mut parts.iter_mut().find(|s| s.0 == "STRING_TABLE").unwrap().1;
    let mut input = raw.as_slice();
    let mut header = fs::StringTableSection::decode_length_delimited(&mut input).unwrap();
    header.num_entry = Some(5);
    let mut replacement = header.encode_length_delimited_to_vec();
    replacement.extend(input);
    for (id, name, kind) in [(3, "bob", 1), (4, "flag", 3), (5, "audit", 3)] {
        replacement.extend(
            fs::string_table_section::Entry {
                id: Some(if mask == 0 {
                    id
                } else {
                    id | (kind << (32 - mask))
                }),
                str: Some(name.into()),
            }
            .encode_length_delimited_to_vec(),
        );
    }
    *raw = replacement;
    parts
}
#[test]
fn compressed_acl_and_user_trusted_xattrs_preserve_masks_and_defaults() {
    for mask in [0, 3] {
        let parts = permission_sections(mask);
        let parsed = Image::parse_for_migration(&image(parts, None, -67)).unwrap();
        let file = parsed.entries.iter().find(|e| e.kind == "file").unwrap();
        assert_eq!(file.mode, "0640");
        assert!(file.acl.iter().any(|e| e.scope == 0
            && e.kind == 0
            && e.name.as_deref() == Some("bob")
            && e.permissions == 7));
        assert!(
            file.acl
                .iter()
                .any(|e| e.scope == 0 && e.kind == 2 && e.permissions == 4)
        );
        assert_eq!(file.xattrs["user.flag"], [0, 255, 1]);
        assert!(file.xattrs["trusted.audit"].is_empty());
        let dir = parsed.entries.iter().find(|e| e.path == "/data").unwrap();
        assert_eq!(dir.acl.iter().filter(|e| e.scope == 1).count(), 5);
        assert!(
            dir.acl
                .iter()
                .any(|e| e.scope == 1 && e.kind == 2 && e.permissions == 4)
        );
    }
}
#[test]
fn permission_metadata_unknown_namespaces_and_malformed_acl_fail_closed() {
    for value in [
        (2 << 30) | (1 << 6),
        (3 << 30) | (1 << 6),
        (1 << 6) | 32,
        (1 << 6) | 1,
    ] {
        let mut n = nodes();
        n[2].file.as_mut().unwrap().x_attrs = Some(fs::i_node_section::XAttrFeatureProto {
            x_attrs: vec![fs::i_node_section::XAttrCompactProto {
                name: value,
                value: Some(vec![]),
            }],
        });
        assert!(Image::parse_for_migration(&image(sections(n, 0), None, -67)).is_err());
    }
    for acl in [
        vec![(1 << 6) | 7],
        vec![(1 << 3) | 4, (1 << 3) | 5],
        vec![(1 << 5) | 7],
        vec![(99 << 6) | 7, (1 << 3) | 4],
    ] {
        let mut n = nodes();
        n[2].file.as_mut().unwrap().acl =
            Some(fs::i_node_section::AclFeatureProto { entries: acl });
        assert!(Image::parse_for_migration(&image(sections(n, 0), None, -67)).is_err());
    }
}
#[test]
fn gzip_and_zlib_sections_round_trip_with_cumulative_limit() {
    for codec in [GZIP, ZLIB] {
        let parts = sections(nodes(), 0);
        let total = parts.iter().map(|(_, b)| b.len()).sum();
        let expected = Image::parse_for_migration(&image(parts.clone(), None, -67)).unwrap();
        let bytes = image(compressed(parts, codec), Some(codec.into()), -67);
        let parsed = Image::parse_for_migration_with_limit(&bytes, total).unwrap();
        assert_eq!(parsed.entries, expected.entries);
        assert!(Image::parse_for_migration_with_limit(&bytes, total - 1).is_err());
    }
}
#[test]
fn corrupt_truncated_trailing_and_concatenated_compression_is_rejected() {
    for codec in [GZIP, ZLIB] {
        for alteration in 0..4 {
            let mut parts = compressed(sections(nodes(), 0), codec);
            let data = &mut parts[0].1;
            match alteration {
                0 => {
                    let last = data.len() - 1;
                    data[last] ^= 1;
                }
                1 => {
                    data.pop();
                }
                2 => data.push(0),
                _ => data.extend(data.clone()),
            }
            assert!(Image::parse_for_migration(&image(parts, Some(codec.into()), -67)).is_err());
        }
    }
}
#[test]
fn decompression_bomb_stops_before_metadata_parsing() {
    for codec in [GZIP, ZLIB] {
        let mut parts = sections(nodes(), 0);
        parts.push(("INODE_REFERENCE".into(), vec![0; 64 * 1024]));
        let bytes = image(compressed(parts, codec), Some(codec.into()), -67);
        let error = Image::parse_for_migration_with_limit(&bytes, 1024)
            .unwrap_err()
            .to_string();
        assert!(error.contains("decompressed size limit"), "{error}");
    }
}
fn nodes() -> Vec<fs::i_node_section::INode> {
    let permission = (1u64 << 40) | (2u64 << 16) | 0o755;
    vec![
        fs::i_node_section::INode {
            r#type: 2,
            id: 16385,
            name: Some(vec![]),
            directory: Some(fs::i_node_section::INodeDirectory {
                permission: Some(permission),
                ..Default::default()
            }),
            ..Default::default()
        },
        fs::i_node_section::INode {
            r#type: 2,
            id: 16386,
            name: Some(b"data".to_vec()),
            directory: Some(fs::i_node_section::INodeDirectory {
                permission: Some(permission),
                ..Default::default()
            }),
            ..Default::default()
        },
        fs::i_node_section::INode {
            r#type: 1,
            id: 16387,
            name: Some(b"file.txt".to_vec()),
            file: Some(fs::i_node_section::INodeFile {
                replication: Some(3),
                permission: Some((permission & !0xffff) | 0o640),
                preferred_block_size: Some(128 * 1024 * 1024),
                blocks: vec![hdfs::BlockProto {
                    block_id: 123,
                    gen_stamp: 55,
                    num_bytes: Some(7),
                }],
                ..Default::default()
            }),
            ..Default::default()
        },
    ]
}
fn sections(nodes: Vec<fs::i_node_section::INode>, mask: u32) -> Vec<(String, Vec<u8>)> {
    let mut strings = delimited(&fs::StringTableSection {
        num_entry: Some(2),
        mask_bits: Some(mask),
    });
    for (id, s) in [
        (if mask == 0 { 1 } else { 1 | (1 << 29) }, "alice"),
        (if mask == 0 { 2 } else { 2 | (2 << 29) }, "supergroup"),
    ] {
        strings.extend(delimited(&fs::string_table_section::Entry {
            id: Some(id),
            str: Some(s.into()),
        }));
    }
    let mut inodes = delimited(&fs::INodeSection {
        last_inode_id: Some(16387),
        num_inodes: Some(nodes.len() as u64),
    });
    for n in nodes {
        inodes.extend(delimited(&n));
    }
    let mut dirs = delimited(&fs::i_node_directory_section::DirEntry {
        parent: Some(16385),
        children: vec![16386],
        ref_children: vec![],
    });
    dirs.extend(delimited(&fs::i_node_directory_section::DirEntry {
        parent: Some(16386),
        children: vec![16387],
        ref_children: vec![],
    }));
    vec![
        (
            "NS_INFO".into(),
            delimited(&fs::NameSystemSection {
                namespace_id: Some(42),
                transaction_id: Some(99),
                last_allocated_block_id: Some(123),
                genstamp_v1: Some(1000),
                genstamp_v2: Some(1000),
                genstamp_v1_limit: Some(1000),
                ..Default::default()
            }),
        ),
        ("STRING_TABLE".into(), strings),
        ("INODE".into(), inodes),
        ("INODE_DIR".into(), dirs),
    ]
}
fn image(sections: Vec<(String, Vec<u8>)>, codec: Option<String>, layout: i32) -> Vec<u8> {
    let mut bytes = b"HDFSIMG1".to_vec();
    let mut summary = fs::FileSummary {
        ondisk_version: 1,
        layout_version: layout as u32,
        codec,
        sections: vec![],
    };
    for (name, data) in sections {
        summary.sections.push(fs::file_summary::Section {
            name: Some(name),
            length: Some(data.len() as u64),
            offset: Some(bytes.len() as u64),
        });
        bytes.extend(data);
    }
    let raw = delimited(&summary);
    bytes.extend(&raw);
    bytes.extend((raw.len() as u32).to_be_bytes());
    bytes
}
#[test]
fn real_wire_format_basic_namespace() {
    for mask in [0, 3] {
        let bytes = image(sections(nodes(), mask), None, -67);
        let parsed = Image::parse(&bytes).unwrap();
        assert_eq!(parsed.entries.len(), 3);
        assert_eq!(parsed.transaction_id, Some(99));
        let file = &parsed.entries[2];
        assert_eq!(file.path, "/data/file.txt");
        assert_eq!(file.owner, "alice");
        assert_eq!(file.group, "supergroup");
        assert_eq!(file.mode, "0640");
        assert_eq!(file.size, 7);
        assert_eq!(file.blocks[0].id, 123);
        assert_eq!(file.replication, Some(3));
        assert!(serde_json::to_string(&parsed).unwrap().contains("file.txt"));
    }
}
#[test]
fn rejects_versions_codecs_unknown_sections_and_truncation() {
    let mut cases = vec![
        image(
            sections(nodes(), 0),
            Some("org.apache.hadoop.io.compress.GzipCodec".into()),
            -67,
        ),
        image(sections(nodes(), 0), None, -66),
        image(vec![("UNKNOWN".into(), vec![])], None, -67),
        b"invalid".to_vec(),
    ];
    let mut bad = image(sections(nodes(), 0), None, -67);
    bad.truncate(bad.len() - 2);
    cases.push(bad);
    for bytes in cases {
        assert!(Image::parse(&bytes).is_err());
    }
}
#[test]
fn rejects_unsupported_semantics() {
    let mut n = nodes();
    n[2].file.as_mut().unwrap().block_type = Some(1);
    assert!(Image::parse(&image(sections(n, 0), None, -67)).is_err());
    let mut n = nodes();
    n[2].file.as_mut().unwrap().acl = Some(fs::i_node_section::AclFeatureProto {
        entries: vec![0xc0000000],
    });
    assert!(Image::parse(&image(sections(n, 0), None, -67)).is_err());
    let mut s = sections(nodes(), 0);
    s.push(("INODE_REFERENCE".into(), vec![0]));
    assert!(Image::parse(&image(s, None, -67)).is_err());
}
#[test]
fn rejects_invalid_namespace_graph() {
    let mut n = nodes();
    n[2].name = Some(b"../bad".to_vec());
    assert!(Image::parse(&image(sections(n, 0), None, -67)).is_err());
    let mut s = sections(nodes(), 0);
    s.iter_mut().find(|s| s.0 == "INODE_DIR").unwrap().1 =
        delimited(&fs::i_node_directory_section::DirEntry {
            parent: Some(16385),
            children: vec![99999],
            ref_children: vec![],
        });
    assert!(Image::parse(&image(s, None, -67)).is_err());
    let mut n = nodes();
    n[2].file.as_mut().unwrap().permission = Some((99u64 << 40) | (2u64 << 16) | 0o644);
    assert!(Image::parse(&image(sections(n, 0), None, -67)).is_err());
}
fn rewrite_summary(mut bytes: Vec<u8>, change: impl FnOnce(&mut fs::FileSummary)) -> Vec<u8> {
    let len = u32::from_be_bytes(bytes[bytes.len() - 4..].try_into().unwrap()) as usize;
    let start = bytes.len() - 4 - len;
    let mut summary =
        fs::FileSummary::decode_length_delimited(&bytes[start..bytes.len() - 4]).unwrap();
    change(&mut summary);
    bytes.truncate(start);
    let s = delimited(&summary);
    bytes.extend(&s);
    bytes.extend((s.len() as u32).to_be_bytes());
    bytes
}
#[test]
fn rejects_invalid_ranges_and_summary_version() {
    let basic = image(sections(nodes(), 0), None, -67);
    for bad in [
        rewrite_summary(basic.clone(), |s| s.ondisk_version = 2),
        rewrite_summary(basic.clone(), |s| s.sections[1].offset = Some(8)),
        rewrite_summary(basic.clone(), |s| s.sections[0].length = Some(u64::MAX)),
        rewrite_summary(basic, |s| s.sections.push(s.sections[0].clone())),
    ] {
        assert!(Image::parse(&bad).is_err());
    }
}
#[test]
fn rejects_unknown_protobuf_fields() {
    let mut s = sections(nodes(), 0);
    let ns = &mut s.iter_mut().find(|s| s.0 == "NS_INFO").unwrap().1;
    let mut payload = ns[1..].to_vec();
    payload.extend([0x98, 0x06, 0x01]);
    *ns = vec![payload.len() as u8];
    ns.extend(payload);
    assert!(
        Image::parse(&image(s, None, -67))
            .unwrap_err()
            .to_string()
            .contains("unknown protobuf")
    );
}
#[test]
fn symlinks_and_known_ancillary_sections() {
    let mut n = nodes();
    n[2].r#type = 3;
    n[2].file = None;
    n[2].symlink = Some(fs::i_node_section::INodeSymlink {
        permission: Some((1u64 << 40) | (2u64 << 16) | 0o777),
        target: Some(b"/target".to_vec()),
        ..Default::default()
    });
    let mut s = sections(n, 3);
    s.extend([
        (
            "SNAPSHOT".into(),
            delimited(&fs::SnapshotSection {
                snapshot_counter: Some(0),
                num_snapshots: Some(0),
                snapshottable_dir: vec![],
            }),
        ),
        ("INODE_REFERENCE".into(), vec![]),
        ("SNAPSHOT_DIFF".into(), vec![]),
        ("FILES_UNDERCONSTRUCTION".into(), vec![]),
        (
            "SECRET_MANAGER".into(),
            delimited(&fs::SecretManagerSection {
                num_keys: Some(0),
                num_tokens: Some(0),
                ..Default::default()
            }),
        ),
        (
            "CACHE_MANAGER".into(),
            delimited(&fs::CacheManagerSection {
                next_directive_id: 1,
                num_pools: 0,
                num_directives: 0,
            }),
        ),
        (
            "ERASURE_CODING".into(),
            delimited(&fs::ErasureCodingSection { policies: vec![] }),
        ),
    ]);
    let parsed = Image::parse(&image(s, None, -67)).unwrap();
    assert_eq!(parsed.entries[2].symlink_target.as_deref(), Some("/target"));
    assert_eq!(parsed.ignored_metadata.len(), 3);
}
