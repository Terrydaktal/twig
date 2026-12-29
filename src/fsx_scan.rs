use super::*;

type RecursiveStatsValues = (
    HashMap<OsString, u64>,
    HashMap<OsString, (u64, u64)>,
    Option<u64>,
    Option<(u64, u64)>,
);

#[derive(Default)]
pub(crate) struct RecursiveStats {
    pub(crate) sizes: HashMap<OsString, u64>,
    pub(crate) counts: HashMap<OsString, (u64, u64)>,
    pub(crate) root_size: Option<u64>,
    pub(crate) root_counts: Option<(u64, u64)>,
    /// Failed scan operations, not the number of descendants hidden by them.
    pub(crate) scan_errors: u64,
    pub(crate) top_entries: Option<fsx::scan::TopLevelMetadata>,
}

impl RecursiveStats {
    fn complete((sizes, counts, root_size, root_counts): RecursiveStatsValues) -> Self {
        Self {
            sizes,
            counts,
            root_size,
            root_counts,
            scan_errors: 0,
            top_entries: None,
        }
    }
}

fn configured_scan_threads() -> Option<usize> {
    std::env::var("TWIG_SCAN_THREADS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|value| *value > 0)
}

fn choose_scan_threads(
    configured: Option<usize>,
    filesystem: Option<&str>,
    links: Option<u64>,
    size_listing: bool,
    storage: impl FnOnce() -> fsx::storage::StorageKind,
) -> usize {
    configured.unwrap_or_else(|| {
        // These disk filesystems report two links for a directory without
        // subdirectories. This is a scheduling hint, never a descent filter:
        // a concurrently created child is still fully scanned. Unknown and
        // saturated link counts keep the usual parallel scan.
        if matches!(filesystem, Some("ext2" | "ext3" | "ext4" | "xfs")) && links == Some(2) {
            1
        } else {
            let device = storage();
            let available = std::thread::available_parallelism().map_or(1, usize::from);
            // The physical listing walker issues directory-relative statx calls
            // without sending every descendant through the ordered iterator.
            if size_listing
                && cfg!(any(target_os = "linux", target_os = "android"))
                && device == fsx::storage::StorageKind::Nvme
            {
                available.min(32)
            } else {
                device.scan_threads(available.min(16))
            }
        }
    })
}

/// Only requested-root totals are retained. Overlapping live roots share one
/// walk; hardlink identities remain independent for every requested subtree.
pub(crate) fn collect_recursive_root_stats_checked(
    paths: &[PathBuf],
    dedupe_hardlinks: bool,
    need_sizes: bool,
    need_counts: bool,
) -> HashMap<PathBuf, RecursiveStats> {
    if !need_sizes && !need_counts {
        return HashMap::new();
    }
    let canonical: Vec<_> = paths
        .iter()
        .map(|path| {
            (
                path.clone(),
                fs::canonicalize(path).unwrap_or_else(|_| path.clone()),
            )
        })
        .collect();
    let mut stats = HashMap::new();
    let mut live = Vec::new();
    let ntfs_paths: HashSet<_> = canonical
        .iter()
        .map(|(_, path)| path)
        .filter(|path| is_ntfs_like_filesystem(path))
        .cloned()
        .collect();
    let indexed_paths: Vec<_> = canonical
        .iter()
        .map(|(_, path)| path)
        .filter(|path| !ntfs_paths.contains(*path))
        .cloned()
        .collect();
    let indexed =
        collect_indexed_root_stats(&indexed_paths, need_sizes, need_counts, dedupe_hardlinks);
    let mut seen_paths = HashSet::new();
    for (_, path) in &canonical {
        if !seen_paths.insert(path) {
            continue;
        }
        let value = if ntfs_paths.contains(path) {
            Some(collect_recursive_stats_checked(
                path,
                true,
                dedupe_hardlinks,
                need_sizes,
                need_counts,
            ))
        } else if let Some(indexed) = &indexed {
            indexed.get(path).map(|stats| RecursiveStats {
                root_size: stats.root_size,
                root_counts: stats.root_counts,
                ..RecursiveStats::default()
            })
        } else {
            collect_recursive_stats_from_index(
                path,
                dedupe_hardlinks,
                need_sizes,
                need_counts,
                &mut None,
            )
            .map(|(_, _, root_size, root_counts)| RecursiveStats {
                root_size,
                root_counts,
                ..RecursiveStats::default()
            })
        };
        if let Some(value) = value {
            stats.insert(path.clone(), value);
        } else {
            live.push(path.clone());
        }
    }
    let requests = Arc::new(fsx::hierarchy::PathRequests::new(live));
    #[derive(Default)]
    struct RootTotal {
        bytes: u64,
        dirs: u64,
        files: u64,
        errors: u64,
        overflowed: bool,
        seen_root: bool,
        seen: HashSet<fsx::metadata::HardlinkKey>,
    }
    #[derive(Default)]
    struct RootDelta {
        bytes: u64,
        dirs: u64,
        files: u64,
        errors: u64,
        seen_root: bool,
        overflowed: bool,
        hardlinks: Vec<(fsx::metadata::HardlinkKey, u64)>,
    }
    let totals: Arc<Vec<Mutex<RootTotal>>> =
        Arc::new((0..requests.len()).map(|_| Mutex::default()).collect());
    let report_error = |path: &Path| {
        let mut owner = requests.owner(path);
        while let Some(id) = owner {
            let mut total = totals[id].lock().unwrap();
            total.errors = total.errors.saturating_add(1);
            owner = requests.parent(id);
        }
    };
    // Mixed roots should not force an HDD and an NVMe to use the same pool.
    let configured = configured_scan_threads();
    let mut pools = HashMap::new();
    let mut devices = HashMap::new();
    for (_, root) in requests.roots() {
        let threads = choose_scan_threads(configured, None, None, false, || {
            let Ok(meta) = root.metadata() else {
                return fsx::storage::StorageKind::Unknown;
            };
            *devices
                .entry(meta.dev())
                .or_insert_with(|| fsx::storage::for_device_at(root, meta.dev()))
        });
        let pool = pools.entry(threads).or_insert_with(|| {
            if threads == 1 {
                return None;
            }
            rayon::ThreadPoolBuilder::new()
                .num_threads(threads)
                .build()
                .ok()
                .map(Arc::new)
        });
        let callback_requests = Arc::clone(&requests);
        let callback_totals = Arc::clone(&totals);
        let parallelism = pool.as_ref().map_or(jwalk::Parallelism::Serial, |pool| {
            jwalk::Parallelism::RayonExistingPool {
                pool: Arc::clone(pool),
                busy_timeout: None,
            }
        });
        let walk = WalkDir::new(root)
            .follow_links(false)
            .skip_hidden(false)
            .parallelism(parallelism)
            .process_read_dir(move |depth, directory, _, children| {
                // Stat outside aggregate locks so independent directories can
                // perform their I/O concurrently. Memory is bounded by readdir.
                let directory_owner = callback_requests.owner(directory);
                let mut deltas: HashMap<usize, RootDelta> = HashMap::new();
                for child in children.iter().filter_map(|child| child.as_ref().ok()) {
                    // Files inherit their containing directory's owner. Only
                    // directory/root entries can start a requested subtree.
                    let path =
                        (depth.is_none() || child.file_type().is_dir()).then(|| child.path());
                    let owner = path
                        .as_ref()
                        .and_then(|path| callback_requests.owner(path))
                        .or(directory_owner);
                    let Some(owner) = owner else {
                        continue;
                    };
                    let delta = deltas.entry(owner).or_default();
                    let metadata = if need_sizes {
                        match child.metadata() {
                            Ok(metadata) => Some(fsx::metadata::metadata_snapshot(&metadata)),
                            Err(_) => {
                                delta.errors = delta.errors.saturating_add(1);
                                continue;
                            }
                        }
                    } else {
                        None
                    };
                    let bytes = metadata
                        .as_ref()
                        .map_or(0, |metadata| metadata.allocated_size);
                    let key = metadata
                        .as_ref()
                        .filter(|metadata| {
                            dedupe_hardlinks
                                && metadata.kind != fsx::metadata::EntryKind::Directory
                                && metadata.is_hardlink_candidate()
                        })
                        .and_then(fsx::metadata::MetadataSnapshot::hardlink_key);
                    if let Some(key) = key {
                        delta.hardlinks.push((key, bytes));
                    } else {
                        delta.overflowed |= fsx::overflow::checked_add_u64(&mut delta.bytes, bytes);
                    }
                    if need_counts {
                        let counter = if child.file_type().is_dir() {
                            &mut delta.dirs
                        } else {
                            &mut delta.files
                        };
                        delta.overflowed |= fsx::overflow::checked_add_u64(counter, 1);
                    }
                    delta.seen_root |= path
                        .as_ref()
                        .is_some_and(|path| callback_requests.path(owner) == path);
                }
                for (entry_owner, delta) in deltas {
                    let mut owner = Some(entry_owner);
                    while let Some(id) = owner {
                        let mut total = callback_totals[id].lock().unwrap();
                        total.seen_root |= id == entry_owner && delta.seen_root;
                        total.overflowed |= delta.overflowed;
                        let overflow =
                            fsx::overflow::checked_add_u64(&mut total.bytes, delta.bytes);
                        total.overflowed |= overflow;
                        let overflow = fsx::overflow::checked_add_u64(&mut total.dirs, delta.dirs);
                        total.overflowed |= overflow;
                        let overflow =
                            fsx::overflow::checked_add_u64(&mut total.files, delta.files);
                        total.overflowed |= overflow;
                        total.errors = total.errors.saturating_add(delta.errors);
                        for &(key, bytes) in &delta.hardlinks {
                            if total.seen.insert(key) {
                                let overflow =
                                    fsx::overflow::checked_add_u64(&mut total.bytes, bytes);
                                total.overflowed |= overflow;
                            }
                        }
                        owner = callback_requests.parent(id);
                    }
                }
            });
        for entry in walk {
            match entry {
                Ok(entry) if entry.read_children_error.is_some() => report_error(&entry.path()),
                Err(error) => report_error(error.path().unwrap_or(root)),
                _ => {}
            }
        }
    }
    for (id, path) in requests.paths() {
        let total = totals[id].lock().unwrap();
        // A requested child can still be readable directly when its parent
        // cannot be enumerated. Don't lose that child merely due to batching.
        if !total.seen_root {
            stats.insert(
                path.to_path_buf(),
                collect_recursive_stats_checked(
                    path,
                    true,
                    dedupe_hardlinks,
                    need_sizes,
                    need_counts,
                ),
            );
            continue;
        }
        if total.overflowed {
            eprintln!(
                "twig: warning: one or more filesystem aggregates overflowed u64 and were saturated"
            );
        }
        stats.insert(
            path.to_path_buf(),
            RecursiveStats {
                root_size: need_sizes.then_some(total.bytes),
                root_counts: need_counts.then_some((total.dirs, total.files)),
                scan_errors: total.errors,
                ..RecursiveStats::default()
            },
        );
    }
    canonical
        .into_iter()
        .filter_map(|(path, canonical)| {
            let value = stats.get(&canonical)?;
            Some((
                path,
                RecursiveStats {
                    root_size: value.root_size,
                    root_counts: value.root_counts,
                    scan_errors: value.scan_errors,
                    ..RecursiveStats::default()
                },
            ))
        })
        .collect()
}

#[cfg(feature = "index")]
fn collect_indexed_root_stats(
    paths: &[PathBuf],
    need_sizes: bool,
    need_counts: bool,
    dedupe_hardlinks: bool,
) -> Option<HashMap<PathBuf, RecursiveStats>> {
    fsx::index::query_recursive_roots(paths, dedupe_hardlinks, need_sizes).map(|stats| {
        stats
            .into_iter()
            .map(|(path, stats)| {
                (
                    path,
                    RecursiveStats {
                        root_size: need_sizes.then_some(stats.allocated_size),
                        root_counts: need_counts.then_some((stats.dirs, stats.files)),
                        ..RecursiveStats::default()
                    },
                )
            })
            .collect()
    })
}

#[cfg(not(feature = "index"))]
fn collect_indexed_root_stats(
    _paths: &[PathBuf],
    _need_sizes: bool,
    _need_counts: bool,
    _dedupe_hardlinks: bool,
) -> Option<HashMap<PathBuf, RecursiveStats>> {
    None
}

pub(crate) fn collect_recursive_stats_checked(
    base_path: &Path,
    show_hidden: bool,
    dedupe_hardlinks: bool,
    need_sizes: bool,
    need_counts: bool,
) -> RecursiveStats {
    collect_recursive_listing_inner(
        base_path,
        None,
        show_hidden,
        dedupe_hardlinks,
        need_sizes,
        need_counts,
    )
}

pub(crate) fn collect_recursive_listing_stats_checked(
    base_path: &Path,
    root_metadata: &fs::Metadata,
    show_hidden: bool,
    dedupe_hardlinks: bool,
    need_sizes: bool,
    need_counts: bool,
) -> RecursiveStats {
    collect_recursive_listing_inner(
        base_path,
        Some(root_metadata),
        show_hidden,
        dedupe_hardlinks,
        need_sizes,
        need_counts,
    )
}

fn collect_recursive_listing_inner(
    base_path: &Path,
    prepared_metadata: Option<&fs::Metadata>,
    show_hidden: bool,
    dedupe_hardlinks: bool,
    need_sizes: bool,
    need_counts: bool,
) -> RecursiveStats {
    if !need_sizes && !need_counts {
        return RecursiveStats::default();
    }
    let canonical_base = fs::canonicalize(base_path).unwrap_or_else(|_| base_path.to_path_buf());
    let filesystem = detect_filesystem_type(&canonical_base);
    let ntfs_like = filesystem
        .as_deref()
        .is_some_and(|value| NTFS_FS_TYPES.contains(&value));
    let owned_metadata = prepared_metadata
        .is_none()
        .then(|| fs::symlink_metadata(&canonical_base).ok())
        .flatten();
    let metadata = prepared_metadata.or(owned_metadata.as_ref());
    let mut top_entries = None;
    if show_hidden
        && !ntfs_like
        && let Some(indexed) = collect_recursive_stats_from_prepared_index(
            &canonical_base,
            metadata,
            dedupe_hardlinks,
            need_sizes,
            need_counts,
            &mut top_entries,
        )
    {
        let mut stats = RecursiveStats::complete(indexed);
        stats.top_entries = top_entries;
        return stats;
    }
    if ntfs_like {
        return RecursiveStats::complete(collect_recursive_stats_legacy(
            &canonical_base,
            show_hidden,
            dedupe_hardlinks,
            need_sizes,
            need_counts,
        ));
    }

    let request = fsx::scan::ScanRequest {
        root: canonical_base.clone(),
        size_mode: if need_sizes {
            fsx::scan::SizeMode::Allocated
        } else {
            fsx::scan::SizeMode::None
        },
        count_files: need_counts,
        count_dirs: need_counts,
        hardlinks: if dedupe_hardlinks {
            fsx::scan::HardlinkMode::DeduplicateCandidates
        } else {
            fsx::scan::HardlinkMode::CountEveryEntry
        },
        symlinks: fsx::scan::SymlinkMode::DoNotFollow,
        show_hidden,
        threads: choose_scan_threads(
            configured_scan_threads(),
            filesystem.as_deref(),
            metadata
                .filter(|meta| meta.is_dir())
                .map(fs::Metadata::nlink),
            need_sizes && metadata.is_some_and(std::fs::Metadata::is_dir),
            || {
                metadata.map_or(fsx::storage::StorageKind::Unknown, |meta| {
                    fsx::storage::for_device_at(&canonical_base, meta.dev())
                })
            },
        ),
        ..fsx::scan::ScanRequest::default()
    };
    let snapshot = metadata.map_or_else(
        || fsx::scan::scan_top_level_with_metadata(&request),
        |metadata| fsx::scan::scan_top_level_directory_listing(&request, metadata),
    );
    if snapshot.overflowed {
        eprintln!(
            "twig: warning: one or more filesystem aggregates overflowed u64 and were saturated"
        );
    }
    let mut sizes = HashMap::new();
    let mut counts = HashMap::new();
    for (name, aggregate) in snapshot.children {
        match (need_sizes, need_counts) {
            (true, true) => {
                sizes.insert(name.clone(), aggregate.allocated_size);
                counts.insert(name, (aggregate.dirs.saturating_add(1), aggregate.files));
            }
            (true, false) => {
                sizes.insert(name, aggregate.allocated_size);
            }
            (false, true) => {
                counts.insert(name, (aggregate.dirs.saturating_add(1), aggregate.files));
            }
            (false, false) => {}
        }
    }
    let root_size = if need_sizes {
        Some(snapshot.root.allocated_size)
    } else {
        None
    };
    RecursiveStats {
        sizes,
        counts,
        root_size,
        root_counts: need_counts
            .then(|| (snapshot.root.dirs.saturating_add(1), snapshot.root.files)),
        scan_errors: snapshot.errors,
        top_entries: snapshot.top_entries,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flat_root_scheduling_is_only_an_automatic_known_filesystem_hint() {
        use fsx::storage::StorageKind::{Hdd, Unknown};
        let default = choose_scan_threads(None, None, None, false, || Unknown);
        assert_eq!(
            choose_scan_threads(None, Some("btrfs"), Some(1), true, || Hdd),
            1
        );
        assert_eq!(
            choose_scan_threads(Some(7), Some("btrfs"), None, true, || panic!()),
            7
        );
        for filesystem in ["ext2", "ext3", "ext4", "xfs"] {
            assert_eq!(
                choose_scan_threads(None, Some(filesystem), Some(2), true, || panic!()),
                1
            );
            assert_eq!(
                choose_scan_threads(Some(7), Some(filesystem), Some(2), true, || panic!()),
                7
            );
            for links in [None, Some(1), Some(3)] {
                assert_eq!(
                    choose_scan_threads(None, Some(filesystem), links, true, || Unknown),
                    default
                );
            }
        }
        assert_eq!(
            choose_scan_threads(None, Some("fuse"), Some(2), true, || Unknown),
            default
        );
    }

    #[test]
    fn prepared_listing_keeps_file_metadata_but_only_directory_aggregates_and_refreshes() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("root");
        let directory = root.join("directory");
        let nested = directory.join("nested");
        fs::create_dir_all(&nested).unwrap();
        fs::write(root.join("file"), vec![1; 8193]).unwrap();
        fs::write(nested.join("payload"), vec![2; 16385]).unwrap();
        std::os::unix::fs::symlink(&directory, root.join("alias")).unwrap();
        let own_bytes = |path: &Path| on_disk_size(&fs::symlink_metadata(path).unwrap());
        let directory_bytes =
            own_bytes(&directory) + own_bytes(&nested) + own_bytes(&nested.join("payload"));
        let root_bytes = own_bytes(&root)
            + directory_bytes
            + own_bytes(&root.join("file"))
            + own_bytes(&root.join("alias"));
        for (sizes, counts) in [(true, false), (false, true), (true, true)] {
            // Excluding hidden files guarantees a live walk even if a host index
            // covers this owned fixture. No environment mutation is required.
            let stats = collect_recursive_listing_stats_checked(
                &root,
                &fs::symlink_metadata(&root).unwrap(),
                false,
                true,
                sizes,
                counts,
            );
            assert_eq!(stats.scan_errors, 0);
            assert_eq!(stats.root_size, sizes.then_some(root_bytes));
            assert_eq!(stats.root_counts, counts.then_some((3, 3)));
            assert_eq!(stats.sizes.len(), usize::from(sizes));
            assert_eq!(stats.counts.len(), usize::from(counts));
            if sizes {
                assert_eq!(stats.sizes[OsStr::new("directory")], directory_bytes);
            }
            if counts {
                assert_eq!(stats.counts[OsStr::new("directory")], (2, 1));
            }
            let names: HashSet<_> = stats
                .top_entries
                .unwrap()
                .into_iter()
                .map(|(name, _)| name)
                .collect();
            assert_eq!(
                names,
                ["directory", "file", "alias"]
                    .into_iter()
                    .map(OsString::from)
                    .collect()
            );
        }
        fs::remove_file(root.join("file")).unwrap();
        fs::write(nested.join("later"), vec![3; 32769]).unwrap();
        let stats = collect_recursive_listing_stats_checked(
            &root,
            &fs::symlink_metadata(&root).unwrap(),
            false,
            true,
            true,
            true,
        );
        assert_eq!(stats.scan_errors, 0);
        assert_eq!(stats.root_counts, Some((3, 3)));
        let refreshed_directory_bytes = own_bytes(&directory)
            + own_bytes(&nested)
            + own_bytes(&nested.join("payload"))
            + own_bytes(&nested.join("later"));
        assert_eq!(
            stats.sizes[OsStr::new("directory")],
            refreshed_directory_bytes
        );
        assert_eq!(
            stats.root_size,
            Some(own_bytes(&root) + refreshed_directory_bytes + own_bytes(&root.join("alias")))
        );
        assert!(
            !stats
                .top_entries
                .unwrap()
                .iter()
                .any(|(name, _)| name == "file")
        );
    }

    #[test]
    fn requested_roots_match_independent_scans_with_links_and_duplicates() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("a");
        let child = root.join("target/nested");
        let sibling = temp.path().join("ab");
        fs::create_dir_all(&child).unwrap();
        fs::create_dir(&sibling).unwrap();
        fs::write(root.join(".hidden"), vec![1; 8193]).unwrap();
        fs::hard_link(root.join(".hidden"), child.join("hardlink")).unwrap();
        fs::write(child.join("file"), vec![2; 16385]).unwrap();
        fs::write(sibling.join("unrelated"), b"123").unwrap();
        std::os::unix::fs::symlink(&root, child.join("cycle")).unwrap();
        let paths = vec![child.clone(), root.clone(), sibling, child];
        for (sizes, counts) in [(true, false), (false, true), (true, true)] {
            for dedupe in [false, true] {
                let batch = collect_recursive_root_stats_checked(&paths, dedupe, sizes, counts);
                for path in &paths {
                    let independent =
                        collect_recursive_stats_checked(path, true, dedupe, sizes, counts);
                    assert_eq!(
                        batch[path].root_size, independent.root_size,
                        "{path:?} sizes={sizes} dedupe={dedupe}"
                    );
                    assert_eq!(
                        batch[path].root_counts, independent.root_counts,
                        "{path:?} counts={counts}"
                    );
                    assert_eq!(batch[path].scan_errors, independent.scan_errors);
                }
            }
        }
    }

    #[test]
    fn directly_readable_child_is_not_lost_under_unreadable_requested_parent() {
        if unsafe { libc::geteuid() } == 0 {
            return;
        }
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("root");
        let child = root.join("child");
        fs::create_dir_all(&child).unwrap();
        fs::write(child.join("file"), b"123").unwrap();
        fs::set_permissions(&root, fs::Permissions::from_mode(0o111)).unwrap();
        let batch =
            collect_recursive_root_stats_checked(&[root.clone(), child.clone()], false, true, true);
        let child_stats = collect_recursive_stats_checked(&child, true, false, true, true);
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
        assert_eq!(batch[&child].root_size, child_stats.root_size);
        assert_eq!(batch[&child].root_counts, child_stats.root_counts);
        assert_eq!(batch[&child].scan_errors, 0);
        assert_eq!(batch[&root].scan_errors, 1);
    }
}
