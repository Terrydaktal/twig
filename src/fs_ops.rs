use std::collections::HashMap;
#[cfg(test)]
use std::collections::HashSet;
use std::ffi::{OsStr, OsString};
use std::fs;
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

#[path = "fsx_scan.rs"]
mod fsx_scan;
pub(crate) use fsx_scan::{
    RecursiveStats, collect_recursive_listing_stats_checked, collect_recursive_root_stats_checked,
};

pub(crate) fn on_disk_size(metadata: &fs::Metadata) -> u64 {
    fsx::metadata::allocated_size(metadata)
}

pub(crate) fn is_hidden_name(name: &OsStr) -> bool {
    name.as_bytes().first().copied() == Some(b'.')
}

pub(crate) fn to_full_path(path: &Path) -> PathBuf {
    fsx::path::full_path(path)
}

pub(crate) fn to_full_path_with_cwd(path: &Path, cwd: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        cwd.join(path)
    }
}

pub(crate) fn normalize_path_lexical(path: &Path) -> PathBuf {
    fsx::path::normalize_lexical(path)
}

fn ntfs_scan_threads(root: &Path) -> usize {
    std::env::var("TWIG_NTFS_THREADS")
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|n| *n > 0)
        .unwrap_or_else(|| fsx::storage::Workload::Ntfs.for_path(root))
}

/// Only use MFT counts for known mounted directory entries. Use the
/// driver for allocation, mount points, and uncertain or unreadable records.
fn ntfs_counts(base: &Path, show_hidden: bool) -> io::Result<RecursiveStats> {
    let stats = fsx::ntfs::directory_counts(base, show_hidden, ntfs_scan_threads(base))?;
    Ok(RecursiveStats {
        counts: stats.children,
        root_counts: Some(stats.root),
        top_entries: Some(stats.entries),
        ..Default::default()
    })
}

#[cfg(feature = "index")]
fn collect_recursive_stats_from_prepared_index(
    base_path: &Path,
    root_metadata: Option<&fs::Metadata>,
    dedupe_hardlinks: bool,
    need_sizes: bool,
    need_counts: bool,
    top_entries: &mut Option<fsx::scan::TopLevelMetadata>,
) -> Option<fsx_scan::RecursiveStatsValues> {
    let (batch, entries) = if let Some(metadata) = root_metadata {
        fsx::index::query_recursive_listing_prepared(
            base_path,
            metadata,
            dedupe_hardlinks,
            need_sizes,
        )?
    } else {
        fsx::index::query_recursive_listing(base_path, dedupe_hardlinks, need_sizes)?
    };
    *top_entries = Some(entries);
    let root = batch.root;
    let mut sizes = HashMap::new();
    let mut counts = HashMap::new();
    for (name, child_stats) in batch.children {
        match (need_sizes, need_counts) {
            (true, true) => {
                sizes.insert(name.clone(), child_stats.allocated_size);
                counts.insert(name, (child_stats.dirs, child_stats.files));
            }
            (true, false) => {
                sizes.insert(name, child_stats.allocated_size);
            }
            (false, true) => {
                counts.insert(name, (child_stats.dirs, child_stats.files));
            }
            (false, false) => {}
        }
    }
    Some((
        sizes,
        counts,
        need_sizes.then_some(root.allocated_size),
        need_counts.then_some((root.dirs, root.files)),
    ))
}

#[cfg(not(feature = "index"))]
fn collect_recursive_stats_from_prepared_index(
    _base_path: &Path,
    _root_metadata: Option<&fs::Metadata>,
    _dedupe_hardlinks: bool,
    _need_sizes: bool,
    _need_counts: bool,
    _top_entries: &mut Option<fsx::scan::TopLevelMetadata>,
) -> Option<fsx_scan::RecursiveStatsValues> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hidden_name_detection_only_matches_leading_dot() {
        assert!(is_hidden_name(OsStr::new(".config")));
        assert!(!is_hidden_name(OsStr::new("config")));
        assert!(!is_hidden_name(OsStr::new("config.hidden")));
    }

    #[test]
    fn recursive_stats_dedupes_hardlinks_per_display_scope() {
        let root = std::env::temp_dir().join(format!(
            "twig-hardlink-stats-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(root.join("a")).unwrap();
        fs::create_dir_all(root.join("b")).unwrap();
        fs::write(root.join("a/data"), b"shared inode").unwrap();
        fs::hard_link(root.join("a/data"), root.join("b/data")).unwrap();

        let RecursiveStats {
            sizes, root_size, ..
        } = fsx_scan::collect_recursive_stats_checked(&root, true, true, true, false);
        let root_allocated = on_disk_size(&fs::symlink_metadata(&root).unwrap());
        let a_allocated = on_disk_size(&fs::symlink_metadata(root.join("a")).unwrap());
        let b_allocated = on_disk_size(&fs::symlink_metadata(root.join("b")).unwrap());
        let data_allocated = on_disk_size(&fs::symlink_metadata(root.join("a/data")).unwrap());
        assert_eq!(
            sizes.get(OsStr::new("a")).copied(),
            Some(a_allocated + data_allocated)
        );
        assert_eq!(
            sizes.get(OsStr::new("b")).copied(),
            Some(b_allocated + data_allocated)
        );
        assert_eq!(
            root_size,
            Some(root_allocated + a_allocated + b_allocated + data_allocated)
        );

        fs::remove_dir_all(root).unwrap();
    }
}
