use super::*;

pub(super) struct ListingState {
    pub(super) user_cache: HashMap<u32, String>,
    pub(super) group_cache: HashMap<u32, String>,
    pub(super) now_year: i32,
    pub(super) now_timestamp: i64,
}

impl ListingState {
    pub(super) fn new() -> Self {
        let now = Local::now();
        Self {
            user_cache: HashMap::new(),
            group_cache: HashMap::new(),
            now_year: now.year(),
            now_timestamp: now.timestamp(),
        }
    }
}

pub(super) struct EntryStats<'a> {
    pub(super) sizes: &'a HashMap<OsString, u64>,
    pub(super) counts: &'a HashMap<OsString, (u64, u64)>,
}

pub(super) fn create_entry_info(
    display_name: &str,
    actual_path: PathBuf,
    (metadata, target_metadata): (fs::Metadata, Option<fs::Metadata>),
    ctx: &Context,
    stats: EntryStats<'_>,
    recursive_override: Option<RecursiveEntryOverride>,
    listing: &mut ListingState,
) -> EntryInfo {
    let EntryStats {
        sizes: recursive_sizes,
        counts: recursive_counts,
    } = stats;
    let is_symlink = metadata.file_type().is_symlink();
    let is_dir = metadata.is_dir();
    let is_hidden = display_name.starts_with('.') && display_name != "." && display_name != "..";
    let needs_logical_size =
        ctx.show_size_logical || (ctx.sort_by == SortBy::Size && !ctx.show_size_true);
    let needs_true_size = ctx.show_size_true;
    let needs_counts =
        ctx.show_counts || matches!(ctx.sort_by, SortBy::DirCount | SortBy::FileCount);
    let render_name = if ctx.absolute {
        normalize_path_lexical(&to_full_path_with_cwd(&actual_path, &ctx.cwd))
            .to_string_lossy()
            .into_owned()
    } else {
        display_name.to_string()
    };

    let mut is_target_dir = false;
    let mut symlink_target = None;
    let mut broken_symlink = false;
    let mut target_meta = target_metadata;
    if is_symlink {
        if ctx.show_targets {
            symlink_target = fs::read_link(&actual_path).ok();
        }
        if target_meta.is_none()
            && (ctx.dereference
                || ctx.show_targets
                || ctx.color_enabled
                || ctx.sort_by == SortBy::Type)
        {
            target_meta = fs::metadata(&actual_path).ok();
        }
        is_target_dir = target_meta.as_ref().map(|m| m.is_dir()).unwrap_or(false);
        broken_symlink = target_meta.is_none();
    }

    let logical_size = if !needs_logical_size {
        0
    } else if is_symlink && ctx.dereference && !broken_symlink {
        match target_meta.as_ref() {
            Some(meta) if meta.is_dir() => on_disk_size(meta),
            Some(meta) => meta.len(),
            None => {
                if is_dir {
                    on_disk_size(&metadata)
                } else {
                    metadata.len()
                }
            }
        }
    } else if is_dir {
        on_disk_size(&metadata)
    } else {
        metadata.len()
    };

    let true_size = if !needs_true_size {
        0
    } else if let Some(size) = recursive_override.and_then(|value| value.size) {
        size
    } else if is_symlink && ctx.dereference && !broken_symlink {
        target_meta
            .as_ref()
            .map_or_else(|| on_disk_size(&metadata), on_disk_size)
    } else if is_dir {
        actual_path
            .file_name()
            .and_then(|key| recursive_sizes.get(key))
            .copied()
            .unwrap_or_else(|| on_disk_size(&metadata))
    } else {
        on_disk_size(&metadata)
    };

    let final_size = if ctx.show_size_true {
        true_size
    } else {
        logical_size
    };
    let logical_size_str = if needs_logical_size {
        format_size(logical_size)
    } else {
        String::new()
    };
    let true_size_str = if needs_true_size {
        format_size(true_size)
    } else {
        String::new()
    };
    let (dir_count, file_count) = if !needs_counts {
        (0, 0)
    } else if let Some(counts) = recursive_override.and_then(|value| value.counts) {
        counts
    } else if is_dir {
        actual_path
            .file_name()
            .and_then(|key| recursive_counts.get(key))
            .copied()
            .unwrap_or((0, 0))
    } else {
        (0, 1)
    };
    let dir_count_str = if needs_counts {
        dir_count.to_string()
    } else {
        String::new()
    };
    let file_count_str = if needs_counts {
        file_count.to_string()
    } else {
        String::new()
    };

    let user_str = if ctx.show_owner {
        listing
            .user_cache
            .entry(metadata.uid())
            .or_insert_with(|| {
                lookup_user_name(metadata.uid()).unwrap_or_else(|| metadata.uid().to_string())
            })
            .clone()
    } else {
        String::new()
    };
    let group_str = if ctx.show_group {
        listing
            .group_cache
            .entry(metadata.gid())
            .or_insert_with(|| {
                lookup_group_name(metadata.gid()).unwrap_or_else(|| metadata.gid().to_string())
            })
            .clone()
    } else {
        String::new()
    };

    let sort_mtime = if is_symlink && ctx.dereference && !broken_symlink {
        target_meta
            .as_ref()
            .map(|m| m.mtime())
            .unwrap_or_else(|| metadata.mtime())
    } else {
        metadata.mtime()
    };

    let time_str = if ctx.show_time {
        fsx::format_time_display(sort_mtime, listing.now_year, listing.now_timestamp)
    } else {
        String::new()
    };
    let size_sort_name = if ctx.sort_by == SortBy::Size {
        display_name.trim_start_matches('.').to_ascii_lowercase()
    } else {
        String::new()
    };
    let type_rank = if is_symlink && is_target_dir {
        0
    } else if is_dir {
        1
    } else if is_symlink {
        2
    } else {
        3
    };
    let count_sort_key = if ctx.sort_counts_total {
        dir_count.saturating_add(file_count)
    } else {
        dir_count
    };

    EntryInfo {
        display_name: display_name.to_string(),
        render_name,
        actual_path,
        metadata,
        is_symlink,
        is_dir,
        is_target_dir,
        is_hidden,
        logical_size,
        logical_size_str,
        true_size_str,
        dir_count_str,
        file_count_str,
        user_str,
        group_str,
        time_str,
        final_size,
        dir_count,
        file_count,
        sort_mtime,
        size_sort_name,
        type_rank,
        count_sort_key,
        symlink_target,
        target_metadata: target_meta,
        broken_symlink,
        git_status: None,
        repo_status: None,
        repo_remote_status: None,
    }
}
