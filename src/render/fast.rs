use super::*;
struct FastEntry {
    display_name: String,
    actual_path: PathBuf,
    is_hidden: bool,
    is_dir: bool,
    is_symlink: bool,
    is_target_dir: bool,
    type_rank: u8,
}

struct LongFastEntry {
    display_name: String,
    actual_path: PathBuf,
    metadata: fs::Metadata,
    is_hidden: bool,
    is_dir: bool,
    is_symlink: bool,
    is_target_dir: bool,
    type_rank: u8,
    logical_size: u64,
    logical_size_str: String,
    user_str: String,
    time_str: String,
    sort_mtime: i64,
    size_sort_name: String,
    symlink_target: Option<PathBuf>,
    target_metadata: Option<fs::Metadata>,
    broken_symlink: bool,
}

pub(crate) fn can_use_large_dir_fast_path(cli: &Cli, input_is_dir: bool) -> bool {
    input_is_dir
        && !cli.no_traverse
        && !cli.long
        && !cli.list
        && !cli.header
        && !cli.permissions
        && !cli.size
        && !cli.counts
        && !cli.owner
        && !cli.group
        && !cli.modified
        && !cli.classify
        && !cli.show_targets
        && !cli.absolute
        && !cli.dereference
        && !cli.git
        && !cli.true_size
        && !cli.date_sort
        && matches!(cli.sort, SortBy::Name | SortBy::Type)
}

pub(crate) fn can_use_large_dir_long_fast_path(cli: &Cli, input_is_dir: bool) -> bool {
    input_is_dir
        && !cli.no_traverse
        && cli.long
        && !cli.list
        && !cli.permissions
        && !cli.size
        && !cli.counts
        && !cli.owner
        && !cli.group
        && !cli.modified
        && !cli.classify
        && !cli.show_targets
        && !cli.absolute
        && !cli.dereference
        && !cli.git
        && !cli.true_size
        && !cli.header
        && !matches!(cli.sort, SortBy::DirCount | SortBy::FileCount)
}

fn fast_type_rank(e: &FastEntry) -> u8 {
    e.type_rank
}

fn collect_fast_entries(
    base_path: &Path,
    show_hidden: bool,
    need_target_dir: bool,
) -> io::Result<Vec<FastEntry>> {
    let mut entries = Vec::new();
    for item in fs::read_dir(base_path)? {
        let dir_entry = item?;
        let file_name = dir_entry.file_name().to_string_lossy().to_string();
        let is_hidden = file_name.starts_with('.');
        if is_hidden && !show_hidden {
            continue;
        }

        let actual_path = dir_entry.path();
        let ft = dir_entry
            .file_type()
            .or_else(|_| fs::symlink_metadata(&actual_path).map(|m| m.file_type()))?;
        let is_symlink = ft.is_symlink();
        let is_dir = ft.is_dir();
        let is_target_dir = if is_symlink && need_target_dir {
            fs::metadata(&actual_path)
                .map(|m| m.is_dir())
                .unwrap_or(false)
        } else {
            is_dir
        };
        entries.push(FastEntry {
            display_name: file_name,
            actual_path,
            is_hidden,
            is_dir,
            is_symlink,
            is_target_dir,
            type_rank: if is_symlink && is_target_dir {
                0
            } else if is_dir {
                1
            } else if is_symlink {
                2
            } else {
                3
            },
        });
    }
    Ok(entries)
}

fn pin_dot_entries_top_fast(entries: &mut [FastEntry]) {
    pin_dot_entries_in_place(entries, |entry| &entry.display_name);
}

fn paint_name_fast(name: &str, path: &Path, ctx: &Context) -> String {
    let name = fsx::terminal::EscapeStyle::Unicode
        .escape(name)
        .into_owned();
    if !ctx.color_enabled {
        return name;
    }
    match ctx.lscolors.style_for_path(path) {
        Some(style) => {
            let ansi_style = Style::to_nu_ansi_term_style(style);
            if ansi_style == nu_ansi_term::Style::default() {
                name
            } else {
                ansi_style.paint(&name).to_string()
            }
        }
        None => name,
    }
}

pub(crate) struct FastOutput {
    text: String,
    paths: Option<(Vec<PathBuf>, Vec<PathBuf>)>,
}

impl FastOutput {
    pub(crate) fn emit(self) -> io::Result<()> {
        use std::io::Write;
        let mut stdout = io::stdout().lock();
        stdout.write_all(self.text.as_bytes())?;
        stdout.flush()?;
        if let Some((dirs, files)) = self.paths {
            write_cache_raw_paths(&dirs, &files)?;
        }
        Ok(())
    }
}

pub(crate) fn try_render_large_dir_fast_path(
    cli: &Cli,
    ctx: &mut Context,
    input_is_dir: bool,
    pin_dot_entries: bool,
    show_hidden: bool,
    piped_output: bool,
    cache_raw_enabled: bool,
) -> io::Result<Option<FastOutput>> {
    if !can_use_large_dir_fast_path(cli, input_is_dir) {
        return Ok(None);
    }

    let mut entries = match collect_fast_entries(
        Path::new(&cli.path),
        show_hidden,
        cli.dirs_only || cli.cache_raw || ctx.sort_by == SortBy::Type,
    ) {
        Ok(entries) => entries,
        Err(_) => return Ok(None),
    };

    if cli.all {
        entries.push(FastEntry {
            display_name: ".".to_string(),
            actual_path: cli.path.clone(),
            is_hidden: false,
            is_dir: true,
            is_symlink: false,
            is_target_dir: true,
            type_rank: 1,
        });
        let parent_path = if cli.path == Path::new(".") {
            PathBuf::from("..")
        } else {
            cli.path.join("..")
        };
        entries.push(FastEntry {
            display_name: "..".to_string(),
            actual_path: parent_path,
            is_hidden: false,
            is_dir: true,
            is_symlink: false,
            is_target_dir: true,
            type_rank: 1,
        });
    }

    if cli.dirs_only {
        entries.retain(|entry| entry.is_dir || entry.is_target_dir);
    }

    let over_auto_limit = entries.len() > AUTO_STYLE_MAX_ENTRIES;
    ctx.color_enabled = output_enabled(cli.color, piped_output, over_auto_limit);
    ctx.hyperlink = output_enabled(cli.hyperlink, piped_output, over_auto_limit);

    entries.sort_by(|a, b| {
        match ctx.sort_by {
            SortBy::Type => {
                let a_rank = fast_type_rank(a);
                let b_rank = fast_type_rank(b);
                if a_rank != b_rank {
                    return a_rank.cmp(&b_rank);
                }
            }
            SortBy::Name => {}
            _ => {}
        }
        if a.is_hidden != b.is_hidden {
            return b.is_hidden.cmp(&a.is_hidden);
        }
        a.display_name.cmp(&b.display_name)
    });
    if ctx.sort_reverse {
        entries.reverse();
    }
    if pin_dot_entries {
        pin_dot_entries_top_fast(&mut entries);
    }

    let paths = cache_raw_enabled.then(|| {
        let mut dir_paths = Vec::new();
        let mut file_paths = Vec::new();
        for e in &entries {
            let full_path =
                normalize_path_lexical(&to_full_path_with_cwd(&e.actual_path, &ctx.cwd));
            let is_dir = if e.is_symlink {
                e.is_target_dir
            } else {
                e.is_dir
            };
            if is_dir {
                dir_paths.push(full_path);
            } else {
                file_paths.push(full_path);
            }
        }
        (dir_paths, file_paths)
    });

    let mut out = String::with_capacity(entries.len().saturating_mul(24));
    for (idx, entry) in entries.iter().enumerate() {
        if piped_output {
            if idx > 0 {
                out.push('\n');
            }
        } else if idx > 0 {
            out.push_str("  ");
        }
        let painted = paint_name_fast(&entry.display_name, &entry.actual_path, ctx);
        if ctx.hyperlink {
            out.push_str(&hyperlink_path(
                &entry.actual_path,
                &painted,
                &ctx.cwd,
                &ctx.hyperlink_cache,
                entry.display_name == "..",
            ));
        } else {
            out.push_str(&painted);
        }
    }
    out.push('\n');
    Ok(Some(FastOutput { text: out, paths }))
}

fn long_fast_type_rank(e: &LongFastEntry) -> u8 {
    e.type_rank
}

fn make_long_fast_entry(
    display_name: String,
    actual_path: PathBuf,
    metadata: fs::Metadata,
    now_year: i32,
    now_timestamp: i64,
    user_cache: &mut HashMap<u32, String>,
) -> LongFastEntry {
    let is_symlink = metadata.file_type().is_symlink();
    let is_dir = metadata.is_dir();
    let is_hidden = display_name.starts_with('.') && display_name != "." && display_name != "..";
    let mut symlink_target = None;
    let mut target_metadata = None;
    let mut is_target_dir = false;
    let mut broken_symlink = false;
    if is_symlink {
        symlink_target = fs::read_link(&actual_path).ok();
        target_metadata = fs::metadata(&actual_path).ok();
        is_target_dir = target_metadata
            .as_ref()
            .map(|m| m.is_dir())
            .unwrap_or(false);
        broken_symlink = target_metadata.is_none();
    }
    let logical_size = if is_dir {
        on_disk_size(&metadata)
    } else {
        metadata.len()
    };
    let logical_size_str = format_size(logical_size);
    let size_sort_name = display_name.trim_start_matches('.').to_ascii_lowercase();
    let type_rank = if is_symlink && is_target_dir {
        0
    } else if is_dir {
        1
    } else if is_symlink {
        2
    } else {
        3
    };
    let uid = metadata.uid();
    let user_str = user_cache
        .entry(uid)
        .or_insert_with(|| lookup_user_name(uid).unwrap_or_else(|| uid.to_string()))
        .clone();
    let sort_mtime = metadata.mtime();
    let time_str = fsx::format_time_display(sort_mtime, now_year, now_timestamp);

    LongFastEntry {
        display_name,
        actual_path,
        metadata,
        is_hidden,
        is_dir,
        is_symlink,
        is_target_dir,
        type_rank,
        logical_size,
        logical_size_str,
        user_str,
        time_str,
        sort_mtime,
        size_sort_name,
        symlink_target,
        target_metadata,
        broken_symlink,
    }
}

fn collect_long_fast_entries(
    base_path: &Path,
    show_hidden: bool,
    now_year: i32,
    now_timestamp: i64,
    user_cache: &mut HashMap<u32, String>,
) -> io::Result<Vec<LongFastEntry>> {
    let mut entries = Vec::new();
    for item in fs::read_dir(base_path)? {
        let dir_entry = item?;
        let file_name = dir_entry.file_name().to_string_lossy().to_string();
        let is_hidden = file_name.starts_with('.');
        if is_hidden && !show_hidden {
            continue;
        }
        let actual_path = dir_entry.path();
        let metadata = dir_entry.metadata()?;
        entries.push(make_long_fast_entry(
            file_name,
            actual_path,
            metadata,
            now_year,
            now_timestamp,
            user_cache,
        ));
    }
    Ok(entries)
}

fn pin_dot_entries_top_long_fast(entries: &mut [LongFastEntry]) {
    pin_dot_entries_in_place(entries, |entry| &entry.display_name);
}

pub(crate) fn try_render_large_dir_long_fast_path(
    cli: &Cli,
    ctx: &mut Context,
    input_is_dir: bool,
    pin_dot_entries: bool,
    show_hidden: bool,
    piped_output: bool,
    cache_raw_enabled: bool,
) -> io::Result<Option<FastOutput>> {
    if !can_use_large_dir_long_fast_path(cli, input_is_dir) {
        return Ok(None);
    }

    let now = Local::now();
    let now_year = now.year();
    let now_timestamp = now.timestamp();
    let mut user_cache = HashMap::<u32, String>::new();
    let Ok(mut entries) = collect_long_fast_entries(
        Path::new(&cli.path),
        show_hidden,
        now_year,
        now_timestamp,
        &mut user_cache,
    ) else {
        return Ok(None);
    };

    if cli.all {
        if let Ok(meta) = fs::symlink_metadata(&cli.path) {
            entries.push(make_long_fast_entry(
                ".".to_string(),
                cli.path.clone(),
                meta,
                now_year,
                now_timestamp,
                &mut user_cache,
            ));
        }
        let parent_path = cli.path.join("..");
        if let Ok(meta) = fs::symlink_metadata(&parent_path) {
            entries.push(make_long_fast_entry(
                "..".to_string(),
                parent_path,
                meta,
                now_year,
                now_timestamp,
                &mut user_cache,
            ));
        }
    }

    if cli.dirs_only {
        entries.retain(|entry| entry.is_dir || entry.is_target_dir);
    }

    let over_auto_limit = entries.len() > AUTO_STYLE_MAX_ENTRIES;
    ctx.color_enabled = output_enabled(cli.color, piped_output, over_auto_limit);
    ctx.hyperlink = output_enabled(cli.hyperlink, piped_output, over_auto_limit);

    entries.sort_by(|a, b| {
        match ctx.sort_by {
            SortBy::Size => {
                if a.logical_size != b.logical_size {
                    return b.logical_size.cmp(&a.logical_size);
                }
                return a.size_sort_name.cmp(&b.size_sort_name);
            }
            SortBy::Date => {
                if a.sort_mtime != b.sort_mtime {
                    return b.sort_mtime.cmp(&a.sort_mtime);
                }
            }
            SortBy::Type => {
                let a_rank = long_fast_type_rank(a);
                let b_rank = long_fast_type_rank(b);
                if a_rank != b_rank {
                    return a_rank.cmp(&b_rank);
                }
            }
            SortBy::Name => {}
            _ => {}
        }
        if a.is_hidden != b.is_hidden {
            return b.is_hidden.cmp(&a.is_hidden);
        }
        a.display_name.cmp(&b.display_name)
    });
    if ctx.sort_reverse {
        entries.reverse();
    }
    if pin_dot_entries {
        pin_dot_entries_top_long_fast(&mut entries);
    }

    let paths = cache_raw_enabled.then(|| {
        let mut dir_paths = Vec::new();
        let mut file_paths = Vec::new();
        for e in &entries {
            let full_path =
                normalize_path_lexical(&to_full_path_with_cwd(&e.actual_path, &ctx.cwd));
            let is_dir = if e.is_symlink {
                e.is_target_dir
            } else {
                e.is_dir
            };
            if is_dir {
                dir_paths.push(full_path);
            } else {
                file_paths.push(full_path);
            }
        }
        (dir_paths, file_paths)
    });

    let mut max_size = 0usize;
    let mut max_user = 0usize;
    let mut max_time = 0usize;
    for e in &entries {
        max_size = max_size.max(e.logical_size_str.len());
        max_user = max_user.max(e.user_str.len());
        max_time = max_time.max(e.time_str.len());
    }

    let mut out = String::with_capacity(entries.len().saturating_mul(96));

    let permission_styles = ctx.color_enabled.then(PermissionStyleFragments::new);
    let mut buffers = NameRenderBuffers::default();
    for e in &entries {
        append_mode(
            &mut out,
            &e.metadata,
            &e.actual_path,
            ctx,
            permission_styles.as_ref(),
        );
        out.push(' ');

        append_size(
            &mut out,
            &e.logical_size_str,
            e.logical_size,
            max_size,
            ctx.color_enabled,
        );
        out.push(' ');

        out.push_str(&format!("{:<width$}", e.user_str, width = max_user));
        out.push(' ');

        let time_text = format!("{:<width$}", e.time_str, width = max_time);
        out.push_str(&fsx::terminal::dim_text(&time_text, ctx.color_enabled));
        out.push(' ');

        if ctx.omit_name {
            out.push('\n');
            continue;
        }

        append_name(
            &mut out,
            Name {
                render_name: &e.display_name,
                actual_path: &e.actual_path,
                metadata: &e.metadata,
                broken_symlink: e.is_symlink && e.broken_symlink,
                symlink_target: e.symlink_target.as_deref(),
                target_metadata: e.target_metadata.as_ref(),
            },
            ctx,
            &mut buffers,
        );
        out.push('\n');
    }

    Ok(Some(FastOutput { text: out, paths }))
}
