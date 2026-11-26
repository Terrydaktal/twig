use crate::cli::{Cli, Context, DetailColumn, SortBy, output_enabled};
use crate::fs_ops::*;
use crate::git::*;
use crate::model::EntryInfo;
use chrono::{Datelike, Local};
use lscolors::Style;
use std::collections::HashMap;
use std::ffi::CStr;
use std::fmt::Write as _;
use std::fs;
use std::io;
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};

pub(crate) const AUTO_STYLE_MAX_ENTRIES: usize = 1000;

pub(crate) fn lookup_user_name(uid: u32) -> Option<String> {
    #[cfg(unix)]
    unsafe {
        let entry = libc::getpwuid(uid);
        if entry.is_null() || (*entry).pw_name.is_null() {
            return None;
        }
        return CStr::from_ptr((*entry).pw_name)
            .to_str()
            .ok()
            .map(str::to_owned);
    }
    #[cfg(not(unix))]
    {
        let _ = uid;
        None
    }
}

pub(crate) fn lookup_group_name(gid: u32) -> Option<String> {
    #[cfg(unix)]
    unsafe {
        let entry = libc::getgrgid(gid);
        if entry.is_null() || (*entry).gr_name.is_null() {
            return None;
        }
        return CStr::from_ptr((*entry).gr_name)
            .to_str()
            .ok()
            .map(str::to_owned);
    }
    #[cfg(not(unix))]
    {
        let _ = gid;
        None
    }
}

pub(crate) fn escape_terminal_text(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '\n' => escaped.push_str("\\n"),
            '\r' => escaped.push_str("\\r"),
            '\t' => escaped.push_str("\\t"),
            '\u{7f}' => escaped.push_str("\\x7f"),
            ch if ch.is_control() => {
                use std::fmt::Write as _;
                let _ = write!(escaped, "\\u{{{:x}}}", ch as u32);
            }
            _ => escaped.push(ch),
        }
    }
    escaped
}

pub(crate) fn paint_if_enabled(style: nu_ansi_term::Style, text: &str, enabled: bool) -> String {
    if enabled {
        style.paint(text).to_string()
    } else {
        text.to_string()
    }
}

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
        let Ok(dir_entry) = item else {
            continue;
        };
        let file_name = dir_entry.file_name().to_string_lossy().to_string();
        let is_hidden = file_name.starts_with('.');
        if is_hidden && !show_hidden {
            continue;
        }

        let actual_path = dir_entry.path();
        let ft = match dir_entry
            .file_type()
            .or_else(|_| fs::symlink_metadata(&actual_path).map(|m| m.file_type()))
        {
            Ok(v) => v,
            Err(_) => continue,
        };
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

/// There are at most two distinct dot names. Rotating each into the pinned
/// prefix preserves the order of every other row without a second entry vec.
pub(crate) fn pin_dot_entries_in_place<T>(entries: &mut [T], name: impl Fn(&T) -> &str) {
    let mut pinned = 0;
    for wanted in [".", ".."] {
        while let Some(offset) = entries[pinned..]
            .iter()
            .position(|entry| name(entry) == wanted)
        {
            entries[pinned..=pinned + offset].rotate_right(1);
            pinned += 1;
        }
    }
}

fn paint_name_fast(name: &str, path: &Path, ctx: &Context) -> String {
    let name = escape_terminal_text(name);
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

pub(crate) fn try_render_large_dir_fast_path(
    cli: &Cli,
    ctx: &mut Context,
    input_is_dir: bool,
    pin_dot_entries: bool,
    show_hidden: bool,
    piped_output: bool,
    cache_raw_enabled: bool,
) -> io::Result<Option<String>> {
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

    if cache_raw_enabled {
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
        write_cache_raw_paths(&dir_paths, &file_paths)?;
    }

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
    Ok(Some(out))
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
        let Ok(dir_entry) = item else {
            continue;
        };
        let file_name = dir_entry.file_name().to_string_lossy().to_string();
        let is_hidden = file_name.starts_with('.');
        if is_hidden && !show_hidden {
            continue;
        }
        let actual_path = dir_entry.path();
        let metadata = match fs::symlink_metadata(&actual_path) {
            Ok(m) => m,
            Err(_) => continue,
        };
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
) -> io::Result<Option<String>> {
    if !can_use_large_dir_long_fast_path(cli, input_is_dir) {
        return Ok(None);
    }

    let now = Local::now();
    let now_year = now.year();
    let now_timestamp = now.timestamp();
    let mut user_cache = HashMap::<u32, String>::new();
    let mut entries = collect_long_fast_entries(
        Path::new(&cli.path),
        show_hidden,
        now_year,
        now_timestamp,
        &mut user_cache,
    )
    .map_err(|_| io::Error::other("unable to read directory for fast path"))?;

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
        let parent_path = if cli.path == Path::new(".") {
            "..".to_string()
        } else {
            cli.path.join("..").to_string_lossy().into_owned()
        };
        if let Ok(meta) = fs::symlink_metadata(&parent_path) {
            entries.push(make_long_fast_entry(
                "..".to_string(),
                PathBuf::from(parent_path),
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

    if cache_raw_enabled {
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
        write_cache_raw_paths(&dir_paths, &file_paths)?;
    }

    let mut max_size = 0usize;
    let mut max_user = 0usize;
    let mut max_time = 0usize;
    for e in &entries {
        max_size = max_size.max(e.logical_size_str.len());
        max_user = max_user.max(e.user_str.len());
        max_time = max_time.max(e.time_str.len());
    }

    let mut out = String::with_capacity(entries.len().saturating_mul(96));
    for e in &entries {
        let type_char = get_file_type_char(&e.metadata);
        let ft = if type_char == 'd' {
            paint_text_with_lscolors("d", &e.actual_path, &e.metadata, ctx)
        } else if type_char == 'l' {
            paint_if_enabled(
                nu_ansi_term::Color::LightCyan.bold(),
                "l",
                ctx.color_enabled,
            )
        } else {
            paint_if_enabled(
                nu_ansi_term::Color::White.bold(),
                &type_char.to_string(),
                ctx.color_enabled,
            )
        };
        out.push_str(&ft);
        out.push_str(&format_permissions(
            e.metadata.permissions().mode(),
            ctx.color_enabled,
        ));
        out.push(' ');

        let size_text = format!("{:>width$}", e.logical_size_str, width = max_size);
        out.push_str(&paint_if_enabled(
            nu_ansi_term::Color::LightCyan.bold(),
            &size_text,
            ctx.color_enabled,
        ));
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

        if e.is_symlink && e.broken_symlink {
            let mut broken_text = escape_terminal_text(&e.display_name);
            if ctx.show_targets {
                if let Some(target) = e.symlink_target.as_ref() {
                    broken_text.push_str(" -> ");
                    broken_text.push_str(&escape_terminal_text(&target.to_string_lossy()));
                }
            }
            out.push_str(&highlight_broken_symlink_text(
                &broken_text,
                ctx.color_enabled,
            ));
        } else {
            let safe_name = escape_terminal_text(&e.display_name);
            let painted_name =
                paint_text_with_lscolors(&safe_name, &e.actual_path, &e.metadata, ctx);
            if ctx.hyperlink {
                out.push_str(&hyperlink_path(
                    &e.actual_path,
                    &painted_name,
                    &ctx.cwd,
                    &ctx.hyperlink_cache,
                    e.display_name == "..",
                ));
            } else {
                out.push_str(&painted_name);
            }
            if ctx.show_targets {
                if let Some(target) = e.symlink_target.as_ref() {
                    out.push_str(" -> ");
                    out.push_str(&get_symlink_target_display(
                        &e.actual_path,
                        target,
                        e.target_metadata.as_ref(),
                        ctx,
                    ));
                }
            }
        }

        out.push('\n');
    }

    Ok(Some(out))
}

fn append_spaces(output: &mut String, mut count: usize) {
    const SPACES: &str = "                                                                ";
    while count >= SPACES.len() {
        output.push_str(SPACES);
        count -= SPACES.len();
    }
    output.push_str(&SPACES[..count]);
}

fn append_padded_text(output: &mut String, text: &str, width: usize, right: bool) {
    // Rust's string formatting pads by characters, even though the existing
    // column-width calculation intentionally measures each field in bytes.
    let characters = if text.is_ascii() {
        text.len()
    } else {
        text.chars().count()
    };
    let padding = width.saturating_sub(characters);
    if right {
        append_spaces(output, padding);
    }
    output.push_str(text);
    if !right {
        append_spaces(output, padding);
    }
}

fn append_painted_text(output: &mut String, style: nu_ansi_term::Style, text: &str, enabled: bool) {
    if enabled {
        let _ = write!(output, "{}", style.paint(text));
    } else {
        output.push_str(text);
    }
}

fn append_painted_char(
    output: &mut String,
    style: nu_ansi_term::Style,
    value: char,
    enabled: bool,
) {
    let mut encoded = [0; 4];
    append_painted_text(output, style, value.encode_utf8(&mut encoded), enabled);
}

fn append_styled_field(
    output: &mut String,
    text: &str,
    width: usize,
    right: bool,
    style: nu_ansi_term::Style,
    enabled: bool,
) {
    if enabled {
        let _ = write!(output, "{}", style.prefix());
    }
    append_padded_text(output, text, width, right);
    if enabled {
        let _ = write!(output, "{}", style.suffix());
    }
}

const PERMISSION_BITS: [(u32, u32, char); 9] = [
    (0o400, 0, 'r'),
    (0o200, 0, 'w'),
    (0o100, 0o4000, 'x'),
    (0o040, 0, 'r'),
    (0o020, 0, 'w'),
    (0o010, 0o2000, 'x'),
    (0o004, 0, 'r'),
    (0o002, 0, 'w'),
    (0o001, 0o1000, 'x'),
];

struct PermissionStyleFragments {
    normal: [String; 9],
    special: [[String; 2]; 3],
    dash: String,
}

impl PermissionStyleFragments {
    fn new() -> Self {
        let styles = [
            nu_ansi_term::Color::LightYellow.bold(),
            nu_ansi_term::Color::LightRed.bold(),
            nu_ansi_term::Color::LightGreen.bold(),
            nu_ansi_term::Color::Rgb(180, 180, 120).normal(),
            nu_ansi_term::Color::Rgb(190, 120, 120).normal(),
            nu_ansi_term::Color::Rgb(120, 180, 120).normal(),
            nu_ansi_term::Color::Rgb(180, 180, 120).normal(),
            nu_ansi_term::Color::Rgb(190, 120, 120).normal(),
            nu_ansi_term::Color::Rgb(120, 180, 120).normal(),
        ];
        let normal = std::array::from_fn(|index| {
            let mut encoded = [0; 4];
            let symbol: &str = PERMISSION_BITS[index].2.encode_utf8(&mut encoded);
            styles[index].paint(symbol).to_string()
        });
        let special = std::array::from_fn(|index| {
            let style = styles[index * 3 + 2];
            if index == 2 {
                [style.paint("T").to_string(), style.paint("t").to_string()]
            } else {
                [style.paint("S").to_string(), style.paint("s").to_string()]
            }
        });
        Self {
            normal,
            special,
            dash: nu_ansi_term::Color::Fixed(236).paint("-").to_string(),
        }
    }
}

fn append_permissions(output: &mut String, mode: u32, styles: Option<&PermissionStyleFragments>) {
    for (index, &(mask, special_mask, normal)) in PERMISSION_BITS.iter().enumerate() {
        let set = mode & mask != 0;
        let special = special_mask != 0 && mode & special_mask != 0;
        if let Some(styles) = styles {
            output.push_str(if special {
                &styles.special[index / 3][usize::from(set)]
            } else if set {
                &styles.normal[index]
            } else {
                &styles.dash
            });
        } else {
            output.push(if special {
                match (special_mask, set) {
                    (0o1000, false) => 'T',
                    (0o1000, true) => 't',
                    (_, false) => 'S',
                    (_, true) => 's',
                }
            } else if set {
                normal
            } else {
                '-'
            });
        }
    }
}

fn append_escaped_terminal_text(output: &mut String, text: &str) {
    if text.is_ascii() && !text.bytes().any(|byte| byte < 0x20 || byte == 0x7f) {
        output.push_str(text);
        return;
    }
    for ch in text.chars() {
        match ch {
            '\n' => output.push_str("\\n"),
            '\r' => output.push_str("\\r"),
            '\t' => output.push_str("\\t"),
            '\u{7f}' => output.push_str("\\x7f"),
            ch if ch.is_control() => {
                let _ = write!(output, "\\u{{{:x}}}", ch as u32);
            }
            _ => output.push(ch),
        }
    }
}

fn append_display_name(output: &mut String, name: &str, metadata: &fs::Metadata, ctx: &Context) {
    append_escaped_terminal_text(output, name);
    if ctx.classify {
        if let Some(suffix) = get_classify_suffix(metadata) {
            output.push(suffix);
        }
    }
}

fn append_lscolors_text(
    output: &mut String,
    text: &str,
    path: &Path,
    metadata: &fs::Metadata,
    ctx: &Context,
) {
    if !ctx.color_enabled {
        output.push_str(text);
        return;
    }
    let file_type = metadata.file_type();
    if let Some(code) = fsx::colors::color_code_for_path(
        &path.to_string_lossy(),
        file_type.is_dir(),
        file_type.is_symlink(),
        false,
        metadata.permissions().mode() & 0o111 != 0,
        &ctx.fsx_colors,
    ) {
        output.push_str("\x1b[");
        output.push_str(code);
        output.push('m');
        output.push_str(text);
        output.push_str("\x1b[0m");
    } else if let Some(style) = ctx
        .lscolors
        .style_for_path_with_metadata(path, Some(metadata))
    {
        append_painted_text(output, Style::to_nu_ansi_term_style(style), text, true);
    } else {
        output.push_str(text);
    }
}

#[derive(Default)]
struct NameRenderBuffers {
    display: String,
    escaped_path: String,
    basename: String,
    styled_prefix: String,
    styled_leaf: String,
}

fn append_path_prefix(output: &mut String, prefix: &str, color: bool) {
    if !prefix.is_empty() {
        if color {
            output.push_str("\x1b[38;2;255;255;255m");
        }
        output.push_str(prefix);
        if color {
            output.push_str("\x1b[0m");
        }
    }
}

fn append_split_labels(
    output: &mut String,
    path: &Path,
    prefix: &str,
    leaf: &str,
    ctx: &Context,
    select_leaf: bool,
    styled_prefix: &mut String,
    styled_leaf: &mut String,
    paint_leaf: impl Fn(&mut String, &str),
) {
    if ctx.hyperlink {
        styled_prefix.clear();
        styled_leaf.clear();
        append_path_prefix(styled_prefix, prefix, ctx.color_enabled);
        paint_leaf(styled_leaf, leaf);
        ctx.hyperlink_cache
            .borrow_mut()
            .append_split_path_link_with_leaf_selection(
                output,
                path,
                styled_prefix,
                styled_leaf,
                select_leaf,
            );
    } else {
        append_path_prefix(output, prefix, ctx.color_enabled);
        paint_leaf(output, leaf);
    }
}

fn append_styled_name(
    output: &mut String,
    display_name: &str,
    actual_path: &Path,
    metadata: &fs::Metadata,
    ctx: &Context,
    buffers: &mut NameRenderBuffers,
) {
    buffers.display.clear();
    append_display_name(&mut buffers.display, display_name, metadata, ctx);
    if ctx.absolute {
        let abs = normalize_path_lexical(&to_full_path_with_cwd(actual_path, &ctx.cwd));
        buffers.escaped_path.clear();
        append_escaped_terminal_text(&mut buffers.escaped_path, &abs.to_string_lossy());
        let suffix = buffers
            .display
            .strip_prefix(buffers.escaped_path.as_str())
            .unwrap_or("");
        let (prefix, core) = match buffers.escaped_path.rfind('/') {
            Some(index) if index + 1 < buffers.escaped_path.len() => (
                &buffers.escaped_path[..index + 1],
                &buffers.escaped_path[index + 1..],
            ),
            _ => ("", buffers.escaped_path.as_str()),
        };
        buffers.basename.clear();
        buffers.basename.push_str(core);
        buffers.basename.push_str(suffix);
        append_split_labels(
            output,
            &abs,
            prefix,
            &buffers.basename,
            ctx,
            display_name == "..",
            &mut buffers.styled_prefix,
            &mut buffers.styled_leaf,
            |output, text| append_lscolors_text(output, text, actual_path, metadata, ctx),
        );
    } else if ctx.hyperlink {
        buffers.styled_leaf.clear();
        append_lscolors_text(
            &mut buffers.styled_leaf,
            &buffers.display,
            actual_path,
            metadata,
            ctx,
        );
        let abs = normalize_path_lexical(&to_full_path_with_cwd(actual_path, &ctx.cwd));
        let mut cache = ctx.hyperlink_cache.borrow_mut();
        if display_name == ".." {
            cache.append_select_link(output, &abs, &buffers.styled_leaf);
        } else {
            cache.append_direct_link(output, &abs, &buffers.styled_leaf);
        }
    } else {
        append_lscolors_text(output, &buffers.display, actual_path, metadata, ctx);
    }
}

fn append_symlink_target(
    output: &mut String,
    link_path: &Path,
    target: &Path,
    target_metadata: Option<&fs::Metadata>,
    ctx: &Context,
    buffers: &mut NameRenderBuffers,
) {
    buffers.display.clear();
    append_escaped_terminal_text(&mut buffers.display, &target.to_string_lossy());
    let resolved = if target.is_absolute() {
        Some(target.to_path_buf())
    } else {
        link_path.parent().map(|parent| parent.join(target))
    };
    let Some(path) = resolved.as_deref() else {
        output.push_str(&buffers.display);
        return;
    };
    if ctx.classify {
        if let Some(suffix) = target_metadata.and_then(get_classify_suffix) {
            if !buffers.display.ends_with(suffix) {
                buffers.display.push(suffix);
            }
        }
    }
    let (split, suffix) = if buffers.display.len() > 1
        && ctx.classify
        && buffers.display.ends_with(['/', '*', '@', '|', '='])
    {
        buffers.display.split_at(buffers.display.len() - 1)
    } else {
        (buffers.display.as_str(), "")
    };
    let (prefix, core) = match split.rfind('/') {
        Some(index) if index + 1 < split.len() => (&split[..index + 1], &split[index + 1..]),
        _ => ("", split),
    };
    buffers.basename.clear();
    buffers.basename.push_str(core);
    buffers.basename.push_str(suffix);
    let style = ctx
        .lscolors
        .style_for_path_with_metadata(path, target_metadata)
        .or_else(|| ctx.lscolors.style_for_path(path))
        .map(Style::to_nu_ansi_term_style)
        .unwrap_or_default();
    append_split_labels(
        output,
        path,
        prefix,
        &buffers.basename,
        ctx,
        false,
        &mut buffers.styled_prefix,
        &mut buffers.styled_leaf,
        |output, text| append_painted_text(output, style, text, ctx.color_enabled),
    );
}

fn append_detailed_entry_name(
    output: &mut String,
    entry: &EntryInfo,
    ctx: &Context,
    buffers: &mut NameRenderBuffers,
) {
    if entry.is_symlink && entry.broken_symlink {
        if ctx.color_enabled {
            output.push_str("\x1b[48;2;255;0;0m\x1b[38;2;255;255;255m");
        }
        append_display_name(output, &entry.render_name, &entry.metadata, ctx);
        if ctx.show_targets {
            if let Some(target) = entry.symlink_target.as_ref() {
                output.push_str(" -> ");
                append_escaped_terminal_text(output, &target.to_string_lossy());
            }
        }
        if ctx.color_enabled {
            output.push_str("\x1b[0m");
        }
    } else {
        append_styled_name(
            output,
            &entry.render_name,
            &entry.actual_path,
            &entry.metadata,
            ctx,
            buffers,
        );
        if ctx.show_targets {
            if let Some(target) = entry.symlink_target.as_ref() {
                output.push_str(" -> ");
                append_symlink_target(
                    output,
                    &entry.actual_path,
                    target,
                    entry.target_metadata.as_ref(),
                    ctx,
                    buffers,
                );
            }
        }
    }
}

pub(crate) fn print_detailed_list(
    entries: &[EntryInfo],
    ctx: &Context,
    columns: &[DetailColumn],
) -> String {
    let (
        mut max_size_logical,
        mut max_size_true,
        mut max_dir_count,
        mut max_file_count,
        mut max_user,
        mut max_group,
        mut max_time,
    ) = (0, 0, 0, 0, 0, 0, 0);
    for e in entries {
        max_size_logical = max_size_logical.max(e.logical_size_str.len());
        max_size_true = max_size_true.max(e.true_size_str.len());
        max_dir_count = max_dir_count.max(e.dir_count_str.len());
        max_file_count = max_file_count.max(e.file_count_str.len());
        max_user = max_user.max(e.user_str.len());
        max_group = max_group.max(e.group_str.len());
        max_time = max_time.max(e.time_str.len());
    }
    let mut git_col_width = 0usize;
    if ctx.show_git {
        git_col_width += 2;
    }
    if ctx.show_git_repos {
        if git_col_width > 0 {
            git_col_width += 1;
        }
        git_col_width += 1;
    }
    if ctx.show_git_remote {
        if git_col_width > 0 {
            git_col_width += 1;
        }
        git_col_width += 1;
    }
    if ctx.header {
        max_size_logical = max_size_logical.max("SIZE".len());
        max_size_true = max_size_true.max("TSIZE".len());
        max_dir_count = max_dir_count.max("DIRS".len());
        max_file_count = max_file_count.max("FILES".len());
        max_user = max_user.max("OWNER".len());
        max_group = max_group.max("GROUP".len());
        max_time = max_time.max("MODIFIED".len());
    }

    let mut out = String::with_capacity(entries.len().saturating_mul(96) + 64);
    let append_header = |out: &mut String| {
        if ctx.color_enabled {
            let _ = write!(out, "{}", nu_ansi_term::Style::default().bold().prefix());
        }
        let header_start = out.len();
        for column in columns {
            if out.len() > header_start {
                out.push(' ');
            }
            let (text, width, right) = match column {
                DetailColumn::Perms => ("PERMS", 10, false),
                DetailColumn::SizeLogical => ("SIZE", max_size_logical, true),
                DetailColumn::SizeTrue => ("TSIZE", max_size_true, true),
                DetailColumn::DirCount => ("DIRS", max_dir_count, true),
                DetailColumn::FileCount => ("FILES", max_file_count, true),
                DetailColumn::Owner => ("OWNER", max_user, false),
                DetailColumn::Time => ("MODIFIED", max_time, false),
                DetailColumn::Group => ("GROUP", max_group, false),
                DetailColumn::Git => ("GIT", git_col_width.max(3), false),
            };
            append_padded_text(out, text, width, right);
        }
        if out.len() > header_start && !ctx.omit_name {
            out.push(' ');
        }
        if !ctx.omit_name {
            out.push_str("NAME");
        }
        if ctx.color_enabled {
            let _ = write!(out, "{}", nu_ansi_term::Style::default().bold().suffix());
        }
        out.push('\n');
    };
    if ctx.header && !ctx.reverse {
        append_header(&mut out);
    }

    let permission_styles =
        (ctx.color_enabled && !entries.is_empty() && columns.contains(&DetailColumn::Perms))
            .then(PermissionStyleFragments::new);
    let mut name_buffers = NameRenderBuffers::default();
    for e in entries {
        let row_start = out.len();
        for column in columns {
            if out.len() > row_start {
                out.push(' ');
            }
            match column {
                DetailColumn::Perms => {
                    let type_char = get_file_type_char(&e.metadata);
                    match type_char {
                        'd' => {
                            append_lscolors_text(&mut out, "d", &e.actual_path, &e.metadata, ctx)
                        }
                        'l' => append_painted_text(
                            &mut out,
                            nu_ansi_term::Color::LightCyan.bold(),
                            "l",
                            ctx.color_enabled,
                        ),
                        other => append_painted_char(
                            &mut out,
                            nu_ansi_term::Color::White.bold(),
                            other,
                            ctx.color_enabled,
                        ),
                    }
                    append_permissions(
                        &mut out,
                        e.metadata.permissions().mode(),
                        permission_styles.as_ref(),
                    );
                }
                DetailColumn::SizeLogical => append_styled_field(
                    &mut out,
                    &e.logical_size_str,
                    max_size_logical,
                    true,
                    nu_ansi_term::Color::LightCyan.bold(),
                    ctx.color_enabled,
                ),
                DetailColumn::SizeTrue => append_styled_field(
                    &mut out,
                    &e.true_size_str,
                    max_size_true,
                    true,
                    nu_ansi_term::Color::LightCyan.bold(),
                    ctx.color_enabled,
                ),
                DetailColumn::DirCount => append_styled_field(
                    &mut out,
                    &e.dir_count_str,
                    max_dir_count,
                    true,
                    nu_ansi_term::Color::Yellow.bold(),
                    ctx.color_enabled,
                ),
                DetailColumn::FileCount => append_styled_field(
                    &mut out,
                    &e.file_count_str,
                    max_file_count,
                    true,
                    nu_ansi_term::Color::Yellow.bold(),
                    ctx.color_enabled,
                ),
                DetailColumn::Owner => append_padded_text(&mut out, &e.user_str, max_user, false),
                DetailColumn::Time => append_styled_field(
                    &mut out,
                    &e.time_str,
                    max_time,
                    false,
                    nu_ansi_term::Style::default().dimmed(),
                    ctx.color_enabled,
                ),
                DetailColumn::Group => append_padded_text(&mut out, &e.group_str, max_group, false),
                DetailColumn::Git => {
                    let mut git_width = 0;
                    if ctx.show_git {
                        let (staged, unstaged) = e.git_status.unwrap_or(('-', '-'));
                        append_painted_char(
                            &mut out,
                            git_symbol_style(staged),
                            staged,
                            ctx.color_enabled,
                        );
                        append_painted_char(
                            &mut out,
                            git_symbol_style(unstaged),
                            unstaged,
                            ctx.color_enabled,
                        );
                        git_width += 2;
                    }
                    if ctx.show_git_remote {
                        if ctx.show_git {
                            out.push(' ');
                            git_width += 1;
                        }
                        let status = e.repo_remote_status.unwrap_or(' ');
                        append_painted_char(
                            &mut out,
                            git_remote_status_style(status),
                            status,
                            ctx.color_enabled,
                        );
                        git_width += 1;
                    }
                    if ctx.show_git_repos {
                        if ctx.show_git || ctx.show_git_remote {
                            out.push(' ');
                            git_width += 1;
                        }
                        let status = e.repo_status.unwrap_or(' ');
                        append_painted_char(
                            &mut out,
                            git_repo_status_style(status),
                            status,
                            ctx.color_enabled,
                        );
                        git_width += 1;
                    }
                    append_spaces(&mut out, git_col_width.max(3).saturating_sub(git_width));
                }
            }
        }
        if !ctx.omit_name {
            if out.len() > row_start {
                out.push(' ');
            }
            append_detailed_entry_name(&mut out, e, ctx, &mut name_buffers);
        }
        out.push('\n');
    }
    if ctx.header && ctx.reverse {
        append_header(&mut out);
    }
    out
}

// Pre-append renderer retained only as the byte-parity oracle for this optimization.
#[cfg(test)]
fn legacy_print_detailed_list(
    entries: &[EntryInfo],
    ctx: &Context,
    columns: &[DetailColumn],
) -> String {
    let (
        mut max_size_logical,
        mut max_size_true,
        mut max_dir_count,
        mut max_file_count,
        mut max_user,
        mut max_group,
        mut max_time,
    ) = (0, 0, 0, 0, 0, 0, 0);
    for e in entries {
        max_size_logical = max_size_logical.max(e.logical_size_str.len());
        max_size_true = max_size_true.max(e.true_size_str.len());
        max_dir_count = max_dir_count.max(e.dir_count_str.len());
        max_file_count = max_file_count.max(e.file_count_str.len());
        max_user = max_user.max(e.user_str.len());
        max_group = max_group.max(e.group_str.len());
        max_time = max_time.max(e.time_str.len());
    }
    let mut git_col_width = 0usize;
    if ctx.show_git {
        git_col_width += 2;
    }
    if ctx.show_git_repos {
        if git_col_width > 0 {
            git_col_width += 1;
        }
        git_col_width += 1;
    }
    if ctx.show_git_remote {
        if git_col_width > 0 {
            git_col_width += 1;
        }
        git_col_width += 1;
    }
    if ctx.header {
        max_size_logical = max_size_logical.max("SIZE".len());
        max_size_true = max_size_true.max("TSIZE".len());
        max_dir_count = max_dir_count.max("DIRS".len());
        max_file_count = max_file_count.max("FILES".len());
        max_user = max_user.max("OWNER".len());
        max_group = max_group.max("GROUP".len());
        max_time = max_time.max("MODIFIED".len());
    }

    let mut out = String::with_capacity(entries.len().saturating_mul(96) + 64);
    let header_row = if ctx.header {
        let mut header = String::new();
        for column in columns {
            if !header.is_empty() {
                header.push(' ');
            }
            match column {
                DetailColumn::Perms => {
                    header.push_str(&format!("{:<10}", "PERMS"));
                }
                DetailColumn::SizeLogical => {
                    header.push_str(&format!("{:>width$}", "SIZE", width = max_size_logical));
                }
                DetailColumn::SizeTrue => {
                    header.push_str(&format!("{:>width$}", "TSIZE", width = max_size_true));
                }
                DetailColumn::DirCount => {
                    header.push_str(&format!("{:>width$}", "DIRS", width = max_dir_count));
                }
                DetailColumn::FileCount => {
                    header.push_str(&format!("{:>width$}", "FILES", width = max_file_count));
                }
                DetailColumn::Owner => {
                    header.push_str(&format!("{:<width$}", "OWNER", width = max_user));
                }
                DetailColumn::Time => {
                    header.push_str(&format!("{:<width$}", "MODIFIED", width = max_time));
                }
                DetailColumn::Group => {
                    header.push_str(&format!("{:<width$}", "GROUP", width = max_group));
                }
                DetailColumn::Git => {
                    header.push_str(&format!("{:<width$}", "GIT", width = git_col_width.max(3)));
                }
            }
        }
        if !header.is_empty() && !ctx.omit_name {
            header.push(' ');
        }
        if !ctx.omit_name {
            header.push_str("NAME");
        }
        paint_if_enabled(
            nu_ansi_term::Style::default().bold(),
            &header,
            ctx.color_enabled,
        )
    } else {
        String::new()
    };

    if ctx.header && !ctx.reverse {
        out.push_str(&header_row);
        out.push('\n');
    }

    for e in entries {
        let mut row = String::new();
        for column in columns {
            if !row.is_empty() {
                row.push(' ');
            }
            match column {
                DetailColumn::Perms => {
                    let type_char = get_file_type_char(&e.metadata);
                    let ft = if type_char == 'd' {
                        paint_text_with_lscolors("d", &e.actual_path, &e.metadata, ctx)
                    } else if type_char == 'l' {
                        paint_if_enabled(
                            nu_ansi_term::Color::LightCyan.bold(),
                            "l",
                            ctx.color_enabled,
                        )
                    } else {
                        paint_if_enabled(
                            nu_ansi_term::Color::White.bold(),
                            &type_char.to_string(),
                            ctx.color_enabled,
                        )
                    };
                    row.push_str(&ft);
                    row.push_str(&format_permissions(
                        e.metadata.permissions().mode(),
                        ctx.color_enabled,
                    ));
                }
                DetailColumn::SizeLogical => {
                    let size_text =
                        format!("{:>width$}", e.logical_size_str, width = max_size_logical);
                    row.push_str(&paint_if_enabled(
                        nu_ansi_term::Color::LightCyan.bold(),
                        &size_text,
                        ctx.color_enabled,
                    ));
                }
                DetailColumn::SizeTrue => {
                    let size_text = format!("{:>width$}", e.true_size_str, width = max_size_true);
                    row.push_str(&paint_if_enabled(
                        nu_ansi_term::Color::LightCyan.bold(),
                        &size_text,
                        ctx.color_enabled,
                    ));
                }
                DetailColumn::DirCount => {
                    let count_text = format!("{:>width$}", e.dir_count_str, width = max_dir_count);
                    row.push_str(&paint_if_enabled(
                        nu_ansi_term::Color::Yellow.bold(),
                        &count_text,
                        ctx.color_enabled,
                    ));
                }
                DetailColumn::FileCount => {
                    let count_text =
                        format!("{:>width$}", e.file_count_str, width = max_file_count);
                    row.push_str(&paint_if_enabled(
                        nu_ansi_term::Color::Yellow.bold(),
                        &count_text,
                        ctx.color_enabled,
                    ));
                }
                DetailColumn::Owner => {
                    row.push_str(&format!("{:<width$}", e.user_str, width = max_user));
                }
                DetailColumn::Time => {
                    let time_text = format!("{:<width$}", e.time_str, width = max_time);
                    row.push_str(&fsx::terminal::dim_text(&time_text, ctx.color_enabled));
                }
                DetailColumn::Group => {
                    row.push_str(&format!("{:<width$}", e.group_str, width = max_group));
                }
                DetailColumn::Git => {
                    let mut git_width = 0usize;
                    if ctx.show_git {
                        let (staged, unstaged) = e.git_status.unwrap_or(('-', '-'));
                        row.push_str(&paint_if_enabled(
                            git_symbol_style(staged),
                            &staged.to_string(),
                            ctx.color_enabled,
                        ));
                        row.push_str(&paint_if_enabled(
                            git_symbol_style(unstaged),
                            &unstaged.to_string(),
                            ctx.color_enabled,
                        ));
                        git_width += 2;
                    }
                    if ctx.show_git_remote {
                        if ctx.show_git {
                            row.push(' ');
                            git_width += 1;
                        }
                        let remote_status = e.repo_remote_status.unwrap_or(' ');
                        row.push_str(&paint_if_enabled(
                            git_remote_status_style(remote_status),
                            &remote_status.to_string(),
                            ctx.color_enabled,
                        ));
                        git_width += 1;
                    }
                    if ctx.show_git_repos {
                        if ctx.show_git || ctx.show_git_remote {
                            row.push(' ');
                            git_width += 1;
                        }
                        let repo_status = e.repo_status.unwrap_or(' ');
                        row.push_str(&paint_if_enabled(
                            git_repo_status_style(repo_status),
                            &repo_status.to_string(),
                            ctx.color_enabled,
                        ));
                        git_width += 1;
                    }
                    for _ in git_width..git_col_width.max(3) {
                        row.push(' ');
                    }
                }
            }
        }
        if !row.is_empty() && !ctx.omit_name {
            row.push(' ');
        }
        if ctx.omit_name {
            out.push_str(&row);
            out.push('\n');
            continue;
        }
        if e.is_symlink && e.broken_symlink {
            let mut broken_text = get_display_name_text(&e.render_name, &e.metadata, ctx);
            if ctx.show_targets {
                if let Some(target) = e.symlink_target.as_ref() {
                    broken_text.push_str(" -> ");
                    broken_text.push_str(&escape_terminal_text(&target.to_string_lossy()));
                }
            }
            row.push_str(&highlight_broken_symlink_text(
                &broken_text,
                ctx.color_enabled,
            ));
        } else {
            row.push_str(&get_styled_name(
                &e.render_name,
                &e.actual_path,
                &e.metadata,
                ctx,
            ));
            if ctx.show_targets {
                if let Some(target) = e.symlink_target.as_ref() {
                    row.push_str(" -> ");
                    row.push_str(&get_symlink_target_display(
                        &e.actual_path,
                        target,
                        e.target_metadata.as_ref(),
                        ctx,
                    ));
                }
            }
        }
        out.push_str(&row);
        out.push('\n');
    }

    if ctx.header && ctx.reverse {
        out.push_str(&header_row);
        out.push('\n');
    }

    out
}

pub(crate) fn get_styled_name(
    display_name: &str,
    actual_path: &Path,
    metadata: &fs::Metadata,
    ctx: &Context,
) -> String {
    let name = get_display_name_text(display_name, metadata, ctx);
    if ctx.absolute {
        let abs_path = normalize_path_lexical(&to_full_path_with_cwd(actual_path, &ctx.cwd));
        let abs_text = abs_path.to_string_lossy().into_owned();
        let escaped_abs_text = escape_terminal_text(&abs_text);
        let suffix = name.strip_prefix(escaped_abs_text.as_str()).unwrap_or("");
        let (prefix, basename_core) = match escaped_abs_text.rfind('/') {
            Some(idx) if idx + 1 < escaped_abs_text.len() => {
                (&escaped_abs_text[..idx + 1], &escaped_abs_text[idx + 1..])
            }
            _ => ("", escaped_abs_text.as_str()),
        };
        let basename = format!("{}{}", basename_core, suffix);
        let styled_basename = paint_text_with_lscolors(&basename, actual_path, metadata, ctx);
        let styled_prefix = if prefix.is_empty() {
            String::new()
        } else if !ctx.color_enabled {
            prefix.to_string()
        } else {
            format!("\x1b[38;2;255;255;255m{}\x1b[0m", prefix)
        };

        if ctx.hyperlink {
            return ctx
                .hyperlink_cache
                .borrow_mut()
                .split_path_link_with_leaf_selection(
                    &abs_path,
                    &styled_prefix,
                    &styled_basename,
                    display_name == "..",
                );
        }

        return format!("{}{}", styled_prefix, styled_basename);
    }
    let painted = paint_text_with_lscolors(&name, actual_path, metadata, ctx);
    if ctx.hyperlink {
        return hyperlink_path(
            actual_path,
            &painted,
            &ctx.cwd,
            &ctx.hyperlink_cache,
            display_name == "..",
        );
    }
    painted
}

pub(crate) fn render_entry_name(entry: &EntryInfo, ctx: &Context) -> String {
    if entry.is_symlink && entry.broken_symlink {
        let mut broken_text = get_display_name_text(&entry.render_name, &entry.metadata, ctx);
        if ctx.show_targets {
            if let Some(target) = entry.symlink_target.as_ref() {
                broken_text.push_str(" -> ");
                broken_text.push_str(&escape_terminal_text(&target.to_string_lossy()));
            }
        }
        return highlight_broken_symlink_text(&broken_text, ctx.color_enabled);
    }

    let mut output = get_styled_name(&entry.render_name, &entry.actual_path, &entry.metadata, ctx);
    if ctx.show_targets {
        if let Some(target) = entry.symlink_target.as_ref() {
            output.push_str(" -> ");
            output.push_str(&get_symlink_target_display(
                &entry.actual_path,
                target,
                entry.target_metadata.as_ref(),
                ctx,
            ));
        }
    }
    output
}

fn paint_text_with_lscolors(
    text: &str,
    path: &Path,
    metadata: &fs::Metadata,
    ctx: &Context,
) -> String {
    if !ctx.color_enabled {
        return text.to_string();
    }
    let metadata_type = metadata.file_type();
    let executable = metadata.permissions().mode() & 0o111 != 0;
    if let Some(code) = fsx::colors::color_code_for_path(
        &path.to_string_lossy(),
        metadata_type.is_dir(),
        metadata_type.is_symlink(),
        false,
        executable,
        &ctx.fsx_colors,
    ) {
        return format!("\x1b[{code}m{text}\x1b[0m");
    }
    match ctx
        .lscolors
        .style_for_path_with_metadata(path, Some(metadata))
    {
        Some(style) => {
            let ansi_style = Style::to_nu_ansi_term_style(style);
            if ansi_style == nu_ansi_term::Style::default() {
                text.to_string()
            } else {
                ansi_style.paint(text).to_string()
            }
        }
        None => text.to_string(),
    }
}

fn get_classify_suffix(metadata: &fs::Metadata) -> Option<char> {
    let file_type = metadata.file_type();
    if file_type.is_symlink() {
        Some('@')
    } else if file_type.is_dir() {
        Some('/')
    } else if file_type.is_fifo() {
        Some('|')
    } else if file_type.is_socket() {
        Some('=')
    } else if metadata.permissions().mode() & 0o111 != 0 {
        Some('*')
    } else {
        None
    }
}

pub(crate) fn get_display_name_text(
    display_name: &str,
    metadata: &fs::Metadata,
    ctx: &Context,
) -> String {
    let mut name = display_name.to_string();
    if ctx.classify {
        if let Some(suffix) = get_classify_suffix(metadata) {
            name.push(suffix);
        }
    }
    escape_terminal_text(&name)
}

pub(crate) fn get_file_type_char(metadata: &fs::Metadata) -> char {
    let file_type = metadata.file_type();
    if file_type.is_dir() {
        'd'
    } else if file_type.is_symlink() {
        'l'
    } else if file_type.is_fifo() {
        'p'
    } else if file_type.is_socket() {
        's'
    } else if file_type.is_block_device() {
        'b'
    } else if file_type.is_char_device() {
        'c'
    } else {
        '-'
    }
}

pub(crate) fn highlight_broken_symlink_text(text: &str, color_enabled: bool) -> String {
    if color_enabled {
        format!("\x1b[48;2;255;0;0m\x1b[38;2;255;255;255m{}\x1b[0m", text)
    } else {
        text.to_string()
    }
}

fn hyperlink_path(
    path: &Path,
    text: &str,
    cwd: &Path,
    cache: &std::cell::RefCell<fsx::terminal::HyperlinkCache>,
    select_entry: bool,
) -> String {
    let abs = normalize_path_lexical(&to_full_path_with_cwd(path, cwd));
    if select_entry {
        cache.borrow_mut().select_link(&abs, text)
    } else {
        cache.borrow_mut().direct_link(&abs, text)
    }
}

pub(crate) fn write_cache_raw_paths(
    dir_paths: &[PathBuf],
    file_paths: &[PathBuf],
) -> io::Result<()> {
    fsx::path_cache::write_raw_paths(dir_paths, file_paths)
}

pub(crate) fn get_symlink_target_display(
    link_path: &Path,
    target: &Path,
    target_metadata: Option<&fs::Metadata>,
    ctx: &Context,
) -> String {
    let mut display_text = escape_terminal_text(&target.to_string_lossy());
    let resolved_target = if target.is_absolute() {
        Some(target.to_path_buf())
    } else {
        link_path.parent().map(|p| p.join(target))
    };

    if let Some(path) = resolved_target.as_deref() {
        if ctx.classify {
            if let Some(m) = target_metadata {
                if let Some(suffix) = get_classify_suffix(m) {
                    if !display_text.ends_with(suffix) {
                        display_text.push(suffix);
                    }
                }
            }
        }

        let (split_text, trailing_suffix) = if display_text.len() > 1 && ctx.classify {
            let last_char = display_text.chars().last().unwrap();
            if ['/', '*', '@', '|', '='].contains(&last_char) {
                (
                    &display_text[..display_text.len() - 1],
                    &display_text[display_text.len() - 1..],
                )
            } else {
                (display_text.as_str(), "")
            }
        } else {
            (display_text.as_str(), "")
        };

        let (prefix, basename) = match split_text.rfind('/') {
            Some(idx) if idx + 1 < split_text.len() => {
                (&split_text[..idx + 1], &split_text[idx + 1..])
            }
            _ => ("", split_text),
        };
        let basename_with_suffix = format!("{}{}", basename, trailing_suffix);
        let target_style = ctx
            .lscolors
            .style_for_path_with_metadata(path, target_metadata)
            .or_else(|| ctx.lscolors.style_for_path(path));
        let styled_basename = match target_style {
            Some(style) => {
                let ansi_style = Style::to_nu_ansi_term_style(style);
                if !ctx.color_enabled || ansi_style == nu_ansi_term::Style::default() {
                    basename_with_suffix
                } else {
                    ansi_style.paint(basename_with_suffix).to_string()
                }
            }
            None => basename_with_suffix,
        };

        let styled_prefix = if prefix.is_empty() {
            String::new()
        } else if !ctx.color_enabled {
            prefix.to_string()
        } else {
            format!("\x1b[38;2;255;255;255m{}\x1b[0m", prefix)
        };

        if ctx.hyperlink {
            return ctx
                .hyperlink_cache
                .borrow_mut()
                .split_path_link_with_leaf_selection(
                    path,
                    &styled_prefix,
                    &styled_basename,
                    false,
                );
        }

        if styled_prefix.is_empty() {
            styled_basename
        } else {
            format!("{}{}", styled_prefix, styled_basename)
        }
    } else {
        display_text
    }
}

pub(crate) fn format_permissions(mode: u32, color_enabled: bool) -> String {
    if !color_enabled {
        let mut plain = String::new();
        for (mask, special_mask, normal) in [
            (0o400, 0, 'r'),
            (0o200, 0, 'w'),
            (0o100, 0o4000, 'x'),
            (0o040, 0, 'r'),
            (0o020, 0, 'w'),
            (0o010, 0o2000, 'x'),
            (0o004, 0, 'r'),
            (0o002, 0, 'w'),
            (0o001, 0o1000, 'x'),
        ] {
            let special = match (special_mask, normal) {
                (0o4000, 'x') => Some(if mode & mask != 0 { 's' } else { 'S' }),
                (0o2000, 'x') => Some(if mode & mask != 0 { 's' } else { 'S' }),
                (0o1000, 'x') => Some(if mode & mask != 0 { 't' } else { 'T' }),
                _ => None,
            };
            plain.push(if special_mask != 0 && mode & special_mask != 0 {
                special.unwrap()
            } else if mode & mask != 0 {
                normal
            } else {
                '-'
            });
        }
        return plain;
    }

    let p = [
        (0o400, 0, 'r', nu_ansi_term::Color::LightYellow.bold()),
        (0o200, 0, 'w', nu_ansi_term::Color::LightRed.bold()),
        (0o100, 0o4000, 'x', nu_ansi_term::Color::LightGreen.bold()),
        // Keep group/other permissions in the same color families, but dimmer.
        (
            0o040,
            0,
            'r',
            nu_ansi_term::Color::Rgb(180, 180, 120).normal(),
        ),
        (
            0o020,
            0,
            'w',
            nu_ansi_term::Color::Rgb(190, 120, 120).normal(),
        ),
        (
            0o010,
            0o2000,
            'x',
            nu_ansi_term::Color::Rgb(120, 180, 120).normal(),
        ),
        (
            0o004,
            0,
            'r',
            nu_ansi_term::Color::Rgb(180, 180, 120).normal(),
        ),
        (
            0o002,
            0,
            'w',
            nu_ansi_term::Color::Rgb(190, 120, 120).normal(),
        ),
        (
            0o001,
            0o1000,
            'x',
            nu_ansi_term::Color::Rgb(120, 180, 120).normal(),
        ),
    ];
    let mut s = String::new();
    let dash = nu_ansi_term::Color::Fixed(236).paint("-");
    for (mask, special_mask, normal, style) in p.iter() {
        let special = match (*special_mask, *normal) {
            (0o4000, 'x') => Some(if mode & mask != 0 { 's' } else { 'S' }),
            (0o2000, 'x') => Some(if mode & mask != 0 { 's' } else { 'S' }),
            (0o1000, 'x') => Some(if mode & mask != 0 { 't' } else { 'T' }),
            _ => None,
        };
        if *special_mask != 0 && mode & special_mask != 0 {
            s.push_str(&style.paint(special.unwrap().to_string()).to_string());
        } else if mode & mask != 0 {
            s.push_str(&style.paint(normal.to_string()).to_string());
        } else {
            s.push_str(&dash.to_string());
        }
    }
    s
}

pub(crate) fn format_size(size: u64) -> String {
    fsx::format_size_compact(size)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn detail_context(cwd: &Path) -> Context {
        let colors = "di=1;34:ln=1;36:ex=1;32:*.gz=31:*.tar.gz=35";
        Context {
            lscolors: lscolors::LsColors::from_string(colors),
            fsx_colors: fsx::colors::parse_ls_colors_value(colors),
            color_enabled: false,
            omit_name: false,
            classify: true,
            show_perms: true,
            show_size_logical: true,
            show_size_true: true,
            replace_size_with_true: true,
            show_counts: true,
            show_owner: true,
            show_group: true,
            show_time: true,
            hyperlink: false,
            show_targets: true,
            absolute: false,
            dereference: false,
            show_git: true,
            show_git_repos: true,
            show_git_remote: true,
            dedupe_hardlinks: false,
            reverse: false,
            header: false,
            column_preference: Vec::new(),
            sort_by: SortBy::Size,
            sort_counts_total: false,
            sort_reverse: false,
            cwd: cwd.to_path_buf(),
            hyperlink_cache: std::cell::RefCell::new(fsx::terminal::HyperlinkCache::default()),
        }
    }

    fn detail_entry(path: &Path, display_name: &str) -> EntryInfo {
        let metadata = fs::symlink_metadata(path).unwrap();
        let is_symlink = metadata.is_symlink();
        let target_metadata = is_symlink.then(|| fs::metadata(path).ok()).flatten();
        EntryInfo {
            display_name: display_name.into(),
            render_name: display_name.into(),
            actual_path: path.into(),
            is_symlink,
            is_dir: metadata.is_dir(),
            is_target_dir: target_metadata.as_ref().is_some_and(fs::Metadata::is_dir),
            is_hidden: display_name.starts_with('.'),
            logical_size_str: "1.0G".into(),
            true_size_str: "16.0K".into(),
            dir_count_str: "2".into(),
            file_count_str: "7".into(),
            user_str: "工程".into(),
            group_str: "grüp".into(),
            time_str: "12 Oct  2025".into(),
            final_size: 1024,
            dir_count: 2,
            file_count: 7,
            sort_mtime: 0,
            size_sort_name: display_name.into(),
            type_rank: 0,
            count_sort_key: 2,
            symlink_target: is_symlink.then(|| fs::read_link(path).unwrap()),
            broken_symlink: is_symlink && target_metadata.is_none(),
            target_metadata,
            metadata,
            git_status: Some(('M', '?')),
            repo_status: Some('+'),
            repo_remote_status: Some('↑'),
        }
    }

    #[test]
    fn append_detailed_list_is_byte_identical_to_preoptimization_renderer() {
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::symlink;

        let root = tempfile::tempdir().unwrap();
        let listing = root.path().join("listing");
        fs::create_dir(&listing).unwrap();
        fs::create_dir(listing.join("folder")).unwrap();
        let long_name = format!("{}.tar.gz", "x".repeat(180));
        let control_name = "é 工\n\t\u{85}\x1b\x7f";
        for name in ["plain", "run", &long_name, control_name] {
            fs::write(listing.join(name), b"payload").unwrap();
        }
        fs::set_permissions(listing.join("run"), fs::Permissions::from_mode(0o4751)).unwrap();
        fs::write(listing.join("folder/target"), b"target").unwrap();
        symlink("folder/target", listing.join("working")).unwrap();
        symlink(listing.join("folder"), listing.join("absolute-link")).unwrap();
        symlink("missing\n\x1b\x7f", listing.join("broken")).unwrap();
        symlink("run", listing.join("executable-link")).unwrap();
        symlink("folder/", listing.join("trailing-directory-link")).unwrap();
        let fifo_path = listing.join("fifo");
        let fifo_cstr = std::ffi::CString::new(fifo_path.as_os_str().as_bytes()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(fifo_cstr.as_ptr(), 0o600) }, 0);
        let socket_path = listing.join("socket");
        let _socket = std::os::unix::net::UnixListener::bind(&socket_path).unwrap();
        let raw_name = std::ffi::OsStr::from_bytes(b"raw-\xff%\n");
        fs::write(listing.join(raw_name), b"raw bytes").unwrap();
        let mut entries = vec![
            detail_entry(&listing, "."),
            detail_entry(&listing.join(".."), ".."),
            detail_entry(&listing.join("folder"), "folder"),
            detail_entry(&listing.join("plain"), "plain"),
            detail_entry(&listing.join("run"), "run"),
            detail_entry(&listing.join(&long_name), &long_name),
            detail_entry(&listing.join(control_name), control_name),
            detail_entry(&listing.join("working"), "working"),
            detail_entry(&listing.join("absolute-link"), "absolute-link"),
            detail_entry(&listing.join("broken"), "broken"),
            detail_entry(&listing.join(raw_name), &raw_name.to_string_lossy()),
            detail_entry(&listing.join("executable-link"), "executable-link"),
            detail_entry(
                &listing.join("trailing-directory-link"),
                "trailing-directory-link",
            ),
            detail_entry(&fifo_path, "fifo"),
            detail_entry(&socket_path, "socket"),
        ];
        entries[3].user_str = "user-name-with-a-long-column".into();
        entries[3].group_str = "group-name-with-a-long-column".into();
        entries[3].true_size_str = "124.0G".into();
        entries[4].file_count_str = "12345".into();
        let ordinary = [
            DetailColumn::Perms,
            DetailColumn::SizeTrue,
            DetailColumn::Owner,
            DetailColumn::Time,
        ];
        let reordered = [
            DetailColumn::Git,
            DetailColumn::Group,
            DetailColumn::Perms,
            DetailColumn::FileCount,
            DetailColumn::Time,
            DetailColumn::Owner,
            DetailColumn::SizeLogical,
            DetailColumn::DirCount,
            DetailColumn::SizeTrue,
        ];
        let repeated = [
            DetailColumn::SizeTrue,
            DetailColumn::Perms,
            DetailColumn::SizeTrue,
        ];
        for flags in 0..256 {
            let mut ctx = detail_context(&listing);
            ctx.color_enabled = flags & 1 != 0;
            ctx.hyperlink = flags & 2 != 0;
            ctx.absolute = flags & 4 != 0;
            ctx.classify = flags & 8 != 0;
            ctx.show_targets = flags & 16 != 0;
            ctx.header = flags & 32 != 0;
            ctx.reverse = flags & 64 != 0;
            ctx.omit_name = flags & 128 != 0;
            for entry in &mut entries {
                entry.render_name = if ctx.absolute {
                    normalize_path_lexical(&entry.actual_path)
                        .to_string_lossy()
                        .into_owned()
                } else {
                    entry.display_name.clone()
                };
            }
            for columns in [
                ordinary.as_slice(),
                reordered.as_slice(),
                repeated.as_slice(),
                &[],
            ] {
                let old = legacy_print_detailed_list(&entries, &ctx, columns);
                let appended = print_detailed_list(&entries, &ctx, columns);
                assert_eq!(appended, old, "flags={flags}, columns={columns:?}");
            }
        }
        let mut ctx = detail_context(&listing);
        ctx.hyperlink = true;
        for entry in &mut entries {
            entry.render_name.clone_from(&entry.display_name);
        }
        let parent = print_detailed_list(&entries[1..2], &ctx, &[]);
        assert!(parent.contains(&format!("?select={}", root.path().display())));
        let direct = print_detailed_list(&entries[2..3], &ctx, &[]);
        assert!(!direct.contains("?select="));
        assert!(direct.contains("folder/"));
        let broken = print_detailed_list(&entries[9..10], &ctx, &[]);
        assert_eq!(broken, "broken@ -> missing\\n\\u{1b}\\x7f\n");
    }

    #[test]
    fn append_git_columns_preserve_partial_modes_and_missing_statuses() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("file");
        fs::write(&path, b"payload").unwrap();
        let mut entry = detail_entry(&path, "file");
        for missing in [false, true] {
            if missing {
                entry.git_status = None;
                entry.repo_remote_status = None;
                entry.repo_status = None;
            }
            for flags in 0..8 {
                for color in [false, true] {
                    let mut ctx = detail_context(root.path());
                    ctx.color_enabled = color;
                    ctx.show_git = flags & 1 != 0;
                    ctx.show_git_remote = flags & 2 != 0;
                    ctx.show_git_repos = flags & 4 != 0;
                    ctx.header = true;
                    for columns in [
                        &[DetailColumn::Git][..],
                        &[DetailColumn::Owner, DetailColumn::Git, DetailColumn::Time][..],
                    ] {
                        assert_eq!(
                            print_detailed_list(std::slice::from_ref(&entry), &ctx, columns),
                            legacy_print_detailed_list(std::slice::from_ref(&entry), &ctx, columns),
                            "flags={flags}, color={color}, missing={missing}",
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn append_permission_fragments_match_all_special_bit_combinations() {
        let styles = PermissionStyleFragments::new();
        let mut output = String::new();
        for mode in 0..=0o7777 {
            for color in [false, true] {
                output.clear();
                append_permissions(&mut output, mode, color.then_some(&styles));
                assert_eq!(
                    output,
                    format_permissions(mode, color),
                    "mode={mode:o}, color={color}"
                );
            }
        }
    }

    #[test]
    fn append_fields_and_escape_rules_preserve_unicode_and_control_bytes() {
        for text in [
            "",
            "ascii",
            "工程",
            "é \n\t",
            "\x00\x1b\x7f\u{85}",
            "\x1b[0m",
        ] {
            let mut escaped = String::from("prefix");
            append_escaped_terminal_text(&mut escaped, text);
            assert_eq!(escaped, format!("prefix{}", escape_terminal_text(text)));
            for width in [0, 1, 8, 80] {
                for right in [false, true] {
                    let expected = if right {
                        format!("{text:>width$}")
                    } else {
                        format!("{text:<width$}")
                    };
                    let mut plain = String::from("prefix");
                    append_padded_text(&mut plain, text, width, right);
                    assert_eq!(plain, format!("prefix{expected}"));
                    let mut styled = String::from("prefix");
                    append_styled_field(
                        &mut styled,
                        text,
                        width,
                        right,
                        nu_ansi_term::Color::LightCyan.bold(),
                        true,
                    );
                    assert_eq!(
                        styled,
                        format!(
                            "prefix{}",
                            nu_ansi_term::Color::LightCyan.bold().paint(&expected)
                        )
                    );
                }
            }
        }
    }

    #[test]
    fn append_name_scratch_reuses_storage_for_shorter_rows() {
        let root = tempfile::tempdir().unwrap();
        let long_name = "x".repeat(200);
        fs::write(root.path().join(&long_name), b"long").unwrap();
        fs::write(root.path().join("x"), b"short").unwrap();
        let mut ctx = detail_context(root.path());
        ctx.absolute = true;
        ctx.hyperlink = true;
        ctx.color_enabled = true;
        let mut scratch = NameRenderBuffers::default();
        let mut output = String::new();
        for name in [&long_name, "x"] {
            let path = root.path().join(name);
            let entry = detail_entry(&path, &path.to_string_lossy());
            append_detailed_entry_name(&mut output, &entry, &ctx, &mut scratch);
            if name == long_name {
                let pointers = [
                    scratch.display.as_ptr(),
                    scratch.escaped_path.as_ptr(),
                    scratch.basename.as_ptr(),
                    scratch.styled_prefix.as_ptr(),
                    scratch.styled_leaf.as_ptr(),
                ];
                output.clear();
                let short_path = root.path().join("x");
                let short = detail_entry(&short_path, &short_path.to_string_lossy());
                append_detailed_entry_name(&mut output, &short, &ctx, &mut scratch);
                assert_eq!(
                    pointers,
                    [
                        scratch.display.as_ptr(),
                        scratch.escaped_path.as_ptr(),
                        scratch.basename.as_ptr(),
                        scratch.styled_prefix.as_ptr(),
                        scratch.styled_leaf.as_ptr()
                    ]
                );
            }
        }
    }

    #[test]
    fn dot_pinning_is_stable_and_handles_duplicate_names() {
        let mut names = ["z", "..", "b", ".", "a", "..", ".", "c"];
        pin_dot_entries_in_place(&mut names, |name| name);
        assert_eq!(names, [".", ".", "..", "..", "z", "b", "a", "c"]);
        let mut empty: [&str; 0] = [];
        pin_dot_entries_in_place(&mut empty, |name| name);
    }

    #[test]
    fn lexical_path_normalization_removes_redundant_components() {
        assert_eq!(
            normalize_path_lexical(Path::new("/home/lewis/./.xbindkeys")),
            PathBuf::from("/home/lewis/.xbindkeys")
        );
    }

    #[test]
    fn size_formatting_preserves_small_sizes_and_units() {
        assert_eq!(format_size(0), "0B");
        assert_eq!(format_size(4096), "4.0K");
        assert_eq!(format_size(1024 * 1024), "1.0M");
    }

    #[test]
    fn terminal_controls_are_escaped_before_rendering() {
        assert_eq!(escape_terminal_text("a\n\tb\x7f"), "a\\n\\tb\\x7f");
    }

    #[test]
    fn basename_hyperlinks_target_the_entry_directly() {
        let cache = std::cell::RefCell::new(fsx::terminal::HyperlinkCache::default());
        let rendered = hyperlink_path(
            Path::new("/tmp/fsx/folder"),
            "folder/",
            Path::new("/tmp"),
            &cache,
            false,
        );
        assert_eq!(
            rendered,
            "\x1b]8;;file:///tmp/fsx/folder\x1b\\folder/\x1b]8;;\x1b\\"
        );
        assert!(!rendered.contains("?select="));
    }

    #[test]
    fn parent_entry_hyperlink_selects_the_parent_in_its_parent() {
        let cache = std::cell::RefCell::new(fsx::terminal::HyperlinkCache::default());
        let rendered = hyperlink_path(
            Path::new("/tmp/fsx"),
            "../",
            Path::new("/tmp/fsx/folder"),
            &cache,
            true,
        );
        assert_eq!(
            rendered,
            "\x1b]8;;file:///tmp/?select=/tmp/fsx\x1b\\../\x1b]8;;\x1b\\"
        );
    }

    #[test]
    fn plain_permissions_preserve_special_bits() {
        assert_eq!(format_permissions(0o4755, false), "rwsr-xr-x");
        assert_eq!(format_permissions(0o1777, false), "rwxrwxrwt");
    }
}
