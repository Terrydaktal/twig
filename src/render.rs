mod fast;
mod fields;
mod names;
pub(crate) use fast::*;
use fields::*;
pub(crate) use names::*;
#[cfg(test)]
mod oracle;
#[cfg(test)]
mod tests;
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
        CStr::from_ptr((*entry).pw_name)
            .to_str()
            .ok()
            .map(str::to_owned)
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
        CStr::from_ptr((*entry).gr_name)
            .to_str()
            .ok()
            .map(str::to_owned)
    }
    #[cfg(not(unix))]
    {
        let _ = gid;
        None
    }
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
                    append_mode(
                        &mut out,
                        &e.metadata,
                        &e.actual_path,
                        ctx,
                        permission_styles.as_ref(),
                    );
                }
                DetailColumn::SizeLogical => append_size(
                    &mut out,
                    &e.logical_size_str,
                    e.logical_size,
                    max_size_logical,
                    ctx.color_enabled,
                ),
                DetailColumn::SizeTrue => append_size(
                    &mut out,
                    &e.true_size_str,
                    e.final_size,
                    max_size_true,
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

pub(crate) fn format_size(size: u64) -> String {
    fsx::format_size_compact(size)
}
