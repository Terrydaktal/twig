//! Independent pre-append implementation used only for byte-parity tests.
use super::*;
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

pub(super) fn legacy_print_detailed_list(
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
                    append_size(
                        &mut row,
                        &e.logical_size_str,
                        e.logical_size,
                        max_size_logical,
                        ctx.color_enabled,
                    );
                }
                DetailColumn::SizeTrue => {
                    append_size(
                        &mut row,
                        &e.true_size_str,
                        e.final_size,
                        max_size_true,
                        ctx.color_enabled,
                    );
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
            if ctx.show_targets
                && let Some(target) = e.symlink_target.as_ref()
            {
                broken_text.push_str(" -> ");
                broken_text.push_str(&escape_terminal_text(&target.to_string_lossy()));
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
            if ctx.show_targets
                && let Some(target) = e.symlink_target.as_ref()
            {
                row.push_str(" -> ");
                row.push_str(&get_symlink_target_display(
                    &e.actual_path,
                    target,
                    e.target_metadata.as_ref(),
                    ctx,
                ));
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

pub(crate) fn get_display_name_text(
    display_name: &str,
    metadata: &fs::Metadata,
    ctx: &Context,
) -> String {
    let mut name = display_name.to_string();
    if ctx.classify
        && let Some(suffix) = get_classify_suffix(metadata)
    {
        name.push(suffix);
    }
    escape_terminal_text(&name)
}

pub(crate) fn highlight_broken_symlink_text(text: &str, color_enabled: bool) -> String {
    if color_enabled {
        format!("\x1b[48;2;255;0;0m\x1b[38;2;255;255;255m{}\x1b[0m", text)
    } else {
        text.to_string()
    }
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
        if ctx.classify
            && let Some(m) = target_metadata
            && let Some(suffix) = get_classify_suffix(m)
            && !display_text.ends_with(suffix)
        {
            display_text.push(suffix);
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
