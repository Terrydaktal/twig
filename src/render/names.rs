use super::*;
pub(super) fn append_escaped_terminal_text(output: &mut String, text: &str) {
    fsx::terminal::EscapeStyle::Unicode.append(output, text)
}
fn append_display_name(output: &mut String, name: &str, metadata: &fs::Metadata, ctx: &Context) {
    append_escaped_terminal_text(output, name);
    if ctx.classify
        && let Some(suffix) = get_classify_suffix(metadata)
    {
        output.push(suffix);
    }
}

pub(super) fn append_lscolors_text(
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
pub(crate) struct NameRenderBuffers {
    pub(super) display: String,
    pub(super) escaped_path: String,
    pub(super) basename: String,
    pub(super) styled_prefix: String,
    pub(super) styled_leaf: String,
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
    (prefix, leaf): (&str, &str),
    ctx: &Context,
    select_leaf: bool,
    (styled_prefix, styled_leaf): (&mut String, &mut String),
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
            (prefix, &buffers.basename),
            ctx,
            display_name == "..",
            (&mut buffers.styled_prefix, &mut buffers.styled_leaf),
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
    if ctx.classify
        && let Some(suffix) = target_metadata.and_then(get_classify_suffix)
        && !buffers.display.ends_with(suffix)
    {
        buffers.display.push(suffix);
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
        (prefix, &buffers.basename),
        ctx,
        false,
        (&mut buffers.styled_prefix, &mut buffers.styled_leaf),
        |output, text| append_painted_text(output, style, text, ctx.color_enabled),
    );
}

pub(super) struct Name<'a> {
    pub(super) render_name: &'a str,
    pub(super) actual_path: &'a Path,
    pub(super) metadata: &'a fs::Metadata,
    pub(super) broken_symlink: bool,
    pub(super) symlink_target: Option<&'a Path>,
    pub(super) target_metadata: Option<&'a fs::Metadata>,
}

pub(crate) fn append_detailed_entry_name(
    out: &mut String,
    entry: &EntryInfo,
    ctx: &Context,
    buffers: &mut NameRenderBuffers,
) {
    append_name(
        out,
        Name {
            render_name: &entry.render_name,
            actual_path: &entry.actual_path,
            metadata: &entry.metadata,
            broken_symlink: entry.is_symlink && entry.broken_symlink,
            symlink_target: entry.symlink_target.as_deref(),
            target_metadata: entry.target_metadata.as_ref(),
        },
        ctx,
        buffers,
    )
}

pub(crate) fn render_entry_name(entry: &EntryInfo, ctx: &Context) -> String {
    let mut out = String::new();
    append_detailed_entry_name(&mut out, entry, ctx, &mut NameRenderBuffers::default());
    out
}
pub(super) fn append_name(
    output: &mut String,
    entry: Name<'_>,
    ctx: &Context,
    buffers: &mut NameRenderBuffers,
) {
    if entry.broken_symlink {
        if ctx.color_enabled {
            output.push_str("\x1b[48;2;255;0;0m\x1b[38;2;255;255;255m");
        }
        append_display_name(output, entry.render_name, entry.metadata, ctx);
        if ctx.show_targets
            && let Some(target) = entry.symlink_target
        {
            output.push_str(" -> ");
            append_escaped_terminal_text(output, &target.to_string_lossy());
        }
        if ctx.color_enabled {
            output.push_str("\x1b[0m");
        }
    } else {
        append_styled_name(
            output,
            entry.render_name,
            entry.actual_path,
            entry.metadata,
            ctx,
            buffers,
        );
        if ctx.show_targets
            && let Some(target) = entry.symlink_target
        {
            output.push_str(" -> ");
            append_symlink_target(
                output,
                entry.actual_path,
                target,
                entry.target_metadata,
                ctx,
                buffers,
            );
        }
    }
}

pub(super) fn get_classify_suffix(metadata: &fs::Metadata) -> Option<char> {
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
