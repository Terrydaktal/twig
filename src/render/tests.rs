use super::oracle::*;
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
        logical_size: 1 << 30,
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
