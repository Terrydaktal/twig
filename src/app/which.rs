use super::*;

fn is_executable_file(path: &Path) -> bool {
    fs::metadata(path)
        .map(|metadata| metadata.is_file() && metadata.permissions().mode() & 0o111 != 0)
        .unwrap_or(false)
}

pub(super) fn resolve_external_command(name: &Path) -> Vec<PathBuf> {
    use std::os::unix::ffi::OsStrExt;

    if name.as_os_str().as_bytes().contains(&b'/') {
        return is_executable_file(name)
            .then(|| name.to_path_buf())
            .into_iter()
            .collect();
    }

    let path_value = std::env::var_os("PATH").unwrap_or_default();
    let mut matches = Vec::new();
    let mut seen = HashSet::new();
    for directory in std::env::split_paths(&path_value) {
        let directory = if directory.as_os_str().is_empty() {
            Path::new(".")
        } else {
            directory.as_path()
        };
        let candidate = directory.join(name);
        if is_executable_file(&candidate) && seen.insert(candidate.clone()) {
            matches.push(candidate);
        }
    }
    matches
}

fn command_name(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

fn resolved_symlink_target(link_path: &Path, target: Option<&Path>) -> Option<PathBuf> {
    let target = target?;
    let joined = if target.is_absolute() {
        target.to_path_buf()
    } else {
        link_path.parent()?.join(target)
    };
    fs::canonicalize(joined).ok()
}

fn without_final_newline(output: &str) -> &str {
    output.strip_suffix('\n').unwrap_or(output)
}

pub(crate) fn run_which(cli: Cli) -> io::Result<()> {
    if cli.paths.len() == 1 && cli.paths[0] == Path::new(".") {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--which requires at least one command",
        ));
    }

    let mut resolved = Vec::new();
    let mut missing = Vec::new();
    for name in &cli.paths {
        let matches = resolve_external_command(name);
        if matches.is_empty() {
            missing.push(command_name(name));
        } else {
            resolved.extend(matches);
        }
    }

    let (mut ctx, _, _, _, piped_output) = build_context_and_sort_state(&cli);
    ctx.color_enabled = output_enabled(cli.color, piped_output, false);
    ctx.hyperlink = output_enabled(cli.hyperlink, piped_output, false);
    ctx.classify = true;
    ctx.show_perms = true;
    ctx.show_size_logical = true;
    ctx.show_owner = true;
    ctx.show_time = true;
    ctx.show_targets = true;
    ctx.absolute = true;
    ctx.header = false;
    ctx.reverse = false;
    ctx.omit_name = false;
    ctx.column_preference = vec![
        DetailColumn::Perms,
        DetailColumn::SizeLogical,
        DetailColumn::Owner,
        DetailColumn::Time,
    ];

    let mut listing = ListingState::new();
    let empty_sizes = HashMap::new();
    let empty_counts = HashMap::new();
    let columns = vec![
        DetailColumn::Perms,
        DetailColumn::SizeLogical,
        DetailColumn::Owner,
        DetailColumn::Time,
    ];
    let mut output = String::new();

    for path in resolved {
        let metadata = match fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) => {
                missing.push(command_name(&path));
                eprintln!("twig: {}: {error}", path.display());
                continue;
            }
        };
        let display_name = path
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_else(|| path.to_string_lossy().into_owned());

        if metadata.file_type().is_symlink() {
            ctx.show_targets = true;
            ctx.hyperlink = output_enabled(cli.hyperlink, piped_output, false);
            ctx.omit_name = false;
            let target_metadata = fs::metadata(&path).ok();
            let entry = create_entry_info(
                &display_name,
                path.clone(),
                (metadata, target_metadata),
                &ctx,
                EntryStats {
                    sizes: &empty_sizes,
                    counts: &empty_counts,
                },
                None,
                &mut listing,
            );
            let name_line = render_entry_name(&entry, &ctx);

            ctx.show_targets = false;
            ctx.hyperlink = false;
            ctx.omit_name = true;
            let link_metadata = print_detailed_list(std::slice::from_ref(&entry), &ctx, &columns);
            let target_metadata_line =
                resolved_symlink_target(&entry.actual_path, entry.symlink_target.as_deref())
                    .and_then(|target_path| {
                        let target_meta = fs::symlink_metadata(&target_path).ok()?;
                        let target_name = target_path
                            .file_name()
                            .map(|name| name.to_string_lossy().into_owned())
                            .unwrap_or_else(|| target_path.to_string_lossy().into_owned());
                        let target_entry = create_entry_info(
                            &target_name,
                            target_path,
                            (target_meta, None),
                            &ctx,
                            EntryStats {
                                sizes: &empty_sizes,
                                counts: &empty_counts,
                            },
                            None,
                            &mut listing,
                        );
                        Some(print_detailed_list(
                            std::slice::from_ref(&target_entry),
                            &ctx,
                            &columns,
                        ))
                    })
                    .unwrap_or_default();

            output.push_str(&name_line);
            output.push('\n');
            output.push_str(without_final_newline(&link_metadata));
            output.push_str(" -> ");
            output.push_str(without_final_newline(&target_metadata_line));
            output.push('\n');
        } else {
            ctx.show_targets = false;
            ctx.hyperlink = output_enabled(cli.hyperlink, piped_output, false);
            ctx.omit_name = false;
            let entry = create_entry_info(
                &display_name,
                path,
                (metadata, None),
                &ctx,
                EntryStats {
                    sizes: &empty_sizes,
                    counts: &empty_counts,
                },
                None,
                &mut listing,
            );
            output.push_str(&print_detailed_list(
                std::slice::from_ref(&entry),
                &ctx,
                &columns,
            ));
        }
    }

    io::stdout().write_all(output.as_bytes())?;
    if missing.is_empty() {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("command not found: {}", missing.join(", ")),
        ))
    }
}
