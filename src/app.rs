mod which;
pub(crate) use which::*;
mod entries;
use entries::*;
#[cfg(test)]
mod tests;

use crate::cli::*;
use crate::fs_ops::*;
use crate::git::*;
use crate::model::*;
use crate::render::*;

#[derive(Clone, Copy, Default)]
pub(crate) struct RecursiveEntryOverride {
    size: Option<u64>,
    counts: Option<(u64, u64)>,
}
use chrono::{Datelike, Local};
use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::fs;
use std::io::{self, IsTerminal, Write};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};

fn recursive_scan_error(errors: u64) -> io::Error {
    io::Error::other(format!(
        "recursive scan incomplete: {errors} unreadable entr{}",
        if errors == 1 { "y" } else { "ies" }
    ))
}

pub(crate) fn sort_entries(entries: &mut [EntryInfo], ctx: &Context, reverse_sorted_output: bool) {
    entries.sort_unstable_by(|a, b| {
        match ctx.sort_by {
            SortBy::Size => {
                if a.final_size != b.final_size {
                    return b.final_size.cmp(&a.final_size);
                }
                return a.size_sort_name.cmp(&b.size_sort_name);
            }
            SortBy::Date => {
                let a_time = a.sort_mtime;
                let b_time = b.sort_mtime;
                if a_time != b_time {
                    return b_time.cmp(&a_time);
                }
            }
            SortBy::Type => {
                let a_rank = a.type_rank;
                let b_rank = b.type_rank;
                if a_rank != b_rank {
                    return a_rank.cmp(&b_rank);
                }
            }
            SortBy::DirCount => {
                let a_count = a.count_sort_key;
                let b_count = b.count_sort_key;
                if a_count != b_count {
                    return b_count.cmp(&a_count);
                }
                if ctx.sort_counts_total && a.dir_count != b.dir_count {
                    return b.dir_count.cmp(&a.dir_count);
                }
            }
            SortBy::FileCount => {
                if a.file_count != b.file_count {
                    return b.file_count.cmp(&a.file_count);
                }
            }
            SortBy::Name => {}
        }
        if a.is_hidden != b.is_hidden {
            return b.is_hidden.cmp(&a.is_hidden);
        }
        a.display_name.cmp(&b.display_name)
    });
    if reverse_sorted_output {
        entries.reverse();
    }
}

pub(crate) fn emit_entries(
    cli: &Cli,
    ctx: &mut Context,
    mut entries: Vec<EntryInfo>,
    reverse_sorted_output: bool,
    pin_dot: bool,
    cache_raw_enabled: bool,
) -> io::Result<()> {
    if entries.is_empty() {
        if cache_raw_enabled {
            write_cache_raw_paths(&[], &[])?;
        }
        return Ok(());
    }

    let over_auto_limit = entries.len() > AUTO_STYLE_MAX_ENTRIES;
    ctx.color_enabled = output_enabled(cli.color, !io::stdout().is_terminal(), over_auto_limit);
    ctx.hyperlink = output_enabled(cli.hyperlink, !io::stdout().is_terminal(), over_auto_limit);

    sort_entries(&mut entries, ctx, reverse_sorted_output);
    if pin_dot {
        pin_dot_entries_top(&mut entries);
    }

    let detail_columns = build_detail_columns(ctx);
    let is_list_mode =
        !io::stdout().is_terminal() || cli.list || cli.header || !detail_columns.is_empty();

    let output = if is_list_mode {
        print_detailed_list(&entries, ctx, &detail_columns)
    } else {
        let mut out = String::with_capacity(entries.len().saturating_mul(32));
        let mut buffers = NameRenderBuffers::default();
        for (idx, entry) in entries.iter().enumerate() {
            if idx > 0 {
                out.push_str("  ");
            }
            append_detailed_entry_name(&mut out, entry, ctx, &mut buffers);
        }
        out.push('\n');
        out
    };

    let mut stdout = io::stdout().lock();
    stdout.write_all(output.as_bytes())?;
    stdout.flush()?;
    if cache_raw_enabled {
        let (dirs, files) = collect_output_paths(&entries, &ctx.cwd);
        write_cache_raw_paths(&dirs, &files)?;
    }
    Ok(())
}

pub(crate) fn render_multiple_paths(cli: Cli) -> io::Result<()> {
    let (mut ctx, _sort_explicit, implicit_reverse_sort, _pin_dot_entries, _piped_output) =
        build_context_and_sort_state(&cli);
    let cache_raw_enabled = cli.cache_raw;
    let need_counts = cli.counts || matches!(ctx.sort_by, SortBy::DirCount | SortBy::FileCount);
    let mut listing = ListingState::new();
    let mut entries = Vec::new();
    let mut first_error: Option<io::Error> = None;
    let mut recursive_scan_errors = 0u64;

    let mut git_status_visible = false;
    let mut git_status_cache: HashMap<PathBuf, Option<StatusMap>> = HashMap::new();

    let need_target_metadata = cli.dereference
        || cli.dirs_only
        || cli.git
        || cli.cache_raw
        || ctx.show_targets
        || ctx.color_enabled
        || ctx.sort_by == SortBy::Type;
    // Gather each input's metadata once, then scan the union of requested
    // recursive subtrees. Errors are still emitted in command-line order.
    let inputs: Vec<_> = cli
        .paths
        .iter()
        .map(|path| {
            let metadata = fs::symlink_metadata(path);
            let target_metadata = if metadata
                .as_ref()
                .is_ok_and(|metadata| metadata.file_type().is_symlink())
                && need_target_metadata
            {
                fs::metadata(path).ok()
            } else {
                None
            };
            (path, metadata, target_metadata)
        })
        .collect();
    let roots: Vec<_> = inputs
        .iter()
        .filter(|(_, metadata, target)| {
            metadata.as_ref().is_ok_and(fs::Metadata::is_dir)
                || (cli.dereference && target.as_ref().is_some_and(fs::Metadata::is_dir))
        })
        .map(|(path, _, _)| (*path).clone())
        .collect();
    let recursive_stats = collect_recursive_root_stats_checked(
        &roots,
        cli.dedupe_hardlinks,
        cli.true_size,
        need_counts,
    );
    let empty_stats = RecursiveStats::default();

    for (path, metadata, target_metadata) in inputs {
        let actual_path = path.clone();
        let metadata = match metadata {
            Ok(m) => m,
            Err(err) => {
                eprintln!("twig: {}: {err}", actual_path.display());
                first_error.get_or_insert(err);
                continue;
            }
        };
        let is_actual_dir = metadata.is_dir();
        let is_target_dir = target_metadata.as_ref().is_some_and(fs::Metadata::is_dir);
        if metadata.is_symlink()
            && cli.dereference
            && target_metadata.is_none()
            && (cli.true_size || need_counts)
        {
            recursive_scan_errors = recursive_scan_errors.saturating_add(1);
        }
        let is_dirish = is_actual_dir || is_target_dir;
        if cli.git_fetch {
            git_fetch_repos_for_listing_path(&actual_path);
        }
        if cli.dirs_only && !is_dirish {
            continue;
        }

        let display_name = actual_path
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_else(|| path.to_string_lossy().into_owned());

        let stats = recursive_stats.get(&actual_path).unwrap_or(&empty_stats);
        let root_true_size = stats.root_size;
        let root_recursive_counts = stats.root_counts;
        recursive_scan_errors = recursive_scan_errors.saturating_add(stats.scan_errors);

        let mut entry = create_entry_info(
            &display_name,
            actual_path.clone(),
            (metadata, target_metadata),
            &ctx,
            EntryStats {
                sizes: &stats.sizes,
                counts: &stats.counts,
            },
            Some(RecursiveEntryOverride {
                size: root_true_size,
                counts: root_recursive_counts,
            }),
            &mut listing,
        );
        if need_counts && is_actual_dir {
            let (root_dirs, root_files) = root_recursive_counts.unwrap_or((0, 0));
            entry.dir_count = root_dirs;
            entry.file_count = root_files;
            entry.dir_count_str = root_dirs.to_string();
            entry.file_count_str = root_files.to_string();
            entry.count_sort_key = if ctx.sort_counts_total {
                root_dirs.saturating_add(root_files)
            } else {
                root_dirs
            };
        }
        if cli.true_size
            && (is_actual_dir || (cli.dereference && is_target_dir))
            && let Some(total_true_size) = root_true_size
        {
            entry.true_size_str = format_size(total_true_size);
            entry.final_size = total_true_size;
        }

        if cli.git {
            let status_base = actual_path
                .parent()
                .unwrap_or_else(|| Path::new("."))
                .to_path_buf();

            let status = git_status_cache
                .entry(status_base.clone())
                .or_insert_with(|| {
                    let root = git_repo_root(&status_base)?;
                    Some(
                        collect_git_statuses_with_root(&status_base, Some(&root))
                            .unwrap_or_default(),
                    )
                });
            if let Some(status) = status {
                git_status_visible = true;
                entry.git_status = Some(
                    status
                        .get(actual_path.file_name().unwrap_or_default())
                        .copied()
                        .unwrap_or(('-', '-')),
                );
            }
        }

        entries.push(entry);
    }

    if cli.git {
        ctx.show_git = git_status_visible;
        (ctx.show_git_repos, ctx.show_git_remote) = populate_repo_markers(&mut entries);
        if !ctx.show_git && !ctx.show_git_repos && !ctx.show_git_remote {
            ctx.show_git = true;
        }
    }

    let output_result = emit_entries(
        &cli,
        &mut ctx,
        entries,
        cli.reverse ^ implicit_reverse_sort,
        false,
        cache_raw_enabled && recursive_scan_errors == 0 && first_error.is_none(),
    );
    output_result.and_then(|()| {
        if recursive_scan_errors != 0 {
            Err(recursive_scan_error(recursive_scan_errors))
        } else {
            first_error.map_or(Ok(()), Err)
        }
    })
}

pub(crate) fn render_path(cli: Cli) -> io::Result<()> {
    let (mut ctx, _sort_explicit, implicit_reverse_sort, pin_dot_entries, piped_output) =
        build_context_and_sort_state(&cli);
    let show_hidden = cli.all || cli.almost_all;
    let cache_raw_enabled = cli.cache_raw;
    let mut entries = Vec::new();
    let need_counts = cli.counts || matches!(ctx.sort_by, SortBy::DirCount | SortBy::FileCount);
    let input_path = Path::new(&cli.path);
    let input_meta = fs::symlink_metadata(input_path)?;
    let input_is_dir = input_meta.is_dir();
    let need_input_target_metadata = cli.dereference
        || cli.dirs_only
        || cli.git
        || ctx.show_targets
        || ctx.color_enabled
        || ctx.sort_by == SortBy::Type;
    let input_target_metadata = if input_meta.file_type().is_symlink() && need_input_target_metadata
    {
        fs::metadata(input_path).ok()
    } else {
        None
    };
    let input_target_is_dir = input_target_metadata
        .as_ref()
        .is_some_and(fs::Metadata::is_dir);
    let stats_target_is_dir = input_is_dir || (cli.dereference && input_target_is_dir);
    let RecursiveStats {
        sizes: recursive_sizes,
        counts: recursive_counts,
        root_size: root_true_size,
        root_counts: root_recursive_counts,
        scan_errors: mut recursive_scan_errors,
        top_entries,
    } = if stats_target_is_dir {
        collect_recursive_listing_stats_checked(
            input_path,
            if cli.dereference {
                input_target_metadata.as_ref().unwrap_or(&input_meta)
            } else {
                &input_meta
            },
            true,
            cli.dedupe_hardlinks,
            cli.true_size,
            need_counts,
        )
    } else {
        RecursiveStats::default()
    };
    if input_meta.is_symlink()
        && cli.dereference
        && input_target_metadata.is_none()
        && (cli.true_size || need_counts)
    {
        recursive_scan_errors = recursive_scan_errors.saturating_add(1);
    }
    let mut listing = ListingState::new();

    if cli.git_fetch {
        git_fetch_repos_for_listing_path(input_path);
    }

    if let Some(output) = try_render_large_dir_long_fast_path(
        &cli,
        &mut ctx,
        input_is_dir,
        cli.all && pin_dot_entries,
        show_hidden,
        piped_output,
        cache_raw_enabled && recursive_scan_errors == 0,
    )? {
        output.emit()?;
        return if recursive_scan_errors == 0 {
            Ok(())
        } else {
            Err(recursive_scan_error(recursive_scan_errors))
        };
    }

    if let Some(output) = try_render_large_dir_fast_path(
        &cli,
        &mut ctx,
        input_is_dir,
        cli.all && pin_dot_entries,
        show_hidden,
        piped_output,
        cache_raw_enabled && recursive_scan_errors == 0,
    )? {
        output.emit()?;
        return if recursive_scan_errors == 0 {
            Ok(())
        } else {
            Err(recursive_scan_error(recursive_scan_errors))
        };
    }

    if cli.all && input_is_dir && !cli.no_traverse {
        if let Ok(m) = fs::symlink_metadata(&cli.path) {
            entries.push(create_entry_info(
                ".",
                PathBuf::from(&cli.path),
                (m, None),
                &ctx,
                EntryStats {
                    sizes: &recursive_sizes,
                    counts: &recursive_counts,
                },
                None,
                &mut listing,
            ));
        }
        if !cli.true_size {
            let parent_path = cli.path.join("..");
            if let Ok(m) = fs::symlink_metadata(&parent_path) {
                entries.push(create_entry_info(
                    "..",
                    PathBuf::from(&parent_path),
                    (m, None),
                    &ctx,
                    EntryStats {
                        sizes: &recursive_sizes,
                        counts: &recursive_counts,
                    },
                    None,
                    &mut listing,
                ));
            }
        }
    }

    if input_is_dir && !cli.no_traverse {
        // Cache per listing only. A symlink to the root can use its existing
        // stats; repeated references to a different target share a checked scan.
        let mut targets = HashMap::new();
        if cli.dereference && (cli.true_size || need_counts) {
            targets.insert(
                (input_meta.dev(), input_meta.ino()),
                RecursiveEntryOverride {
                    size: root_true_size,
                    counts: root_recursive_counts,
                },
            );

            if let Some(prepared) = top_entries.as_ref() {
                for (name, meta) in prepared {
                    if meta.is_dir() {
                        targets.insert(
                            (meta.dev(), meta.ino()),
                            RecursiveEntryOverride {
                                size: recursive_sizes.get(name).copied(),
                                counts: recursive_counts.get(name).copied(),
                            },
                        );
                    }
                }
            }
        }
        let metadata_entries: Box<dyn Iterator<Item = io::Result<(OsString, fs::Metadata)>>> =
            if let Some(captured) = top_entries {
                Box::new(captured.into_iter().map(Ok))
            } else {
                Box::new(fs::read_dir(&cli.path)?.map(|entry| {
                    let entry = entry?;
                    Ok((entry.file_name(), entry.metadata()?))
                }))
            };
        for item in metadata_entries {
            let Ok((name, metadata)) = item else {
                recursive_scan_errors = recursive_scan_errors.saturating_add(1);
                continue;
            };
            if !show_hidden && is_hidden_name(&name) {
                continue;
            }
            let file_name = name.to_string_lossy();
            let entry_path = cli.path.join(&name);
            let target_metadata = if metadata.file_type().is_symlink()
                && (cli.dereference
                    || cli.dirs_only
                    || cli.git
                    || cli.cache_raw
                    || ctx.show_targets
                    || ctx.color_enabled
                    || ctx.sort_by == SortBy::Type)
            {
                fs::metadata(&entry_path).ok()
            } else {
                None
            };
            let target_stats =
                if metadata.is_symlink() && cli.dereference && (cli.true_size || need_counts) {
                    match target_metadata.as_ref() {
                        Some(meta) if meta.is_dir() => {
                            Some(*targets.entry((meta.dev(), meta.ino())).or_insert_with(|| {
                                let stats = collect_recursive_listing_stats_checked(
                                    &entry_path,
                                    meta,
                                    true,
                                    cli.dedupe_hardlinks,
                                    cli.true_size,
                                    need_counts,
                                );
                                recursive_scan_errors =
                                    recursive_scan_errors.saturating_add(stats.scan_errors);
                                RecursiveEntryOverride {
                                    size: stats.root_size,
                                    counts: stats.root_counts,
                                }
                            }))
                        }
                        Some(_) => None,
                        None => {
                            recursive_scan_errors = recursive_scan_errors.saturating_add(1);
                            None
                        }
                    }
                } else {
                    None
                };
            if cli.dirs_only
                && !metadata.is_dir()
                && !target_metadata.as_ref().is_some_and(fs::Metadata::is_dir)
            {
                continue;
            }
            entries.push(create_entry_info(
                &file_name,
                entry_path,
                (metadata, target_metadata),
                &ctx,
                EntryStats {
                    sizes: &recursive_sizes,
                    counts: &recursive_counts,
                },
                target_stats,
                &mut listing,
            ));
        }
    } else {
        let metadata = input_meta;
        if cli.dirs_only && !metadata.is_dir() && !input_target_is_dir {
            return Ok(());
        }
        let file_name = input_path
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_else(|| cli.path.to_string_lossy().into_owned());
        entries.push(create_entry_info(
            &file_name,
            cli.path.clone(),
            (metadata, input_target_metadata),
            &ctx,
            EntryStats {
                sizes: &recursive_sizes,
                counts: &recursive_counts,
            },
            Some(RecursiveEntryOverride {
                size: root_true_size,
                counts: root_recursive_counts,
            }),
            &mut listing,
        ));
    }

    if cli.all
        && cli.true_size
        && input_is_dir
        && !cli.no_traverse
        && let Some(dot_true_size) = root_true_size
        && let Some(dot_entry) = entries.iter_mut().find(|e| e.display_name == ".")
    {
        dot_entry.true_size_str = format_size(dot_true_size);
        dot_entry.final_size = dot_true_size;
    }
    if cli.no_traverse
        && cli.true_size
        && input_is_dir
        && let Some(dir_entry) = entries.get_mut(0)
        && let Some(total_true_size) = root_true_size
    {
        dir_entry.true_size_str = format_size(total_true_size);
        dir_entry.final_size = total_true_size;
    }
    if need_counts && input_is_dir {
        let target_name = if cli.no_traverse { None } else { Some(".") };
        if let Some(dir_entry) = entries.iter_mut().find(|entry| {
            target_name
                .map(|name| entry.display_name == name)
                .unwrap_or(true)
        }) {
            let (root_dirs, root_files) = root_recursive_counts.unwrap_or((0, 0));
            dir_entry.dir_count = root_dirs;
            dir_entry.file_count = root_files;
            dir_entry.dir_count_str = root_dirs.to_string();
            dir_entry.file_count_str = root_files.to_string();
            dir_entry.count_sort_key = if ctx.sort_counts_total {
                root_dirs.saturating_add(root_files)
            } else {
                root_dirs
            };
        }
    }

    if entries.is_empty() {
        if cache_raw_enabled && recursive_scan_errors == 0 {
            write_cache_raw_paths(&[], &[])?;
        }
        return if recursive_scan_errors == 0 {
            Ok(())
        } else {
            Err(recursive_scan_error(recursive_scan_errors))
        };
    }

    if cli.git {
        let (show_git_status, show_repo_status, show_remote_status) =
            populate_git_columns(Path::new(&cli.path), &mut entries);
        ctx.show_git = show_git_status;
        ctx.show_git_repos = show_repo_status;
        ctx.show_git_remote = show_remote_status;
        if !ctx.show_git && !ctx.show_git_repos && !ctx.show_git_remote {
            // Keep -G in detailed/list mode even when no repo-related markers
            // apply in the current listing.
            ctx.show_git = true;
        }
    }

    emit_entries(
        &cli,
        &mut ctx,
        entries,
        cli.reverse ^ implicit_reverse_sort,
        cli.all && input_is_dir && pin_dot_entries,
        cache_raw_enabled && recursive_scan_errors == 0,
    )?;
    if recursive_scan_errors == 0 {
        Ok(())
    } else {
        Err(recursive_scan_error(recursive_scan_errors))
    }
}

pub(crate) fn collect_output_paths(
    entries: &[EntryInfo],
    cwd: &Path,
) -> (Vec<PathBuf>, Vec<PathBuf>) {
    let mut dir_paths = Vec::new();
    let mut file_paths = Vec::new();
    for entry in entries {
        let full_path = normalize_path_lexical(&to_full_path_with_cwd(&entry.actual_path, cwd));
        let is_dir = if entry.is_symlink {
            entry.is_target_dir
        } else {
            entry.is_dir
        };
        if is_dir {
            dir_paths.push(full_path);
        } else {
            file_paths.push(full_path);
        }
    }
    (dir_paths, file_paths)
}

pub(crate) fn run(mut cli: Cli) -> io::Result<()> {
    if cli.color == OutputWhen::Auto && !fsx::terminal::auto_color(io::stdout().is_terminal()) {
        cli.color = OutputWhen::Never;
    }
    if cli.which {
        return run_which(cli);
    }
    if cli.paths.len() > 1 {
        return render_multiple_paths(cli);
    }
    for path in cli.paths.iter().cloned() {
        let mut path_cli = cli.clone();
        path_cli.path = path;
        render_path(path_cli)?;
    }
    Ok(())
}
