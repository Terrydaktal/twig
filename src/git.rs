use crate::fs_ops::to_full_path;
use crate::model::EntryInfo;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::Duration;

#[cfg(test)]
mod output;

const GIT_COMMAND_TIMEOUT: Duration = Duration::from_secs(2);

fn command_output_timeout(command: Command) -> std::io::Result<Output> {
    fsx::git::capture(command, GIT_COMMAND_TIMEOUT)
}

pub(crate) fn populate_git_columns(
    listing_path: &Path,
    entries: &mut [EntryInfo],
) -> (bool, bool, bool) {
    let listing_abs = fs::canonicalize(listing_path).unwrap_or_else(|_| to_full_path(listing_path));
    let status_path = if fs::symlink_metadata(&listing_abs)
        .map(|metadata| metadata.is_dir())
        .unwrap_or(false)
    {
        listing_abs.clone()
    } else {
        listing_abs
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("."))
    };

    let repo_root = git_repo_root(&status_path);
    let show_git_status = repo_root.is_some();
    if show_git_status {
        let status_map =
            collect_git_statuses_with_root(&status_path, repo_root.as_deref()).unwrap_or_default();
        for entry in entries.iter_mut() {
            let status = status_map
                .get(entry.actual_path.file_name().unwrap_or_default())
                .copied()
                .unwrap_or(('-', '-'));
            entry.git_status = Some(status);
        }
    }

    let (repos, remote) = populate_repo_markers(entries);
    (show_git_status, repos, remote)
}

pub(crate) type StatusMap = HashMap<std::ffi::OsString, fsx::git::Symbols>;

pub(crate) fn populate_repo_markers(entries: &mut [EntryInfo]) -> (bool, bool) {
    use rayon::prelude::*;
    let mut roots: HashMap<PathBuf, Vec<usize>> = HashMap::new();
    for (idx, entry) in entries.iter().enumerate() {
        if (entry.is_dir || entry.is_target_dir) && entry.actual_path.join(".git").exists() {
            let path = fs::canonicalize(&entry.actual_path)
                .unwrap_or_else(|_| to_full_path(&entry.actual_path));
            roots.entry(path).or_default().push(idx);
        }
    }
    let workers = roots
        .len()
        .min(4)
        .min(std::thread::available_parallelism().map_or(1, usize::from));
    let marker = |(path, indices): (PathBuf, Vec<usize>)| (indices, git_repo_root_markers(&path));
    let results: Vec<_> = match (workers > 1)
        .then(|| {
            rayon::ThreadPoolBuilder::new()
                .num_threads(workers)
                .build()
                .ok()
        })
        .flatten()
    {
        Some(pool) => pool.install(|| roots.into_par_iter().map(marker).collect()),
        None => roots.into_iter().map(marker).collect(),
    };
    let (mut show_repos, mut show_remote) = (false, false);
    for (indices, (repo, remote)) in results {
        show_repos |= repo.is_some();
        show_remote |= remote.is_some();
        for i in indices {
            entries[i].repo_status = repo;
            entries[i].repo_remote_status = remote;
        }
    }
    (show_repos, show_remote)
}

pub(crate) fn collect_git_statuses_with_root(
    listing_path: &Path,
    repo_root: Option<&Path>,
) -> Option<StatusMap> {
    let listing_abs = fs::canonicalize(listing_path).unwrap_or_else(|_| to_full_path(listing_path));
    let command_path = if fs::symlink_metadata(&listing_abs)
        .map(|metadata| metadata.is_dir())
        .unwrap_or(false)
    {
        listing_abs.clone()
    } else {
        listing_abs
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("."))
    };
    let repo_root = repo_root?;
    let rel_prefix = command_path
        .strip_prefix(repo_root)
        .ok()
        .unwrap_or(Path::new(""));

    let output = fsx::git::status_output(&command_path).ok()?;
    if !output.status.success() {
        return None;
    }

    let mut status_map = StatusMap::new();
    for (symbols, status_rel) in fsx::git::paths(&output.stdout) {
        let relevant = if rel_prefix.as_os_str().is_empty() {
            status_rel
        } else {
            match status_rel.strip_prefix(rel_prefix) {
                Ok(p) => p,
                Err(_) => continue,
            }
        };
        if relevant.as_os_str().is_empty() {
            continue;
        }

        let Some(top_component) = relevant.components().next() else {
            continue;
        };
        let top_name = top_component.as_os_str().to_owned();
        let current = status_map.entry(top_name).or_insert(('-', '-'));
        *current = fsx::git::merge_symbols(*current, symbols);
    }

    Some(status_map)
}

pub(crate) fn git_repo_root(path: &Path) -> Option<PathBuf> {
    let command_path = if fs::symlink_metadata(path)
        .map(|metadata| metadata.is_dir())
        .unwrap_or(false)
    {
        path.to_path_buf()
    } else {
        path.parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("."))
    };
    let mut command = Command::new("git");
    command
        .arg("-C")
        .arg(command_path)
        .args(["rev-parse", "--show-toplevel"]);
    let output = command_output_timeout(command).ok()?;
    if !output.status.success() {
        return None;
    }
    let raw = output.stdout.strip_suffix(b"\n").unwrap_or(&output.stdout);
    (!raw.is_empty()).then(|| PathBuf::from(std::ffi::OsStr::from_bytes(raw)))
}

fn collect_git_repo_roots_in_directory(path: &Path) -> Vec<PathBuf> {
    let abs_path = fs::canonicalize(path).unwrap_or_else(|_| to_full_path(path));
    let mut roots: HashSet<PathBuf> = HashSet::new();

    // Include the enclosing repo when listing inside any subdirectory of a repo.
    if let Some(repo_root) = git_repo_root(&abs_path) {
        roots.insert(fs::canonicalize(&repo_root).unwrap_or(repo_root));
    }

    let entries = match fs::read_dir(&abs_path) {
        Ok(v) => v,
        Err(_) => return roots.into_iter().collect(),
    };

    for entry in entries.filter_map(Result::ok) {
        let path = entry.path();
        let ft = match entry.file_type() {
            Ok(v) => v,
            Err(_) => continue,
        };
        if !ft.is_dir() {
            continue;
        }
        if !path.join(".git").exists() {
            continue;
        }
        roots.insert(fs::canonicalize(&path).unwrap_or(path));
    }

    roots.into_iter().collect()
}

fn git_fetch_repo(repo_root: &Path) -> bool {
    let mut command = Command::new("git");
    command
        .arg("-C")
        .arg(repo_root)
        .args(["fetch", "--all", "--prune", "--quiet"]);
    command_output_timeout(command)
        .map(|output| output.status.success())
        .unwrap_or(false)
}

pub(crate) fn git_fetch_repos_for_listing_path(path: &Path) {
    let listing_dir = if fs::symlink_metadata(path)
        .map(|metadata| metadata.is_dir())
        .unwrap_or(false)
    {
        path.to_path_buf()
    } else {
        path.parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("."))
    };
    let mut repos = collect_git_repo_roots_in_directory(&listing_dir);
    if repos.is_empty() {
        return;
    }
    repos.sort();
    for repo in repos {
        let _ = git_fetch_repo(&repo);
    }
}

fn git_repo_root_markers(path: &Path) -> (Option<char>, Option<char>) {
    let mut command = Command::new("git");
    command
        .env("GIT_OPTIONAL_LOCKS", "0")
        .arg("-C")
        .arg(path)
        .args([
            "status",
            "--porcelain=2",
            "--branch",
            "--untracked-files=normal",
        ]);
    let Ok(output) = command_output_timeout(command) else {
        return (Some('~'), Some('?'));
    };
    if !output.status.success() {
        return (Some('~'), Some('?'));
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    let mut has_upstream = false;
    let mut ahead = 0u64;
    let mut behind = 0u64;
    let mut has_ab = false;
    let mut dirty = false;

    for line in stdout.lines() {
        if line.starts_with("# ") {
            if let Some(rest) = line.strip_prefix("# branch.upstream ") {
                if !rest.trim().is_empty() {
                    has_upstream = true;
                }
            } else if let Some(rest) = line.strip_prefix("# branch.ab ") {
                let mut parts = rest.split_whitespace();
                let ahead_part = parts.next().unwrap_or("");
                let behind_part = parts.next().unwrap_or("");
                if let Some(ahead_text) = ahead_part.strip_prefix('+') {
                    ahead = ahead_text.parse::<u64>().unwrap_or(0);
                }
                if let Some(behind_text) = behind_part.strip_prefix('-') {
                    behind = behind_text.parse::<u64>().unwrap_or(0);
                }
                has_ab = true;
            }
            continue;
        }
        if !line.trim().is_empty() {
            dirty = true;
        }
    }

    let repo_status = if dirty { '+' } else { '|' };
    let remote_status = if !has_upstream || !has_ab {
        '?'
    } else if ahead > 0 && behind > 0 {
        '↕'
    } else if ahead > 0 {
        '↑'
    } else if behind > 0 {
        '↓'
    } else {
        '✓'
    };

    (Some(repo_status), Some(remote_status))
}

pub(crate) fn git_symbol_style(symbol: char) -> nu_ansi_term::Style {
    match symbol {
        'N' | 'A' => nu_ansi_term::Color::Green.normal(),
        'M' | 'R' | 'T' => nu_ansi_term::Color::Yellow.normal(),
        'D' | 'U' => nu_ansi_term::Color::Red.normal(),
        '-' | 'I' => nu_ansi_term::Style::default().dimmed(),
        _ => nu_ansi_term::Style::default(),
    }
}

pub(crate) fn git_repo_status_style(symbol: char) -> nu_ansi_term::Style {
    match symbol {
        '+' => nu_ansi_term::Color::Red.normal(),
        '|' => nu_ansi_term::Color::Green.normal(),
        '~' => nu_ansi_term::Color::Yellow.normal(),
        _ => nu_ansi_term::Style::default().dimmed(),
    }
}

pub(crate) fn git_remote_status_style(symbol: char) -> nu_ansi_term::Style {
    match symbol {
        '✓' => nu_ansi_term::Color::Green.normal(),
        '↑' | '↕' => nu_ansi_term::Color::Red.normal(),
        '↓' => nu_ansi_term::Color::Yellow.normal(),
        '?' => nu_ansi_term::Color::White.normal(),
        _ => nu_ansi_term::Style::default().dimmed(),
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn maps_git_status_pairs_to_display_symbols() {
        use fsx::git::symbols;
        assert_eq!(symbols("MM"), ('M', 'M'));
        assert_eq!(symbols("??"), ('-', 'N'));
        assert_eq!(symbols("UU"), ('U', 'U'));
        assert_eq!(symbols("AA"), ('U', 'U'));
        assert_eq!(symbols("R "), ('R', '-'));
    }
}
