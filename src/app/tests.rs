use super::*;

#[test]
fn which_resolves_an_executable_path() {
    let executable = std::env::current_exe().unwrap();
    assert_eq!(resolve_external_command(&executable), vec![executable]);
}

#[test]
fn which_rejects_a_missing_executable() {
    let missing = Path::new("/this/path/does/not/exist/twig-command");
    assert!(resolve_external_command(missing).is_empty());
}
