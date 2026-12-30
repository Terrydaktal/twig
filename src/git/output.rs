use fsx::git::capture;
use std::io;
use std::process::Command;
use std::time::{Duration, Instant};

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn large_stdout_and_stderr_do_not_fill_pipes_and_timeout() {
        let mut command = Command::new("sh");
        command.args([
            "-c",
            "head -c 262144 /dev/zero; head -c 262144 /dev/zero >&2",
        ]);
        let output = capture(command, Duration::from_secs(2)).unwrap();
        assert!(output.status.success());
        assert_eq!(output.stdout.len(), 262144);
        assert_eq!(output.stderr.len(), 262144);
    }
    #[test]
    fn deadline_applies_even_after_both_output_pipes_close() {
        let mut command = Command::new("sh");
        command.args(["-c", "exec 1>&- 2>&-; exec sleep 5"]);
        let start = Instant::now();
        let error = capture(command, Duration::from_millis(50)).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert!(start.elapsed() < Duration::from_secs(2));
    }
    #[test]
    fn exit_status_and_empty_output_are_preserved() {
        let mut command = Command::new("sh");
        command.args(["-c", "exit 7"]);
        let output = capture(command, Duration::from_secs(2)).unwrap();
        assert_eq!(output.status.code(), Some(7));
        assert!(output.stdout.is_empty() && output.stderr.is_empty());
    }
}
