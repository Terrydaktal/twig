from __future__ import annotations

import re
import os
import stat
import errno
import pty
import select
import subprocess
import time
import unittest
from collections import Counter
from pathlib import Path

try:
    from .harness import BINARIES, Fixture, osc8_links, output_lines, run_tool, strip_terminal_controls
except ImportError:  # unittest discover -s tests/output_contract
    from harness import BINARIES, Fixture, osc8_links, output_lines, run_tool, strip_terminal_controls  # type: ignore


def twig_names(result) -> set[str]:
    names: set[str] = set()
    for line in output_lines(result):
        value = line.strip()
        if not value or value.startswith("total "):
            continue
        if " " in value and re.match(r"^[bcdlprsuwx-]{10}\s", value):
            value = value.split()[-1]
        value = re.sub(r"[/@*=>|]+$", "", value)
        names.add(value)
    return names


class TwigOutputContractTests(unittest.TestCase):
    def setUp(self) -> None:
        self.fixture = Fixture()
        self.fixture.populate()

    def tearDown(self) -> None:
        self.fixture.close()

    def test_raw_directory_name_and_link_targets_use_their_real_totals(self) -> None:
        root = self.fixture.mkdir("targets")
        child = root / os.fsdecode(b"raw\xff")
        child.mkdir()
        file = child / "data"
        file.write_bytes(os.urandom(65536))
        for name in ("first", "second"):
            (root / name).symlink_to(child)
        result = run_tool("twig", ["-SLyc", root])
        self.assertEqual(result.returncode, 0, result.plain)
        rows = output_lines(result)
        self.assertEqual(len(rows), 3, result.plain)
        size = (file.stat().st_blocks + child.stat().st_blocks) / 2
        for line in rows:
            self.assertEqual(line.split()[:3], [f"{size:.1f}K", "1", "1"], result.plain)

    def test_unreadable_target_is_not_success(self) -> None:
        if os.geteuid() == 0:
            self.skipTest("root may read the fixture")
        root = self.fixture.mkdir("links")
        denied = self.fixture.mkdir("denied")
        for name in ("first", "second"):
            (root / name).symlink_to(denied)
        denied.chmod(0)
        try:
            result = run_tool("twig", ["-aSLyc", root])
            self.assertNotEqual(result.returncode, 0, result.plain)
            self.assertIn("1 unreadable entry", result.stderr)
        finally:
            denied.chmod(0o700)

    def test_overlapping_multi_paths_match_independent_root_totals(self) -> None:
        nested = self.fixture.src / "target" / "nested"
        nested.mkdir(parents=True)
        (nested / ".fresh").write_bytes(b"x" * 16385)
        (nested / "hardlink").hardlink_to(self.fixture.src / "a.txt")
        sibling = self.fixture.root / "src-prefix-sibling"
        sibling.mkdir()
        (sibling / "unrelated").write_bytes(b"unrelated")
        paths = [nested, self.fixture.src, sibling, nested]
        flags = ["-nSc", "-L", "--sort", "name", "--color=never", "--hyperlink=never"]
        for extra in ([], ["--no-dedupe-hardlinks"]):
            independent = Counter()
            for path in paths:
                result = run_tool("twig", [*flags, *extra, path])
                self.assertEqual(result.returncode, 0, result.plain)
                independent.update(tuple(line.split()) for line in output_lines(result))
            batch = run_tool("twig", [*flags, *extra, *paths])
            self.assertEqual(batch.returncode, 0, batch.plain)
            self.assertEqual(Counter(tuple(line.split()) for line in output_lines(batch)), independent)

    def test_list_output_covers_visible_and_hidden_entries(self) -> None:
        result = run_tool(
            "twig",
            ["-a", "-L", "--color", "never", "--hyperlink=never", self.fixture.src],
        )
        self.assertEqual(result.returncode, 0, result.plain)
        names = twig_names(result)
        expected = {".", "..", "empty", "sub", "a.txt", "run.sh", ".hidden", "space name.txt", "leading-dash", "link", "dir-link", "dangling"}
        self.assertEqual(names, expected, result.plain)
        self.assertIn("run.sh", result.plain)

    def test_almost_all_excludes_dot_entries_but_keeps_hidden_files(self) -> None:
        result = run_tool(
            "twig",
            ["-A", "-L", "--color", "never", "--hyperlink=never", self.fixture.src],
        )
        self.assertEqual(result.returncode, 0, result.plain)
        names = twig_names(result)
        self.assertNotIn(".", names)
        self.assertNotIn("..", names)
        self.assertIn(".hidden", names)

    def test_directory_and_dirs_only_have_distinct_semantics(self) -> None:
        for flag in ("-d", "--directory", "-n", "--no-traverse"):
            with self.subTest(flag=flag):
                directory = run_tool(
                    "twig",
                    [flag, "-L", "--color", "never", "--hyperlink=never", self.fixture.src],
                )
                self.assertEqual(directory.returncode, 0, directory.plain)
                self.assertEqual(twig_names(directory), {"src"}, directory.plain)

        dirs = run_tool(
            "twig",
            ["-a", "--dirs-only", "-L", "-F", "--color", "never", "--hyperlink=never", self.fixture.src],
        )
        self.assertEqual(dirs.returncode, 0, dirs.plain)
        self.assertIn("empty/", dirs.plain)
        self.assertIn("sub/", dirs.plain)
        self.assertNotIn("a.txt", dirs.plain)

    def test_classifiers_targets_absolute_paths_and_long_columns(self) -> None:
        result = run_tool(
            "twig",
            ["-a", "-l", "-x", "-X", "--color", "never", "--hyperlink=never", self.fixture.src],
        )
        self.assertEqual(result.returncode, 0, result.plain)
        self.assertIn("link -> a.txt", result.plain)
        self.assertIn(str(self.fixture.src / "a.txt"), result.plain)
        self.assertRegex(result.plain, r"[d-][rwx-]{9}")

    def test_sort_order_is_reproducible_and_reverse_changes_it(self) -> None:
        first = run_tool(
            "twig",
            ["-L", "--sort", "name", "--color", "never", "--hyperlink=never", self.fixture.src],
        )
        second = run_tool(
            "twig",
            ["-L", "--sort", "name", "--color", "never", "--hyperlink=never", self.fixture.src],
        )
        reverse = run_tool(
            "twig",
            ["-L", "-r", "--sort", "name", "--color", "never", "--hyperlink=never", self.fixture.src],
        )
        self.assertEqual(first.returncode, 0, first.plain)
        self.assertEqual(first.plain, second.plain)
        self.assertEqual(reverse.returncode, 0, reverse.plain)
        self.assertNotEqual(first.plain, reverse.plain)

    def test_size_count_header_and_color_hyperlink_contracts(self) -> None:
        detailed = run_tool(
            "twig",
            ["-a", "-l", "-s", "-c", "-v", "--color", "never", "--hyperlink=never", self.fixture.src],
        )
        self.assertEqual(detailed.returncode, 0, detailed.plain)
        self.assertIn("a.txt", detailed.plain)
        self.assertNotIn("Traceback", detailed.plain)

        colored = run_tool(
            "twig",
            ["-F", "--color", "always", "--hyperlink=never", self.fixture.src],
        )
        self.assertEqual(colored.returncode, 0, colored.plain)
        self.assertIn("\x1b[", colored.combined)

        linked = run_tool(
            "twig",
            ["-L", "--color", "never", "--hyperlink=always", self.fixture.src],
        )
        self.assertEqual(linked.returncode, 0, linked.plain)
        self.assertTrue(osc8_links(linked.combined), repr(linked.combined))

    def test_boolean_option_matrix_covers_all_valid_layout_combinations(self) -> None:
        option_groups = (
            ((), ("-a",), ("-A",)),
            ((), ("-L",), ("-l",)),
            ((), ("--dirs-only",), ("-d",)),
            ((), ("-p",), ("-s",)),
            ((), ("-c",), ("-t",)),
            ((), ("-F",), ("-x",)),
        )
        cases = [[]]
        for group in option_groups:
            cases.extend([list(choice) for choice in group if choice])
        for index, left in enumerate(option_groups):
            for right in option_groups[index + 1 :]:
                cases.extend(
                    [list(first + second) for first in left if first for second in right if second]
                )
        for selected in cases:
            with self.subTest(flags=selected):
                result = run_tool(
                    "twig",
                    [*selected, "--color", "never", "--hyperlink=never", self.fixture.src],
                )
                self.assertEqual(result.returncode, 0, result.plain)
                self.assertNotIn("panic", result.plain.lower())

    def test_true_size_and_hardlink_switch_change_only_allocated_accounting(self) -> None:
        deduped = run_tool(
            "twig",
            ["-n", "-S", "-s", "-L", "--color", "never", "--hyperlink=never", self.fixture.src],
        )
        doubled = run_tool(
            "twig",
            ["-n", "-S", "-H", "-s", "-L", "--color", "never", "--hyperlink=never", self.fixture.src],
        )
        self.assertEqual(deduped.returncode, 0, deduped.plain)
        self.assertEqual(doubled.returncode, 0, doubled.plain)
        self.assertIn("src", deduped.plain)
        self.assertIn("src", doubled.plain)
        self.assertNotEqual(deduped.plain, doubled.plain)

    def test_true_size_defaults_to_largest_last_and_reverse_inverts_it(self) -> None:
        small = self.fixture.write("src/small-size", "s")
        large = self.fixture.write("src/large-size", "l" * 65536)
        expected_order = [small.name, large.name]

        ascending = run_tool(
            "twig",
            ["-L", "-S", "--color", "never", "--hyperlink=never", self.fixture.src],
        )
        descending = run_tool(
            "twig",
            ["-L", "-S", "-r", "--color", "never", "--hyperlink=never", self.fixture.src],
        )
        self.assertEqual(ascending.returncode, 0, ascending.plain)
        self.assertEqual(descending.returncode, 0, descending.plain)

        ascending_names = [line.rsplit(maxsplit=1)[-1] for line in output_lines(ascending)]
        descending_names = [line.rsplit(maxsplit=1)[-1] for line in output_lines(descending)]
        self.assertLess(ascending_names.index(expected_order[0]), ascending_names.index(expected_order[1]))
        self.assertLess(descending_names.index(expected_order[1]), descending_names.index(expected_order[0]))

    def test_long_true_size_retains_the_long_metadata_columns(self) -> None:
        common = [
            "-F",
            "--almost-all",
            "-la",
            "--color",
            "never",
            "--hyperlink=never",
            self.fixture.src,
        ]
        date_sorted = run_tool("twig", [*common[:-1], "-D", common[-1]])
        size_sorted = run_tool("twig", [*common[:-1], "-S", common[-1]])
        self.assertEqual(date_sorted.returncode, 0, date_sorted.plain)
        self.assertEqual(size_sorted.returncode, 0, size_sorted.plain)

        metadata_line = re.compile(
            r"^(?P<mode>\S{10})\s+(?P<size>\S+)\s+(?P<owner>\S+)\s+"
            r"(?P<time>.+?)\s+(?P<name>a\.txt)$"
        )

        def parsed_a_txt(result):
            line = next(
                line
                for line in output_lines(result)
                if line.endswith(" a.txt") and " -> " not in line
            )
            match = metadata_line.fullmatch(line)
            self.assertIsNotNone(match, line)
            return match.groupdict()

        date_fields = parsed_a_txt(date_sorted)
        size_fields = parsed_a_txt(size_sorted)
        self.assertEqual(size_fields["mode"], date_fields["mode"])
        self.assertEqual(size_fields["owner"], date_fields["owner"])
        self.assertEqual(size_fields["time"], date_fields["time"])

    def test_file_heavy_long_size_listing_keeps_per_file_metadata(self) -> None:
        wide = self.fixture.src / "wide"
        wide.mkdir()
        for index in range(256):
            path = wide / f"file-{index:03d}"
            path.write_bytes(b"x" * (1 + index))
            path.chmod(0o750 if index % 7 == 0 else 0o640)
        shared = wide / "shared"
        shared.write_bytes(b"s" * 131072)
        for index in range(3):
            (wide / f"shared-alias-{index}").hardlink_to(shared)
        nested = wide / "nested"
        nested.mkdir()
        (nested / "shared-child").hardlink_to(shared)
        result = run_tool("twig", ["-laSF", "--color=never", "--hyperlink=never", wide])
        self.assertEqual(result.returncode, 0, result.plain)
        rows = {line.rsplit(maxsplit=1)[-1].rstrip("/@*"): line.split()
                for line in output_lines(result)}
        self.assertEqual(set(rows), {path.name for path in wide.iterdir()} | {"."})

        def printed_bytes(text):
            match = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)([BKMGTPE])", text)
            self.assertIsNotNone(match, text)
            scale = 1024 ** "BKMGTPE".index(match[2])
            return float(match[1]) * scale, 0.051 * scale

        for path in wide.iterdir():
            if path.is_dir():
                continue
            info = path.lstat()
            fields = rows[path.name]
            self.assertEqual(fields[0], stat.filemode(info.st_mode), path.name)
            size, tolerance = printed_bytes(fields[1])
            self.assertAlmostEqual(size, info.st_blocks * 512, delta=tolerance, msg=path.name)
        root_bytes = wide.lstat().st_blocks * 512
        seen = set()
        for current, dirs, files in os.walk(wide, followlinks=False):
            for name in [*dirs, *files]:
                info = (Path(current) / name).lstat()
                identity = (info.st_dev, info.st_ino)
                if not stat.S_ISDIR(info.st_mode) and info.st_nlink > 1:
                    if identity in seen:
                        continue
                    seen.add(identity)
                root_bytes += info.st_blocks * 512
        printed, tolerance = printed_bytes(rows["."][1])
        self.assertAlmostEqual(printed, root_bytes, delta=tolerance)

    def test_long_style_and_hyperlink_frames_do_not_cross_rows_or_metadata(self) -> None:
        self.fixture.write("src/line\nbreak", "escaped newline")
        self.fixture.write("src/tab\tname", "escaped tab")
        common = ["-F", "--almost-all", "-laS", self.fixture.src]
        plain = run_tool("twig", [*common[:-1], "--color=never", "--hyperlink=never", common[-1]])
        styled = run_tool("twig", [*common[:-1], "--color=always", "--hyperlink=always", common[-1]])
        self.assertEqual(plain.returncode, 0, plain.plain)
        self.assertEqual(styled.returncode, 0, styled.plain)
        self.assertEqual(strip_terminal_controls(styled.stdout), plain.stdout)
        self.assertIn("line\\nbreak", plain.stdout)
        self.assertIn("tab\\tname", plain.stdout)
        self.assertIn("\x1b[", styled.stdout)
        self.assertTrue(osc8_links(styled.stdout))
        for line in styled.stdout.splitlines():
            active = False
            for uri in re.findall(r"\x1b\]8;;([^\x07\x1b]*)(?:\x07|\x1b\\)", line):
                self.assertNotEqual(active, bool(uri), line)
                active = bool(uri)
            self.assertFalse(active, "hyperlink escaped its row: " + repr(line))
            if "\x1b]8;;" in line:
                prefix = strip_terminal_controls(line.split("\x1b]8;;", 1)[0])
                self.assertRegex(prefix, r"^[bcdlps-][rwxStTs-]{9}\s+\S+\s+\S+\s+")
        for _, label in osc8_links(styled.stdout):
            self.assertNotRegex(label, r"^[bcdlps-][rwxStTs-]{9}\s")

    def test_interactive_la_size_alias_auto_styles_match_forced_presentation(self) -> None:
        flags = ["-F", "--almost-all", "-laS", "--color=always", "--hyperlink=always", self.fixture.src]
        env = {**os.environ, "LC_ALL": "C", "LANG": "C", "TZ": "UTC",
               "TERM": "xterm-256color", "COLUMNS": "120", "LINES": "40",
               "XDG_CACHE_HOME": str(self.fixture.root / "pty-cache"),
               "XDG_STATE_HOME": str(self.fixture.root / "pty-state"),
               "FSX_INDEX_DB": str(self.fixture.root / "absent-index.sqlite")}
        env.pop("NO_COLOR", None)
        expected = run_tool("twig", flags, env=env)
        self.assertEqual(expected.returncode, 0, expected.plain)
        master, slave = pty.openpty()
        process = None
        captured = bytearray()
        try:
            process = subprocess.Popen([str(BINARIES["twig"]()), "-FU", "--almost-all", "-laS", str(self.fixture.src)],
                                       stdin=subprocess.DEVNULL, stdout=slave, stderr=slave, env=env)
            os.close(slave)
            slave = -1
            deadline = time.monotonic() + 5
            while True:
                remaining = deadline - time.monotonic()
                self.assertGreater(remaining, 0, "interactive listing timed out: " + repr(captured))
                if not select.select([master], [], [], remaining)[0]:
                    self.fail("interactive listing timed out: " + repr(captured))
                try:
                    chunk = os.read(master, 4096)
                except OSError as error:
                    if error.errno == errno.EIO:
                        break  # Linux PTY EOF after the child closes its slave.
                    raise
                if not chunk:
                    break
                captured.extend(chunk)
            self.assertEqual(process.wait(timeout=1), 0, captured.decode(errors="replace"))
            actual = captured.decode().replace("\r\n", "\n")
            self.assertEqual(actual, expected.stdout)
            self.assertTrue(osc8_links(actual))
        finally:
            if process is not None and process.poll() is None:
                process.kill()
                process.wait()
            os.close(master)
            if slave >= 0:
                os.close(slave)

    def test_multi_path_headers_and_absolute_output_are_unambiguous(self) -> None:
        result = run_tool(
            "twig",
            ["-L", "-v", "-X", "--color", "never", "--hyperlink=never", self.fixture.src, self.fixture.dst],
        )
        self.assertEqual(result.returncode, 0, result.plain)
        self.assertIn(str(self.fixture.src), result.plain)
        self.assertIn(str(self.fixture.dst), result.plain)

    def test_classified_rendering_matches_reviewed_golden(self) -> None:
        result = run_tool(
            "twig",
            ["-a", "-L", "-F", "--color", "never", "--hyperlink=never", self.fixture.src],
        )
        self.assertEqual(result.returncode, 0, result.plain)
        golden = (Path(__file__).parent / "goldens" / "twig_classified.txt").read_text()
        self.assertEqual(result.plain, golden.strip())


if __name__ == "__main__":
    unittest.main()
