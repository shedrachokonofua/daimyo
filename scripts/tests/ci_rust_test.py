"""Regression tests for the checks that decide how much CI work to run."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import ci_rust as ci  # noqa: E402


class Migrations(unittest.TestCase):
    def test_cargo_tracks_the_whole_embedded_directory(self):
        # This declaration is what allows CI to keep the dependency target
        # across added and removed migrations.
        root = Path(__file__).resolve().parents[2]
        build = root / ci.MIGRATIONS.parent / "build.rs"
        self.assertIn('println!("cargo:rerun-if-changed=migrations");', build.read_text())

    def check(self, *files):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            for name in files:
                (directory / name).touch()
            return ci.check_migrations(directory)

    def test_versions(self):
        self.assertEqual(self.check("1_create.sql", "notes.md", "020_pair.up.sql",
                                    "020_pair.down.sql", "999_x.sql"), 3)

    def test_report_every_collision(self):
        with self.assertRaises(ValueError) as error:
            self.check("0157_a.sql", "157_b.sql", "158_a.sql", "158_b.sql")
        self.assertIn("version 157", str(error.exception))
        self.assertIn("version 158", str(error.exception))

    def test_malformed(self):
        for files in [[], ["malformed.sql"], ["-1_a.sql"], ["9223372036854775808_b.sql"],
                      ["1_a.down.sql"], ["1_a.up.sql"], ["2_a.up.sql", "2_b.down.sql"],
                      ["3_a.sql", "3_a.up.sql", "3_a.down.sql"]]:
            with self.subTest(files=files), self.assertRaises(ValueError):
                self.check(*files)
        with tempfile.TemporaryDirectory() as temp:
            (Path(temp) / "1_link.sql").symlink_to(__file__)
            with self.assertRaises(ValueError):
                ci.check_migrations(Path(temp))


def package(name, path, *dependencies):
    return {"id": "id-" + name, "name": name,
            "manifest_path": "/work/" + path + "/Cargo.toml",
            "dependencies": list(dependencies)}


PACKAGES = [
    package("lib", "crates/lib", {"kind": "dev", "path": "/work/crates/bridge"}),
    package("bridge", "crates/bridge", {"optional": True, "path": "/work/crates/lib"}),
    package(ci.ENGINE, "crates/engine", {"kind": "build", "path": "/work/crates/bridge"}),
    package("app", "bins/server", {"target": "cfg(unix)", "path": "/work/crates/engine"}),
    package("tool", "bins/tool", {"name": "serde"}),
]
META = {"workspace_root": "/work", "workspace_members": [p["id"] for p in PACKAGES],
        "packages": PACKAGES}
MR = {"CI_PIPELINE_SOURCE": "merge_request_event", "CI_COMMIT_REF_PROTECTED": "false",
      "CI_MERGE_REQUEST_EVENT_TYPE": "detached", "CI_MERGE_REQUEST_DIFF_BASE_SHA": "a" * 40,
      "CI_COMMIT_SHA": "b" * 40}


class Selection(unittest.TestCase):
    def test_reverse_edges_and_cycles(self):
        self.assertEqual(ci.affected(META, ["crates/bridge/src/lib.rs"]),
                         ["app", "bridge", ci.ENGINE, "lib"])
        self.assertEqual(ci.affected(META, ["bins/server/tests/end to end.rs"]), ["app"])
        self.assertEqual(ci.affected(META, ["bins/tool/examples/new.rs", "crates/engine/src/x.rs"]),
                         ["app", ci.ENGINE, "tool"])

    def test_shared_or_ambiguous(self):
        for path in ["Cargo.lock", ".sqlx/query.json", "crates/lib/build.rs", "bins/tool/Cargo.toml",
                     "crates/store/migrations/1.sql", "crates/unknown/src/lib.rs", "docs/x.rs",
                     "bins/tool/src/../lib.rs", "crates/engine/tests/data.json"]:
            with self.subTest(path=path):
                self.assertIsNone(ci.affected(META, ["bins/server/src/main.rs", path]))
        self.assertIsNone(ci.affected(META, []))
        with self.assertRaises(ValueError):
            ci.affected(dict(META, packages=PACKAGES[:-1]), ["bins/server/src/main.rs"])

    def test_unprotected_detached_mrs_only(self):
        for key, value in [("CI_PIPELINE_SOURCE", "push"), ("CI_COMMIT_REF_PROTECTED", "true"),
                           ("CI_MERGE_REQUEST_EVENT_TYPE", "merged_result"),
                           ("CI_MERGE_REQUEST_DIFF_BASE_SHA", "0" * 40), ("DAIMYO_FULL_TESTS", "1")]:
            with self.subTest(key=key), patch.object(ci, "run") as run:
                self.assertIsNone(ci.select({**MR, key: value})[0])
                run.assert_not_called()
        for key in MR:
            self.assertIsNone(ci.select({k: v for k, v in MR.items() if k != key})[0])

    def test_verify_base_and_checkout(self):
        head = MR["CI_COMMIT_SHA"]
        with patch.object(ci, "run", side_effect=["c" * 40]):
            self.assertIsNone(ci.select(MR)[0])
        with patch.object(ci, "run", side_effect=[head, subprocess.CalledProcessError(1, "git")]):
            self.assertIsNone(ci.select(MR)[0])
        with patch.object(ci, "run", side_effect=[head, "", "bins/tool/src/main.rs\0",
                                                   json.dumps(META)]) as run:
            self.assertEqual(ci.select(MR)[0], ["tool"])
            run.assert_any_call("git", "merge-base", "--is-ancestor", "a" * 40, "HEAD")
            run.assert_any_call("git", "diff", "--no-renames", "--name-only", "-z", "a" * 40, "HEAD")

    def test_lanes_never_drop_or_duplicate_engine(self):
        cargo = ["cargo", "test", "--locked", "--no-fail-fast"]
        self.assertEqual(ci.command("workspace", None), cargo + ["--workspace", "--exclude", ci.ENGINE])
        self.assertEqual(ci.command("engine", None), cargo + ["-p", ci.ENGINE])
        self.assertEqual(ci.command("combined", None), cargo + ["--workspace"])
        self.assertEqual(ci.command("engine", ["app"]), [])
        self.assertEqual(ci.command("workspace", [ci.ENGINE]), [])
        both = ["app", ci.ENGINE]
        self.assertEqual(ci.command("workspace", both), cargo + ["-p", "app"])
        self.assertEqual(ci.command("engine", both), cargo + ["-p", ci.ENGINE])
        self.assertEqual(ci.command("combined", both), cargo + ["-p", "app", "-p", ci.ENGINE])


if __name__ == "__main__":
    unittest.main()
