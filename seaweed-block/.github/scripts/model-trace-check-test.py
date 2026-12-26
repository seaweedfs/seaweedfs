#!/usr/bin/env python3
import importlib.util
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SCRIPT = Path(__file__).with_name("model-trace-check.py")
spec = importlib.util.spec_from_file_location("model_trace", SCRIPT)
checker = importlib.util.module_from_spec(spec)
spec.loader.exec_module(checker)


class ModelTraceTests(unittest.TestCase):
    mapping = {"core/a.go": {"EngineAdapter.Begin", "EngineAdapter.NoOpCut"}, "core/b.go": {"MoveAdmission.Revoke"}}

    def test_each_mapped_file_needs_its_own_citation(self):
        problems = checker.check("EngineAdapter.Begin", ["core/a.go", "core/b.go"], self.mapping)
        self.assertEqual(len(problems), 1)
        self.assertIn("core/b.go", problems[0])
        self.assertEqual(checker.check("EngineAdapter.Begin; MoveAdmission.Revoke", list(self.mapping), self.mapping), [])

    def test_mapped_file_refuses_free_text_wrong_actions_and_lookalikes(self):
        for model in ("exhausted", "EngineAdapter.Unknown", "Other.Begin", "EngineAdapter.BeginExtra",
                      "docs/EngineAdapter.Begin", "example: EngineAdapter.Begin", "NONE: no state changes",
                      "NONE (pure function of Other)", "NONE (pure function of EngineAdapter) extra"):
            with self.subTest(model=model):
                self.assertEqual(len(checker.check(model, ["core/a.go"], self.mapping)), 1)

    def test_pure_function_exception_is_module_specific(self):
        self.assertEqual(checker.check("NONE (pure function of EngineAdapter)", ["core/a.go"], self.mapping), [])
        self.assertEqual(len(checker.check("NONE (pure function of EngineAdapter)", ["core/b.go"], self.mapping)), 1)

    def test_a_function_outside_the_files_modules_is_named_with_its_file(self):
        for function in ("ReadStore", "Host.ReadStore"):
            model = f"NONE (outside the modules of core/a.go: {function})"
            with self.subTest(model=model):
                self.assertEqual(checker.check(model, ["core/a.go"], self.mapping), [])
                self.assertEqual(checker.check(model + "; MoveAdmission.Revoke", list(self.mapping), self.mapping), [])
                # It answers for its own file only.
                problems = checker.check(model, list(self.mapping), self.mapping)
                self.assertEqual(len(problems), 1)
                self.assertIn("core/b.go", problems[0])

    def test_outside_citation_refuses_other_files_missing_functions_and_prose(self):
        for model in ("NONE (outside the modules of core/b.go: ReadStore)",
                      "NONE (outside the modules of a.go: ReadStore)",
                      "NONE (outside the modules of seaweed-block/core/a.go: ReadStore)",
                      "NONE (outside the modules of core/a_go: ReadStore)",
                      "NONE (outside the modules of core/a.go)",
                      "NONE (outside the modules of core/a.go: )",
                      "NONE (outside the modules of core/a.go: no state changes)",
                      "NONE (outside the modules of core/a.go: ReadStore, Other)",
                      "NONE (outside the modules of core/a.go: a.b.c)",
                      "NONE (outside the modules of core/a.go: ReadStore) extra",
                      "example: NONE (outside the modules of core/a.go: ReadStore)",
                      "NONE: outside the modules of core/a.go: ReadStore"):
            with self.subTest(model=model):
                self.assertEqual(len(checker.check(model, ["core/a.go"], self.mapping)), 1)

    def test_a_refusal_names_every_accepted_form(self):
        problem = checker.check("exhausted", ["core/a.go"], self.mapping)[0]
        for form in ("EngineAdapter.Begin", "NONE (pure function of its module)",
                     "NONE (outside the modules of core/a.go: <function>)"):
            self.assertIn(form, problem)

    def test_block12_none_rows_are_read_apart_and_waive_nothing(self):
        import tempfile as _tf
        rows = ["core/a.go\tBlock12.Prepare", "core/a.go\tNONE: outside-model-scope: transport setup only",
                "core/n.go\tNONE: not-a-safety-bound: the release timer returns control"]
        with _tf.TemporaryDirectory() as tmp:
            path = Path(tmp) / "m.tsv"
            path.write_text("\n".join(sorted(rows)) + "\n", encoding="utf-8")
            mapping = checker.read_mapping(path)
        # The NONE annotation is no action: a mixed path still needs its action cited.
        self.assertEqual(mapping["core/a.go"], {"Block12.Prepare"})
        self.assertNotIn("core/n.go", mapping)
        self.assertEqual(len(checker.check("existing prose", ["core/a.go"], mapping)), 1)
        self.assertEqual(checker.check("Block12.Prepare", ["core/a.go"], mapping), [])

    def test_block12_none_rows_refuse_unknown_class_and_short_reason(self):
        import tempfile as _tf
        for bad in ("core/a.go\tNONE: nope: transport setup only", "core/a.go\tNONE: outside-model-scope: short",
                    "core/a.go\tNONE: outside-model-scope:", "core/a.go\tNONE: no model row maps this file"):
            with self.subTest(row=bad), _tf.TemporaryDirectory() as tmp:
                path = Path(tmp) / "m.tsv"
                path.write_text(bad + "\ncore/b.go\tMoveAdmission.Revoke\n", encoding="utf-8")  # sorted: only the NONE row is wrong
                with self.assertRaises(ValueError):
                    checker.read_mapping(path)

    def test_not_accepted_rows_are_read_apart(self):
        import tempfile as _tf
        with _tf.TemporaryDirectory() as tmp:
            path = Path(tmp) / "m.tsv"
            path.write_text("core/a.go\tBlock12.Prepare\ncore/c.go\tNOT ACCEPTED: slice 12: the cap's first round is not accepted\n", encoding="utf-8")
            mapping = checker.read_mapping(path)
            self.assertNotIn("core/c.go", mapping)
            path.write_text("core/a.go\tBlock12.Prepare\ncore/c.go\tNOT ACCEPTED: the cap\n", encoding="utf-8")
            with self.assertRaises(ValueError):
                checker.read_mapping(path)

    def test_unmapped_files_keep_existing_policy(self):
        self.assertEqual(checker.check("existing prose", ["docs/a.md", "core/a.go.bak"], self.mapping), [])

    def test_line_only_rebase_keeps_committed_mapping_and_obligations(self):
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "a.go"
            mapping = Path(tmp) / "model-code-trace.tsv"
            mapping.write_text("core/a.go\tEngineAdapter.Begin\n", encoding="utf-8")
            committed = mapping.read_bytes()
            for padding in ("", "// unrelated rebase\n\n\n"):
                source.write_text(padding + "package a\nfunc begin() {}\n", encoding="utf-8")
                actual = checker.read_mapping(mapping)
                self.assertEqual(checker.check("EngineAdapter.Begin", ["core/a.go"], actual), [])
                self.assertEqual(len(checker.check("Other.Begin", ["core/a.go"], actual)), 1)
                self.assertEqual(mapping.read_bytes(), committed)

    def test_repository_map_covers_claimed_head_create(self):
        github = SCRIPT.parent.parent
        mapping_path = github / "model-code-trace.tsv"
        mapping = checker.read_mapping(mapping_path)
        path = "core/frontend/chunkstore/layout/create.go"
        scope = github / "block12-scope.txt"
        in_scope = scope.exists() and path in scope.read_text(encoding="utf-8").split()
        if (github / "block12-model.sha256").exists() and in_scope:
            # The signed Block12 trace is installed and create.go is in its scope: create.go carries its classified rows (a Block12
            # action, a classified NONE, or both), and whatever action it maps must still be cited.
            rows = [line.split("\t", 1)[1] for line in mapping_path.read_text(encoding="utf-8").splitlines()
                    if line.startswith(path + "\t")]
            self.assertTrue(rows, f"{path} has no row in the installed trace")
            for row in rows:
                self.assertTrue(row.startswith("Block12.") or checker.NONE_ROW.fullmatch(row), row)
            for action in sorted(mapping.get(path, ())):
                self.assertEqual(checker.check(action, [path], mapping), [])
            if mapping.get(path):
                self.assertEqual(len(checker.check("VolumeCreate.Unknown", [path], mapping)), 1)
        else:
            self.assertEqual(checker.check("VolumeCreate.Claim", [path], mapping), [])
            self.assertEqual(len(checker.check("VolumeCreate.Unknown", [path], mapping)), 1)

    def test_a_mapped_create_file_keeps_citation_semantics(self):
        # The citation rule on a mapped fixture, whichever trace the repository has installed.
        mapping = {"core/x/create.go": {"VolumeCreate.Claim"}}
        self.assertEqual(checker.check("VolumeCreate.Claim", ["core/x/create.go"], mapping), [])
        self.assertEqual(len(checker.check("VolumeCreate.Unknown", ["core/x/create.go"], mapping)), 1)

    def test_repository_map_covers_the_replica_receiver(self):
        mapping = checker.read_mapping(SCRIPT.parent.parent / "model-code-trace.tsv")
        paths = ["core/transport/replica.go"]
        self.assertEqual(checker.check("ReplicationPeer.Ship", paths, mapping), [])
        self.assertEqual(len(checker.check("VolumeCreate.Claim", paths, mapping)), 1)

    def test_cli_checks_nul_paths_and_model_citations(self):
        with tempfile.TemporaryDirectory() as tmp:
            mapping = Path(tmp) / "map.tsv"
            mapping.write_text("# exact paths\ncore/a.go\tEngineAdapter.Begin\n", encoding="utf-8")
            def run(model, paths):
                return subprocess.run([sys.executable, str(SCRIPT), str(mapping), model],
                                      input=paths, capture_output=True).returncode
            self.assertEqual(run("EngineAdapter.Begin", b"core/a.go\0"), 0)
            self.assertEqual(run("unstructured prose", b"core/a.go\0"), 1)
            self.assertEqual(run("EngineAdapter.Begin", b"core/a.go"), 2)
            self.assertEqual(run("EngineAdapter.Begin", b"\0"), 2)
            # Made outside the module: no path would match the map.
            self.assertEqual(run("EngineAdapter.Begin", b"seaweed-block/core/a.go\0"), 2)
            self.assertEqual(run("EngineAdapter.Begin", b"core/a.go\0seaweed-block/docs/a.md\0"), 2)

    def test_mapping_refuses_missing_empty_and_malformed_data(self):
        with tempfile.TemporaryDirectory() as tmp:
            mapping = Path(tmp) / "map.tsv"
            with self.assertRaises(OSError):
                checker.read_mapping(mapping)
            for content in ("# not populated\n", "core/a.go EngineAdapter.Begin\n",
                            "../core/a.go\tEngineAdapter.Begin\n", "core//a.go\tEngineAdapter.Begin\n",
                            "core/a.go\tKernel\n", "core/a.go\tEngineAdapter.Begin extra\n"):
                with self.subTest(content=content):
                    mapping.write_text(content, encoding="utf-8")
                    with self.assertRaises(ValueError):
                        checker.read_mapping(mapping)

    def test_mapping_requires_sorted_unique_rows_after_resolution(self):
        with tempfile.TemporaryDirectory() as tmp:
            mapping = Path(tmp) / "map.tsv"
            a = "core/a.go\tEngineAdapter.Begin\n"
            b = "core/b.go\tMoveAdmission.Revoke\n"
            for content in (b + a, a + a):
                with self.subTest(content=content):
                    mapping.write_text(content, encoding="utf-8")
                    with self.assertRaisesRegex(ValueError, "sorted and unique"):
                        checker.read_mapping(mapping)
            mapping.write_text(a + b, encoding="utf-8")
            self.assertEqual(set(checker.read_mapping(mapping)), {"core/a.go", "core/b.go"})

    def test_model_trace_deletion_and_adjacent_addition_require_resolution(self):
        attributes = (SCRIPT.parent.parent.parent / ".gitattributes").read_text(encoding="utf-8")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            def git(*args, check=True):
                return subprocess.run(["git", *args], cwd=root, capture_output=True,
                                      check=check, text=True, timeout=15)
            git("init", "-b", "base")
            git("config", "user.name", "Example")
            git("config", "user.email", "example@example.invalid")
            git("config", "commit.gpgsign", "false")
            (root / ".gitattributes").write_text(attributes, encoding="utf-8")
            mapping = root / ".github" / "model-code-trace.tsv"
            mapping.parent.mkdir()
            a = "core/a.go\tEngineAdapter.Begin\n"
            removed = "core/b.go\tMoveAdmission.Revoke\n"
            added = "core/b.go\tVolumeCreate.Claim\n"
            c = "core/c.go\tVolumeCreate.Claim\n"
            mapping.write_text(a + removed + c, encoding="utf-8")
            git("add", ".")
            git("commit", "-m", "base")
            git("switch", "-c", "remove")
            mapping.write_text(a + c, encoding="utf-8")
            git("commit", "-am", "remove obsolete binding")
            git("switch", "-c", "add", "base")
            mapping.write_text(a + removed + added + c, encoding="utf-8")
            git("commit", "-am", "add adjacent binding")
            git("switch", "remove")
            merged = git("merge", "--no-edit", "add", check=False)
            self.assertEqual(merged.returncode, 1, merged.stdout + merged.stderr)
            self.assertIn("<<<<<<<", mapping.read_text(encoding="utf-8"))
            # Resolve deliberately: keep the new binding, preserve the deletion.
            mapping.write_text(a + added + c, encoding="utf-8")
            self.assertNotIn(removed, mapping.read_text(encoding="utf-8"))
            self.assertEqual(checker.read_mapping(mapping)["core/b.go"], {"VolumeCreate.Claim"})
        attr = subprocess.run(["git", "check-attr", "merge", "--", ".github/model-code-trace.tsv"],
                              cwd=SCRIPT.parent.parent.parent, capture_output=True, check=True, text=True, timeout=15)
        self.assertEqual(attr.stdout.strip(), ".github/model-code-trace.tsv: merge: unspecified")


if __name__ == "__main__":
    unittest.main()
