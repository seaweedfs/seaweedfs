"""Exact coverage before scope selection; the heavy-package rules afterward."""
import importlib.util
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location("planner", Path(__file__).with_name("unit-test-shards.py"))
planner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(planner)
MODULE = "example.invalid/product"
HEAVY = ("core/storage", "core/frontend/durable", "core/host/master", "core/authority")


class UnitShardTests(unittest.TestCase):
    def setUp(self):
        self.packages = [MODULE + "/" + p for p in (*HEAVY, "cmd/sw-block", "core/frontend/chunkstore", "internal/newpackage", "core/storage/child")]
        self.groups = planner.partition(MODULE, self.packages)

    def test_exact_cover_and_stable_order(self):
        flat = [p for group in self.groups.values() for p in group]
        self.assertCountEqual(flat, self.packages)
        self.assertEqual(len(flat), len(set(flat)))
        self.assertEqual(self.groups, planner.partition(MODULE, list(reversed(self.packages))))
        self.assertEqual(self.groups["g1"], [MODULE + "/core/storage"])
        self.assertEqual(self.groups["g2"], [MODULE + "/" + p for p in HEAVY[1:]])
        self.assertIn(MODULE + "/internal/newpackage", self.groups["g3"])
        self.assertIn(MODULE + "/core/storage/child", self.groups["g3"])

    def test_master_and_train_run_every_package(self):
        # No changed-path list is written for either, so the choice must not
        # need one: a heavy package can break through a dependency, or through
        # two pull requests that each passed alone.
        for event, ref in (("push", ""), ("pull_request", "train/next")):
            for changed in ([], ["core/lifecycle/x.go"]):
                with self.subTest(event=event, ref=ref, changed=changed):
                    self.assertEqual(planner.select(MODULE, self.groups, event, ref, changed), self.groups)

    def test_ordinary_pr_runs_the_heavy_packages_it_touches(self):
        all_changed = [p + "/changed.go" for p in HEAVY]
        untouched = planner.select(MODULE, self.groups, "pull_request", "fix/x", ["core/lifecycle/x.go"])
        self.assertEqual(untouched, {"g1": [], "g2": [], "g3": self.groups["g3"]})
        self.assertEqual(planner.select(MODULE, self.groups, "pull_request", "fix/x", all_changed), self.groups)
        for path in HEAVY:
            selected = planner.select(MODULE, self.groups, "pull_request", "fix/x", [path + "/x.go"])
            heavy = selected["g1"] + selected["g2"]
            self.assertEqual(heavy, [MODULE + "/" + path])
        nested = planner.select(MODULE, self.groups, "pull_request", "fix/x", ["core/storage/child/x.go", "core/storage/"])
        self.assertEqual(nested["g1"], [])
        self.assertEqual(nested["g2"], [])
        self.assertEqual(nested["g3"], self.groups["g3"])

    def test_invalid_inventory_is_refused(self):
        for packages in ([], self.packages + [self.packages[0]], self.packages[1:], self.packages + ["other/pkg"]):
            with self.subTest(packages=packages), self.assertRaises(ValueError):
                planner.partition(MODULE, packages)


if __name__ == "__main__":
    unittest.main()
