import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts" / "ci"))
from set_release_version import guard_publication, series_version


FIRST = "ab12cd3" + "1" * 33
SECOND = "1234567" + "2" * 33
THIRD = "a1b2c3d" + "3" * 33


class ReleaseVersionTest(unittest.TestCase):
    def test_empty_series_and_first_stable(self):
        self.assertEqual("3.0.612-ci1-ab12cd3", series_version("development", 3, "612", FIRST, {}))
        self.assertEqual("3.1.0", series_version("stable", 3, "613", SECOND, {}))
        tags = {"v3.1.0": SECOND}
        self.assertEqual("3.1.690-ci1-a1b2c3d", series_version("development", 3, "690", THIRD, tags))
        self.assertEqual("3.2.0", series_version("stable", 3, "691", THIRD, tags))

    def test_tagged_commit_keeps_its_stable_or_development_version(self):
        tags = {"v3.1.0": SECOND, "v3.2.0": THIRD, "jvm-sfx-native-3.0.612-ci1-ab12cd3": FIRST}
        self.assertEqual("3.1.0", series_version("stable", 3, "770", SECOND, tags))
        self.assertEqual("3.0.612-ci1-ab12cd3", series_version("development", 3, "771", FIRST, tags))
        guard_publication("3.2.0", "v3.2.0", THIRD, tags, [("v3.2.0", "v3.2.0")])
        with self.assertRaisesRegex(ValueError, r"published 3\.2\.0; nothing was published"):
            guard_publication("3.1.0", "v3.1.0", SECOND, tags, [])

    def test_new_major_starts_its_own_series(self):
        tags = {"v3.5.0": FIRST, "jvm-sfx-native-3.5.999-ci1-1234567": SECOND}
        self.assertEqual("4.0.690-ci1-a1b2c3d", series_version("development", 4, "690", THIRD, tags))
        self.assertEqual("4.1.0", series_version("stable", 4, "691", THIRD, tags))
        guard_publication("4.1.0", "v4.1.0", THIRD, tags, [])

    def test_fast_successive_stable_merges_use_consecutive_minors(self):
        tags = {"v3.1.0": FIRST}
        second_version = series_version("stable", 3, "710", SECOND, tags)
        self.assertEqual("3.2.0", second_version)
        guard_publication(second_version, "v" + second_version, SECOND, tags, [])
        tags["v" + second_version] = SECOND
        third_version = series_version("stable", 3, "711", THIRD, tags)
        self.assertEqual("3.3.0", third_version)
        guard_publication(third_version, "v" + third_version, THIRD, tags, [])

    def test_guard_refuses_equal_wrong_commit_older_and_stray_prerelease(self):
        cases = [
            ({"v3.2.0": FIRST}, [], "3.2.0"),
            ({"jvm-sfx-native-3.2.0-ci1-ab12cd3": FIRST}, [], "3.2.0"),
            ({}, [("v3.4.0", "v3.4.0")], "3.4.0"),
            ({"v3.11.0-preview.2": FIRST}, [], "3.11.0"),
            ({}, [("latest-master", "3.3.1-ci1-ab12cd3")], "3.3.1"),
        ]
        for tags, releases, published in cases:
            with self.subTest(tags=tags, releases=releases):
                with self.assertRaises(ValueError) as rejected:
                    guard_publication("3.2.0", "v3.2.0", SECOND, tags, releases)
                self.assertEqual(f"Version 3.2.0 would not be newer than the published {published}; nothing was published",
                                 str(rejected.exception))


if __name__ == "__main__":
    unittest.main()
