import importlib.util
from math import prod
from pathlib import Path
import tempfile
import unittest

import h5py
import numpy as np


SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "bench" / "h5_equivalence.py"
spec = importlib.util.spec_from_file_location("h5_equivalence", SCRIPT)
checker = importlib.util.module_from_spec(spec)
spec.loader.exec_module(checker)


class EquivalenceTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.paths = tuple(Path(temporary.name) / (name + ".h5") for name in ("reference", "candidate"))

    def build(self, populate):
        for index, path in enumerate(self.paths):
            with h5py.File(path, "w") as output:
                populate(output, index)

    def compare(self, allow=None):
        lines = []
        count = checker.compare_files(*self.paths, allow=allow, report=lines.append, slice_elements=4)
        self.assertEqual(count, sum(line.startswith("DIFFER ") for line in lines))
        return count, "\n".join(lines)

    def test_equal_files_with_vlen_attributes_hard_links_and_different_offsets(self):
        def populate(f, i):
            if i:
                tmp = f.create_dataset("temporary", data=np.zeros(16))
            group = f.create_group("g")
            group.attrs["title"] = "contigs"
            dset = group.create_dataset("ids", data=[1, 3], chunks=(1,), compression="gzip")
            group["again"] = dset
            group["cycle"] = f
            group["soft"] = h5py.SoftLink("/g/ids")
            group["external"] = h5py.ExternalLink("absent.h5", "/g")
            group.attrs["ref"] = dset.ref
            group.attrs["region"] = dset.regionref[:1]
            f.create_dataset("scalar", data=np.int32(42))
            f.create_dataset("empty", shape=(0, 3), dtype="i8")
            f.create_dataset("null", data=h5py.Empty("f8"))
            f.attrs["null"] = h5py.Empty("f8")
            f["named"] = h5py.enum_dtype({"red": 1, "green": 2}, basetype="i2")
            if i:
                del f["temporary"]
                del tmp
        self.build(populate)
        self.assertEqual(self.compare()[0], 0)

    def test_differences_all_reported_including_nan_bits_signed_zero_and_attribute_values(self):
        def populate(f, i):
            block = np.zeros((2, 9), dtype="u8")
            block[0, 8] = 0x7ff8000000000001 + i
            block[1, 4] = 0x8000000000000000 if i else 0
            f.create_dataset("x", data=block.view("f8"), chunks=(1, 3), compression="gzip")
            f.attrs["bits"] = np.array([0x7ff8000000000002 + i], dtype="u8").view("f8")
            f.attrs["creation-date"] = f"date-{i}"
            f.create_dataset("label", shape=(), dtype="S8", data=b"abc" if i else b"q")
        self.build(populate)
        count, output = self.compare()
        self.assertEqual(count, 5, output)
        for text in ("/x value(0, 8)", "/x value(1, 4)", "/@bits", "/@creation-date", "/label"):
            self.assertIn(text, output)

    def test_array_typed_attributes_with_scalar_and_vector_dataspaces(self):
        def populate(f, i):
            element_type = np.dtype((">i4", (3,)))
            scalar = np.array([1, 2, 3 + i], dtype=">i4")
            vector = np.array([[1, 2, 3], [4, 5 + i, 6]], dtype=">i4")
            f.attrs.create("scalar", scalar, dtype=element_type)
            f.attrs.create("vector", vector, dtype=element_type)
        self.build(populate)
        self.assertEqual(checker.compare_files(self.paths[0], self.paths[0], report=lambda _: None), 0)
        count, output = self.compare()
        self.assertEqual(count, 2, output)
        self.assertIn("/@scalar value(2,)", output)
        self.assertIn("/@vector value(1, 1)", output)

    def test_storage_types_shapes_links_and_presence_are_independent(self):
        def populate(f, i):
            f.create_dataset("x", (6 + i,), chunks=(2 + i,), compression="gzip",
                             compression_opts=3 + i, shuffle=bool(i))
            f.create_dataset("state", data=[1], dtype=h5py.enum_dtype({"red": 1, "green": 2 + i}, "i2"))
            f["named"] = h5py.string_dtype("ascii" if i else "utf-8")
            f.attrs.create("string", "x", dtype=h5py.string_dtype("ascii" if i else "utf-8"))
            f.attrs["vector"] = np.zeros((1 + i,), dtype="i2")
            f.create_dataset("only" + str(i), data=[0])
            f["link"] = h5py.SoftLink("/only" + str(i))
            f["external"] = h5py.ExternalLink("other" + str(i), "/g")
            if i:
                f.attrs["extra"] = 3
        self.build(populate)
        count, output = self.compare()
        self.assertGreaterEqual(count, 10)
        for field in ("/x chunks", "/x filters", "/x shape", "/state dtype", "/named dtype",
                      "/@string dtype", "/@vector shape", "/only0 object", "/only1 object",
                      "/link object", "/external object", "/@extra present"):
            self.assertIn(field, output)

    def test_vlen_and_compound_values(self):
        def populate(f, i):
            vlen = h5py.vlen_dtype(np.dtype("float64"))
            v = f.create_dataset("v", (2,), dtype=vlen)
            v[0] = np.array([1., 2.])
            v[1] = np.array([0.] if i else [-0.])
            scalar = f.create_dataset("scalar", (), dtype=vlen)
            scalar[()] = np.zeros(1 + i)
            dtype = np.dtype([("state", "i2"), ("values", "f4", (2,))], align=True)
            values = np.array([(1, [-0. if i else 0., 4.])], dtype=dtype)
            f.create_dataset("records", data=values)
        self.build(populate)
        count, output = self.compare()
        self.assertEqual(count, 3, output)
        for field in ("/records value(0,)", "/scalar value()", "/v value(1,)"):
            self.assertIn(field, output)

    def test_versioned_pixel_maxshape_allowance_is_directional_and_path_bounded(self):
        def populate(f, i):
            for path in ("resolutions/100/pixels/count", "pixels/count", "resolutions/100/bins/chrom",
                         "resolutions/100/pixels/subdir/count"):
                f.create_dataset(path, (4,), dtype="i8", chunks=(2,), maxshape=(None if i else 4,))
            f.create_dataset("resolutions/100/pixels/finite", (4,), chunks=(2,), maxshape=(6 if i else 4,))
            f.create_dataset("resolutions/100/pixels/reserved", (4,), chunks=(2,), maxshape=(None if i else 6,))
            f.create_dataset("resolutions/100/pixels/from_unlimited", (4,), chunks=(2,), maxshape=(4 if i else None,))
            f.create_dataset("resolutions/100/pixels/grid", (4, 2), chunks=(2, 2), maxshape=(None if i else 4, 2))
        self.build(populate)
        self.assertEqual(self.compare()[0], 8)
        count, out = self.compare(checker.PIXEL_MAXSHAPE)
        self.assertEqual(count, 7, out)
        self.assertEqual(out.count("ALLOWED"), 1)
        self.assertIn("ALLOWED /resolutions/100/pixels/count maxshape", out)
        with self.assertRaises(ValueError):
            self.compare("maxshape:*")

    def test_pixel_allowance_checks_every_reachable_hard_path(self):
        for alias in ("dataset", "parent", "root-cycle", "pixels-only"):
            with self.subTest(alias=alias):
                def populate(f, i):
                    path = "/resolutions/1000/pixels/count"
                    column = f.create_dataset(path, data=[1, 2, 3], chunks=(3,), maxshape=(None if i else 3,))
                    if alias == "dataset":
                        f["z"] = column
                    elif alias == "parent":
                        f["z"] = column.parent
                    elif alias == "root-cycle":
                        f["z"] = f
                    else:
                        f["resolutions/2000"] = f["resolutions/1000"]
                        column.parent["alternate"] = column
                self.build(populate)
                count, output = self.compare(checker.PIXEL_MAXSHAPE)
                if alias == "pixels-only":
                    self.assertEqual(count, 0, output)
                    self.assertEqual(output.count("ALLOWED "), 1)
                else:
                    self.assertEqual(count, 1, output)
                    self.assertIn("DIFFER /z", output)
                    self.assertIn("maxshape", output)
                    self.assertNotIn("ALLOWED ", output)

    def test_earlier_alias_does_not_mask_dataset_or_group_changes(self):
        for group_alias in (False, True):
            with self.subTest(group_alias=group_alias):
                def populate(f, i):
                    obj = f.create_group("z") if group_alias else f
                    data = obj.create_dataset("data" if group_alias else "z", data=[10 + i])
                    data.attrs["count"] = i
                    f.attrs["points-to-data"] = data.ref
                    if i:
                        f["a"] = obj if group_alias else data
                self.build(populate)
                _, output = self.compare()
                path = "/z/data" if group_alias else "/z"
                self.assertIn("DIFFER /a object", output)
                self.assertIn(f"DIFFER {path} value(0,)", output)
                self.assertIn(f"DIFFER {path}@count value()", output)
                self.assertNotIn("points-to-data", output)

    def test_splitting_a_hard_link_reports_topology_and_values(self):
        def populate(f, i):
            f["a"] = [1]
            if i:
                f["b"] = [2]
            else:
                f["b"] = f["a"]
        self.build(populate)
        count, output = self.compare()
        self.assertEqual(count, 2, output)
        self.assertIn("DIFFER /b hard link", output)
        self.assertIn("DIFFER /b value(0,)", output)

    def test_tiles_bound_every_axis_and_cover_every_element_once(self):
        for shape in ((), (0,), (2, 3, 12), (9, 1), (1, 3, 3, 3)):
            grid = np.zeros(shape, dtype=int)
            for slab in checker.slabs(shape, 5):
                self.assertLessEqual(prod(s.stop - s.start for s in slab), 5)
                grid[slab] += 1
            self.assertTrue(np.all(grid == 1))
        self.assertEqual(checker.SLICE_ELEMENTS, 8_000_000)


if __name__ == "__main__":
    unittest.main()
