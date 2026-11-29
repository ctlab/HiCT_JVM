#!/usr/bin/env python3
"""Compare logical HDF5 data and converter storage schemas, streaming dataset values."""

import argparse
from collections import deque
from math import prod
import re
import sys

import h5py
import numpy as np


SLICE_ELEMENTS = 8_000_000
PIXEL_MAXSHAPE = "maxshape:/resolutions/*/pixels/*"


def slabs(shape, limit):
    """Tile from the last dimension inward, including when a row exceeds the limit."""
    if not shape:
        yield ()
        return
    if not all(shape):
        return
    tile = [1] * len(shape)
    for axis in reversed(range(len(shape))):
        tile[axis] = min(shape[axis], limit)
        limit //= tile[axis]
    def selections(axis, prefix):
        if axis == len(shape):
            yield prefix
            return
        for pos in range(0, shape[axis], tile[axis]):
            stop = min(pos + tile[axis], shape[axis])
            yield from selections(axis + 1, prefix + (slice(pos, stop),))

    yield from selections(0, ())


HARD_KINDS = {"group", "dataset", "datatype"}


class Hierarchy:
    """Store each object's hard-link edges once, including cycles."""

    def __init__(self, file):
        self.paths = {}
        self.children = {}
        self.root = self._visit(file, "/")

    def _visit(self, item, path):
        address = h5py.h5o.get_info(item.id).addr
        kind = ("group" if isinstance(item, h5py.Group) else
                "dataset" if isinstance(item, h5py.Dataset) else "datatype")
        if address not in self.paths:
            self.paths[address] = path
            if kind == "group":
                children = self.children[address] = {}
                for name in sorted(item):
                    link = item.get(name, getlink=True)
                    if isinstance(link, h5py.SoftLink):
                        children[name] = ("soft link", link.path)
                    elif isinstance(link, h5py.ExternalLink):
                        children[name] = ("external link", (link.filename, link.path))
                    else:
                        children[name] = self._visit(item[name], path.rstrip("/") + "/" + name)
        return kind, address

    def nonpixel_paths(self):
        """Find an out-of-scope hard path for each dataset that has one."""
        outside = {}
        pending = deque([(self.root, "/", 0)])
        visited = set()
        # State is the number of matched path components, or -1 after a mismatch.
        # Visiting a group's different prefix states includes group aliases and
        # terminates even if a descendant has a hard link back to the root.
        while pending:
            (kind, address), path, depth = pending.popleft()
            if (address, depth) in visited:
                continue
            visited.add((address, depth))
            if kind == "dataset" and depth != 4:
                outside.setdefault(address, path)
            for name, child in self.children.get(address, {}).items():
                if child[0] not in HARD_KINDS:
                    continue
                matches = ((depth == 0 and name == "resolutions")
                           or (depth == 1 and re.fullmatch(r"[0-9]+", name))
                           or (depth == 2 and name == "pixels") or depth == 3)
                pending.append((child, path.rstrip("/") + "/" + name, depth + 1 if matches else -1))
        return outside


def aligned_objects(left, right, difference):
    """Compare link topology and find common objects even when their first paths differ."""
    pending = deque([("/", left.root, right.root)])
    visited = set()
    paired_left, paired_right = {}, {}
    objects = []
    while pending:
        path, a, b = pending.popleft()
        a_kind, a_target = a or (None, None)
        b_kind, b_target = b or (None, None)
        if a_kind != b_kind or (a_kind not in HARD_KINDS and a != b):
            # Symbolic links have explicit targets. Hard links are compared by
            # correspondence, since addresses from different files never identify a match.
            difference(path, "object", a_kind if a_kind in HARD_KINDS else a,
                       b_kind if b_kind in HARD_KINDS else b)
        if (a, b) in visited:
            continue
        visited.add((a, b))
        if a_kind == b_kind and a_kind in HARD_KINDS:
            old_left = paired_left.get(a_target)
            old_right = paired_right.get(b_target)
            if old_left or old_right:
                difference(path, "hard link", old_left or path, old_right or path)
            else:
                # Give object/region references matching names even if the
                # candidate has an extra, lexicographically earlier hard link.
                left.paths[a_target] = right.paths[b_target] = path
            paired_left.setdefault(a_target, path)
            paired_right.setdefault(b_target, path)
            objects.append((path, a_kind))
        a_children = left.children.get(a_target, {}) if a_kind == "group" else {}
        b_children = right.children.get(b_target, {}) if b_kind == "group" else {}
        for name in sorted(a_children.keys() | b_children.keys()):
            pending.append((path.rstrip("/") + "/" + name, a_children.get(name), b_children.get(name)))
    return objects


def read_slab(dataset, slab):
    if slab:
        return np.asarray(dataset[slab])
    # h5py unboxes scalar vlen sequences and trims scalar fixed-width strings.
    # Restore the HDF5 element's declared dtype and retain its scalar coordinate.
    result = np.empty((), dtype=dataset.dtype)
    result[()] = dataset[()]
    return result


def filter_pipeline(dataset):
    properties = dataset.id.get_create_plist()
    return tuple(properties.get_filter(i)[:3] for i in range(properties.get_nfilters()))


def value_token(value, source, canonical):
    """Represent a nontrivial element without object pointers or compound padding."""
    if isinstance(value, h5py.Reference):
        if not value:
            return None
        target = canonical[h5py.h5o.get_info(source[value].id).addr]
        if isinstance(value, h5py.RegionReference):
            region = h5py.h5r.get_region(value, source.id)
            kind = region.get_select_type()
            selection = None
            if kind == h5py.h5s.SEL_HYPERSLABS:
                selection = region.get_select_hyper_blocklist().tolist()
            elif kind == h5py.h5s.SEL_POINTS:
                selection = region.get_select_elem_pointlist().tolist()
            return target, kind, selection
        return target
    if isinstance(value, (bytes, str)):
        return value
    array = np.asarray(value)
    if array.dtype.names:
        return tuple(value_token(array[name], source, canonical) for name in array.dtype.names)
    if array.dtype.hasobject:
        return array.shape, tuple(value_token(v, source, canonical) for v in array.flat)
    return array.shape, array.tobytes()


def value_differences(a, b, sources, paths):
    """Yield differing indices. The common numeric path compares bits in bulk."""
    if a.dtype.hasobject or a.dtype.names:
        for index in np.ndindex(a.shape):
            if value_token(a[index], sources[0], paths[0]) != value_token(b[index], sources[1], paths[1]):
                yield index
        return
    item = np.dtype((np.void, a.dtype.itemsize))
    left = np.ascontiguousarray(a).view(item).reshape(a.shape)
    right = np.ascontiguousarray(b).view(item).reshape(b.shape)
    unequal = left != right
    if np.any(unequal):
        for index in np.argwhere(unequal):
            yield tuple(int(i) for i in index)


def string_properties(type_id):
    # H5Tequal considers variable-length ASCII and UTF-8 strings equivalent.
    kind = type_id.get_class()
    if kind == h5py.h5t.STRING:
        return type_id.get_cset(), type_id.get_strpad(), type_id.is_variable_str()
    if kind == h5py.h5t.COMPOUND:
        return tuple(string_properties(type_id.get_member_type(i)) for i in range(type_id.get_nmembers()))
    if kind in (h5py.h5t.ARRAY, h5py.h5t.VLEN):
        return string_properties(type_id.get_super())
    return None


def describe_type(type_id):
    if type_id.get_class() == h5py.h5t.ENUM:
        return {type_id.get_member_name(i): type_id.get_member_value(i)
                for i in range(type_id.get_nmembers())}
    return f"{type_id.dtype}, HDF5 class {type_id.get_class()} (encoding {type_id.encode().hex()})"


def compare_files(reference, candidate, *, allow=None, report=print, slice_elements=SLICE_ELEMENTS):
    if allow not in (None, PIXEL_MAXSHAPE) or slice_elements < 1:
        raise ValueError("Invalid equivalence allowance or slice size")
    forbidden = 0

    def difference(path, field, left, right):
        nonlocal forbidden
        forbidden += 1
        report(f"DIFFER {path} {field}: {left!r} != {right!r}")

    with h5py.File(reference, "r") as first, h5py.File(candidate, "r") as second:
        hierarchy1, hierarchy2 = Hierarchy(first), Hierarchy(second)
        objects = aligned_objects(hierarchy1, hierarchy2, difference)
        names1, names2 = hierarchy1.paths, hierarchy2.paths
        if allow == PIXEL_MAXSHAPE:
            outside1, outside2 = hierarchy1.nonpixel_paths(), hierarchy2.nonpixel_paths()

        def compare_values(path, left, right, starts):
            for index in value_differences(left, right, (first, second), (names1, names2)):
                coordinate = tuple(offset + pos for offset, pos in zip(starts, index))
                a, b = left[index], right[index]
                difference(path, f"value{coordinate}", value_token(a, first, names1),
                           value_token(b, second, names2))

        def check_type(path, a, b):
            if not a.equal(b) or string_properties(a) != string_properties(b):
                difference(path, "dtype", describe_type(a), describe_type(b))
                return False
            return True

        def compare_attributes(path, a, b):
            for name in sorted(set(a.attrs) | set(b.attrs)):
                attr = f"{path}@{name}"
                if name not in a.attrs or name not in b.attrs:
                    difference(attr, "present", name in a.attrs, name in b.attrs)
                    continue
                x, y = a.attrs.get_id(name), b.attrs.get_id(name)
                same_type = check_type(attr, x.get_type(), y.get_type())
                if x.shape != y.shape:
                    difference(attr, "shape", x.shape, y.shape)
                elif same_type and x.shape is not None:
                    # An attribute is atomic in HDF5. Reading it in one operation
                    # also preserves vlen array attributes with a scalar dataspace.
                    left = np.empty(x.shape, dtype=x.dtype)
                    right = np.empty(y.shape, dtype=y.dtype)
                    # NumPy expands an HDF5 array datatype into extra dimensions.
                    # Pass the element type explicitly so HDF5 retains that boundary.
                    x.read(left, mtype=h5py.h5t.py_create(x.dtype))
                    y.read(right, mtype=h5py.h5t.py_create(y.dtype))
                    compare_values(attr, left, right, (0,) * left.ndim)

        def compare_dataset(path, a, b):
            same_type = check_type(path, a.id.get_type(), b.id.get_type())
            for field, left, right in (
                ("shape", a.shape, b.shape),
                ("layout", a.id.get_create_plist().get_layout(), b.id.get_create_plist().get_layout()),
                ("chunks", a.chunks, b.chunks),
                ("filters", filter_pipeline(a), filter_pipeline(b)),
            ):
                if left != right:
                    difference(path, field, left, right)
            if a.maxshape != b.maxshape:
                forbidden_path = path
                if (allow == PIXEL_MAXSHAPE and a.ndim == 1 and a.shape == b.shape
                        and a.maxshape == a.shape and b.maxshape == (None,)):
                    forbidden_path = (outside1.get(h5py.h5o.get_info(a.id).addr)
                                      or outside2.get(h5py.h5o.get_info(b.id).addr))
                if forbidden_path is None:
                    report(f"ALLOWED {path} maxshape: {a.maxshape!r} -> {b.maxshape!r}")
                else:
                    difference(forbidden_path, "maxshape", a.maxshape, b.maxshape)
            if not same_type or a.shape is None or b.shape is None or a.ndim != b.ndim:
                return
            shape = tuple(min(left, right) for left, right in zip(a.shape, b.shape))
            # A dataset of fixed-size array elements has additional NumPy axes.
            extra_shape = a.dtype.subdtype[1] if a.dtype.subdtype else ()
            for slab in slabs(shape, max(1, slice_elements // prod(extra_shape))):
                left, right = read_slab(a, slab), read_slab(b, slab)
                starts = tuple(s.start for s in slab) + (0,) * len(extra_shape)
                compare_values(path, left, right, starts)

        for path, kind in objects:
            a, b = first[path], second[path]
            compare_attributes(path, a, b)
            if kind == "dataset":
                compare_dataset(path, a, b)
            elif kind == "datatype":
                check_type(path, a.id, b.id)
    report(f"{forbidden} forbidden differences")
    return forbidden


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reference", help="Legacy or reference file")
    parser.add_argument("candidate", help="File to compare to the reference")
    parser.add_argument("--allow", choices=(PIXEL_MAXSHAPE,),
                        help="Permit 1-D exported pixel columns to grow from fixed to unlimited")
    args = parser.parse_args()
    try:
        return int(bool(compare_files(args.reference, args.candidate, allow=args.allow)))
    except (OSError, ValueError, RuntimeError) as error:
        print(f"Could not compare HDF5 files: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
