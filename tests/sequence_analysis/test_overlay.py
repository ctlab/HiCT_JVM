import sys
from pathlib import Path
import hashlib
import h5py
import numpy as np
import pytest
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'scripts/sequence_analysis'))
from overlay_store import OverlayWriter, SCALE


def template(path, stripes=2):
    with h5py.File(path, 'w') as f:
        contigs = f.create_group('contig_info')
        contigs['contig_name'] = np.array(['A', 'B'], dtype=h5py.string_dtype())
        contigs['contig_length_bp'] = [8, 8]
        r = f.create_group('resolutions/2')
        r.create_group('contigs')['contig_length_bins'] = [4, 4]
        r.create_group('atl')['basis_atu'] = [[0, 0, 4, 0], [1, 0, 4, 0]]
        r.create_group('stripes')['stripe_length_bins'] = [4] * stripes
        r['stripes']['stripes_bin_weights'] = np.full((stripes, 4), np.nan)
        coo = r.create_group('treap_coo')
        coo.attrs.update(dense_submatrix_size=4, stripes_count=stripes, bins_count=stripes * 4, hdf5_max_chunk_size=8192)
    return path


def read_matrix(path, stripes=2):
    matrix = np.zeros((stripes * 4, stripes * 4), dtype=np.int64)
    with h5py.File(path, 'r') as f:
        root = f['resolutions/2/treap_coo']
        for a in range(stripes):
            for b in range(a, stripes):
                block = OverlayWriter._read_block(root, a * stripes + b, 4)
                for r, c in zip(*np.nonzero(block)):
                    matrix[a * 4 + r, b * 4 + c] = block[r, c]
                    matrix[b * 4 + c, a * 4 + r] = block[r, c]
    return matrix / SCALE


def test_custom_resolution_preserves_stored_atus_and_builds_independent_stripes(tmp_path):
    source = template(tmp_path / 'primary.hdf5')
    with h5py.File(source, 'r+') as handle:
        handle['contig_info/contig_length_bp'][:] = [257, 9]
    output = tmp_path / 'overlay.hdf5'
    with OverlayWriter(source, output, [1, 2, 50], {}) as writer:
        writer.record_coverage(1, [[1, 0]], [[1, 1]], {'snapshot': 'test'})
        writer.patch(1, [[1, 0]], [[1, 1]], [[92]])
    with h5py.File(source) as original, h5py.File(output) as overlay:
        assert set(overlay['resolutions']) == {'1', '2', '50'}
        np.testing.assert_array_equal(overlay['resolutions/2/atl/basis_atu'], original['resolutions/2/atl/basis_atu'])
        fine = overlay['resolutions/1']
        np.testing.assert_array_equal(fine['stripes/stripe_length_bins'], [256, 10])
        np.testing.assert_array_equal(fine['atl/basis_atu'], [[0, 0, 256, 1], [1, 0, 1, 1], [1, 1, 10, 1]])
        np.testing.assert_array_equal(fine['contigs/atl'], [[0, 0], [0, 1], [1, 2]])
        np.testing.assert_array_equal(overlay['resolutions/50/contigs/contig_length_bins'], [6, 1])
        assert OverlayWriter._read_block(fine['treap_coo'], 3, 256)[0, 1] == 92 * SCALE


def sparse_contig_template(source, hidden_at_finest):
    lengths = [5001, 503, 12001]
    with h5py.File(source, 'w') as file:
        info = file.create_group('contig_info')
        info['contig_name'] = np.array(['A', 'unplaced', 'B'], dtype=h5py.string_dtype())
        info['contig_length_bp'] = lengths
        for bp in ((5000, 25000) if hidden_at_finest else (1000, 5000, 25000)):
            native = file.create_group(f'resolutions/{bp}')
            left, _, right = [(n + bp - 1) // bp for n in lengths]
            hidden = bp != 1000
            width = 4 if hidden else 16
            contigs = native.create_group('contigs')
            contigs['contig_length_bins'] = [left, 0 if hidden else 1, right]
            contigs['contig_hide_type'] = [1, 0 if hidden else 1, 1]
            contigs['atl'] = [[0, 0], [2, 1]] if hidden else [[0, 0], [1, 2], [2, 1]]
            basis = [[0, 0, left, 1], [1, 0, right, 1]]
            if not hidden:
                basis.append([0, left, left + 1, 1])
            native.create_group('atl')['basis_atu'] = basis
            stripes = native.create_group('stripes')
            stripes['stripe_length_bins'] = [left + int(not hidden), right]
            stripes['stripes_bin_weights'] = np.ones((2, width))
            coo = native.create_group('treap_coo')
            coo.attrs.update(dense_submatrix_size=width, stripes_count=2, bins_count=left + right + int(not hidden),
                             hdf5_max_chunk_size=8192)
    return lengths


@pytest.mark.parametrize('fine_bp', [50, 250])
@pytest.mark.parametrize('hidden_only', [False, True])
def test_overviews_omit_contigs_without_native_bins(tmp_path, fine_bp, hidden_only):
    source = tmp_path / 'primary.hdf5'
    lengths = sparse_contig_template(source, hidden_at_finest=False)

    first_hidden = (lengths[0] + fine_bp - 1) // fine_bp
    first_right = first_hidden + (lengths[1] + fine_bp - 1) // fine_bp
    hidden_axis = [[0, first_hidden]]
    axis = hidden_axis if hidden_only else [[0, 0], *hidden_axis, [0, first_right]]
    values = [[77]] if hidden_only else [[95, 77, 25], [77, 99, 80], [25, 80, 91]]
    output = tmp_path / 'overlay.hdf5'
    with OverlayWriter(source, output, [fine_bp], {}, overviews=[5000, 12000]) as writer:
        writer.record_coverage(fine_bp, axis, axis, {})
        writer.patch(fine_bp, axis, axis, values)

    with h5py.File(output) as file:
        update = next(iter(file['sequence_analysis/updates'].values()))
        for name in ('row_bins', 'column_bins'):
            np.testing.assert_array_equal(update[str(fine_bp)][name], axis)
            if hidden_only:
                assert update['5000'][name].shape == (0, 2)
            else:
                np.testing.assert_array_equal(update['5000'][name], [[0, 0], [1, 0]])
            np.testing.assert_array_equal(update['12000'][name], [[0, 1]] if hidden_only else [[0, 0], [0, 1], [0, 2]])

        coarse = file['resolutions/5000/treap_coo']
        if hidden_only:
            assert not coarse['block_length'][:].any()
        else:
            for block, score in ((0, 95), (1, 25), (3, 91)):
                expected = np.zeros((4, 4), dtype=np.int64)
                expected[0, 0] = score * SCALE
                np.testing.assert_array_equal(OverlayWriter._read_block(coarse, block, 4), expected)
        custom = file['resolutions/12000/treap_coo']
        assert OverlayWriter._read_block(custom, 0, 256)[1, 1] == (77 if hidden_only else 99) * SCALE


@pytest.mark.parametrize('fine_bp', [50, 250])
def test_synthetic_overlay_reuses_finest_native_visibility(tmp_path, fine_bp):
    source = tmp_path / 'primary.hdf5'
    lengths = sparse_contig_template(source, hidden_at_finest=True)
    output = tmp_path / 'overlay.hdf5'
    right = (lengths[0] + fine_bp - 1) // fine_bp
    axis = [[0, 0], [0, right]]
    with OverlayWriter(source, output, [fine_bp], {}, overviews=[5000, 12000]) as writer:
        writer.record_coverage(fine_bp, axis, axis, {})
        writer.patch(fine_bp, axis, axis, [[95, 25], [25, 91]])
    with h5py.File(output) as file:
        for bp in (fine_bp, 12000):
            contigs = file[f'resolutions/{bp}/contigs']
            np.testing.assert_array_equal(contigs['contig_hide_type'], [1, 0, 1])
            assert contigs['contig_length_bins'][1] == 0
            assert 1 not in contigs['atl'][:, 0]
        coarse = file['resolutions/5000/treap_coo']
        assert OverlayWriter._read_block(coarse, 1, 4)[0, 0] == 25 * SCALE
        update = next(iter(file['sequence_analysis/updates'].values()))
        np.testing.assert_array_equal(update['12000']['row_bins'], [[0, 0], [0, 1]])


def test_different_run_levels_union_and_preserve_another_regions_overview(tmp_path):
    source = template(tmp_path / 'primary.hdf5')
    first, second, third = (tmp_path / name for name in ('first.hdf5', 'second.hdf5', 'third.hdf5'))
    with OverlayWriter(source, first, [1], {'k': 21}, overviews=[5], job_id='first') as writer:
        writer.record_coverage(1, [[0, 0]], [[0, 0]], {})
        writer.patch(1, [[0, 0]], [[0, 0]], [[95]])
    with OverlayWriter(source, second, [3], {'k': 21}, previous=first, overviews=[5], job_id='second') as writer:
        # At 3 bp, the second contig starts at source bin 3.
        writer.record_coverage(3, [[0, 3]], [[0, 3]], {})
        writer.patch(3, [[0, 3]], [[0, 3]], [[90]])
    with h5py.File(second) as file:
        assert file.attrs['template_name'] == source.name
        assert set(file['resolutions']) == {'1', '3', '5'}
        np.testing.assert_array_equal(file['sequence_analysis'].attrs['resolutions'], [1, 3, 5])
        first_update, second_update = sorted(file['sequence_analysis/updates'].values(), key=lambda update: update.attrs['ordinal'])
        assert set(first_update) == {'1', '5'}
        assert set(second_update) == {'3', '5'}
        np.testing.assert_array_equal(second_update.attrs['analysis_levels'], [3])
        np.testing.assert_array_equal(second_update.attrs['overview_levels'], [5])
        overview = OverlayWriter._read_block(file['resolutions/5/treap_coo'], 0, 256)
        assert overview[0, 0] == 95 * SCALE
        assert overview[2, 2] == 90 * SCALE
    with OverlayWriter(source, third, [3], {'k': 21}, previous=second, overviews=[5]) as writer:
        writer.record_coverage(3, [[0, 3]], [[0, 3]], {})
        writer.patch(3, [[0, 3]], [[0, 3]], [[0]])
    with h5py.File(third) as file:
        overview = OverlayWriter._read_block(file['resolutions/5/treap_coo'], 0, 256)
        assert overview[0, 0] == 95 * SCALE
        assert overview[2, 2] == 0


def test_overview_replaces_touched_cell_with_new_run_even_when_fine_cells_differ(tmp_path):
    source = template(tmp_path / 'primary.hdf5')
    first, second = tmp_path / 'first.hdf5', tmp_path / 'second.hdf5'
    with OverlayWriter(source, first, [1], {'k': 21}, overviews=[5]) as writer:
        writer.record_coverage(1, [[0, 0]], [[0, 0]], {})
        writer.patch(1, [[0, 0]], [[0, 0]], [[95]])
    with OverlayWriter(source, second, [1], {'k': 21}, overviews=[5], previous=first) as writer:
        writer.record_coverage(1, [[0, 1]], [[0, 1]], {})
        writer.patch(1, [[0, 1]], [[0, 1]], [[0]])
    with h5py.File(second) as file:
        assert OverlayWriter._read_block(file['resolutions/1/treap_coo'], 0, 256)[0, 0] == 95 * SCALE
        assert OverlayWriter._read_block(file['resolutions/5/treap_coo'], 0, 256)[0, 0] == 0


def test_accumulated_rectangles_replace_even_zero_and_preserve_previous(tmp_path):
    source = template(tmp_path / 'primary.hdf5')
    first, second = tmp_path / 'one.hdf5', tmp_path / 'two.hdf5'
    rows, cols = np.array([[1, 2], [0, 1]]), np.array([[1, 0], [0, 2], [0, 3]])
    scores = np.array([[99.81234, 0, 90], [88, 91, 92]])
    with OverlayWriter(source, first, [2], {'k': 21}) as out:
        out.record_coverage(2, rows, cols, {'snapshot': 'one'})
        out.patch(2, rows, cols, scores)
    before = hashlib.sha256(first.read_bytes()).hexdigest()
    expected = np.zeros((8, 8))
    for i, (rs, rb) in enumerate(rows):
        for j, (cs, cb) in enumerate(cols):
            expected[rs * 4 + rb, cs * 4 + cb] = expected[cs * 4 + cb, rs * 4 + rb] = round(scores[i, j], 4)
    np.testing.assert_array_equal(read_matrix(first), expected)
    with OverlayWriter(source, second, [2], {'k': 21}, previous=first) as out:
        out.record_coverage(2, rows[:1], cols[2:], {'snapshot': 'two'})
        out.patch(2, rows[:1], cols[2:], [[0]])
    expected[6, 3] = expected[3, 6] = 0
    np.testing.assert_array_equal(read_matrix(second), expected)
    assert hashlib.sha256(first.read_bytes()).hexdigest() == before
    with h5py.File(second) as f:
        assert len(f['sequence_analysis/updates']) == 2
        assert f['sequence_analysis'].attrs['complete']
        assert np.all(f['resolutions/2/stripes/stripes_bin_weights'][:] == 1)


def test_reject_incompatible_overwrite_and_invalid_cells(tmp_path):
    source = template(tmp_path / 'primary.hdf5')
    first, second = tmp_path / 'one.hdf5', tmp_path / 'two.hdf5'
    with OverlayWriter(source, first, [2], {'k': 21}) as out:
        with pytest.raises(ValueError, match='symmetric'):
            out.patch(2, [[0, 0], [0, 1]], [[0, 0], [0, 1]], [[100, 10], [20, 100]])
        for scores in ([[np.nan]], [[-1]], [[101]]):
            with pytest.raises(ValueError):
                out.patch(2, [[0, 0]], [[0, 1]], scores)
        with pytest.raises(ValueError):
            out.patch(2, [[0, 8]], [[0, 1]], [[3]])
    with pytest.raises(ValueError, match='differ'):
        OverlayWriter(source, second, [2], {'k': 31}, previous=first)
    assert not second.exists()
    with pytest.raises(FileExistsError):
        OverlayWriter(source, first, [2], {'k': 21})


def test_sparse_empty_index_and_failure_keeps_old_overlay(tmp_path):
    source = template(tmp_path / 'primary.hdf5', 2000)
    first, broken = tmp_path / 'one.hdf5', tmp_path / 'broken.hdf5'
    with OverlayWriter(source, first, [2], {}) as out:
        out.patch(2, [[1999, 3]], [[0, 1]], [[90]])
    with h5py.File(first) as f:
        assert f['resolutions/2/treap_coo/block_offset'].id.get_storage_size() < 100_000
    assert first.stat().st_size < 1_000_000
    with pytest.raises(RuntimeError):
        with OverlayWriter(source, broken, [2], {}, previous=first):
            raise RuntimeError('cancelled')
    with h5py.File(first) as old, h5py.File(broken) as failed:
        assert old['sequence_analysis'].attrs['complete']
        assert not failed['sequence_analysis'].attrs['complete']


def _expected(rows, cols, scores, base=None):
    matrix = np.zeros((8, 8)) if base is None else base.copy()
    for i, (rs, rb) in enumerate(rows):
        for j, (cs, cb) in enumerate(cols):
            matrix[rs * 4 + rb, cs * 4 + cb] = matrix[cs * 4 + cb, rs * 4 + rb] = round(scores[i, j], 4)
    return matrix


def test_repeating_an_identical_update_never_adds_values(tmp_path):
    source = template(tmp_path / 'primary.hdf5')
    rows, cols = np.array([[0, 0], [0, 1], [1, 2]]), np.array([[0, 2], [1, 0], [1, 3]])
    scores = np.array([[10, 20, 30], [40, 50, 60], [70, 80, 90]], dtype=float)
    previous = None
    for round_number in range(4):
        target = tmp_path / f'round{round_number}.hdf5'
        with OverlayWriter(source, target, [2], {'k': 21}, previous=previous) as out:
            out.record_coverage(2, rows, cols, {'snapshot': str(round_number)})
            out.patch(2, rows, cols, scores)
        previous = target
        # Every repetition gives the same matrix as the first: replaced, never summed.
        np.testing.assert_array_equal(read_matrix(target), _expected(rows, cols, scores))
    # Identity percentages are stored as given. Nothing is clamped to 1 or to a presence flag.
    assert read_matrix(previous).max() == 90


def test_overlapping_regions_take_the_latest_value_and_keep_the_rest(tmp_path):
    source = template(tmp_path / 'primary.hdf5')
    rows = np.array([[0, 0], [0, 1], [1, 0]])
    cols = np.array([[0, 2], [1, 1], [1, 2]])
    first_scores = np.array([[11, 12, 13], [21, 22, 23], [31, 32, 33]], dtype=float)
    first, second, third = (tmp_path / name for name in ('a.hdf5', 'b.hdf5', 'c.hdf5'))
    with OverlayWriter(source, first, [2], {'k': 21}) as out:
        out.record_coverage(2, rows, cols, {'snapshot': 'a'})
        out.patch(2, rows, cols, first_scores)
    expected = _expected(rows, cols, first_scores)
    # A second computation covers the middle row and the last two columns with different values.
    r2, c2 = rows[1:2], cols[1:]
    s2 = np.array([[5, 6]], dtype=float)
    with OverlayWriter(source, second, [2], {'k': 21}, previous=first) as out:
        out.record_coverage(2, r2, c2, {'snapshot': 'b'})
        out.patch(2, r2, c2, s2)
    expected = _expected(r2, c2, s2, expected)
    np.testing.assert_array_equal(read_matrix(second), expected)
    # Cells outside the second region keep their first value, and the overlap shows 5 and 6, not 27 and 29.
    assert expected[0, 6] == 13 and expected[1, 5] == 5 and expected[1, 6] == 6
    # Computing the same overlap again is idempotent.
    with OverlayWriter(source, third, [2], {'k': 21}, previous=second) as out:
        out.record_coverage(2, r2, c2, {'snapshot': 'c'})
        out.patch(2, r2, c2, s2)
    np.testing.assert_array_equal(read_matrix(third), expected)


def test_alignment_sample_counts_are_replaced_not_accumulated_and_retries_are_safe(tmp_path):
    source = template(tmp_path / 'primary.hdf5')
    rows, cols = np.array([[0, 0], [1, 1]]), np.array([[0, 3], [1, 2]])
    counts = np.array([[3, 7], [1, 4]], dtype=float)
    previous = None
    for number in range(3):
        target = tmp_path / f'counts{number}.hdf5'
        with OverlayWriter(source, target, [2], {'k': 21}, previous=previous,
                           unit='alignment_sample_count', scale=1) as out:
            out.record_coverage(2, rows, cols, {'snapshot': str(number)})
            out.patch(2, rows, cols, counts)
        previous = target
    # read_matrix divides by the identity scale; these overlays store raw counts (scale 1).
    final = np.rint(read_matrix(previous) * SCALE)
    expected = np.zeros((8, 8))
    for i, (rs, rb) in enumerate(rows):
        for j, (cs, cb) in enumerate(cols):
            expected[rs * 4 + rb, cs * 4 + cb] = expected[cs * 4 + cb, rs * 4 + rb] = counts[i, j]
    np.testing.assert_array_equal(final, expected)
    # Counts that are not whole numbers and negative values are rejected, not rounded or clipped.
    with OverlayWriter(source, tmp_path / 'bad.hdf5', [2], {'k': 21}, unit='alignment_sample_count', scale=1) as out:
        with pytest.raises(ValueError):
            out.patch(2, rows, cols, np.array([[1.5, 2], [3, 4]]))
        with pytest.raises(ValueError):
            out.patch(2, rows, cols, np.array([[-1, 2], [3, 4]]))


@pytest.mark.parametrize('presence', [False, True])
def test_overview_nondivisible_reversed_partial_extension(tmp_path, presence):
    source = template(tmp_path/'template')
    with h5py.File(source, 'r+') as f:
        f['resolutions/2/contigs/atl'] = [[0, 0], [1, 1]]
    previous = None
    expected_block = np.zeros((3, 3))
    for step, (rows, cols, values) in enumerate([
        ([0, 1, 2], [0, 1, 2], [[50, 70, 0], [70, 95, 80], [0, 80, 20]]),
        ([1], [0, 1], [[0, 40]]),
        ([0, 1, 2], [0, 1, 2], np.zeros((3, 3))),
    ]):
        path = tmp_path/f'version-{step}'
        # Native ATUs run backwards. The 3 bp overview uses forward synthetic ATUs.
        axis = lambda indices: [[0, 3-i] for i in indices]
        with OverlayWriter(source, path, [2], {}, previous=previous, overviews=[3],
                           unit='alignment_sample_count' if presence else 'identity_percent',
                           scale=1 if presence else SCALE) as w:
            w.record_coverage(2, axis(rows), axis(cols), {})
            w.patch(2, axis(rows), axis(cols), values)
        run = np.zeros((8, 8))
        covered = np.zeros((8, 8), dtype=bool)
        for a, row in enumerate(rows):
            for b, col in enumerate(cols):
                run[row*2:row*2+2, col*2:col*2+2] = values[a][b]
                run[col*2:col*2+2, row*2:row*2+2] = values[a][b]
                covered[row*2:row*2+2, col*2:col*2+2] = True
                covered[col*2:col*2+2, row*2:row*2+2] = True
        with h5py.File(path) as f:
            group = f['resolutions/3']
            assert group.attrs['source_resolution'] == 2
            block = OverlayWriter._read_block(group['treap_coo'], 0, 256)
            for r in range(3):
                for c in range(r, 3):
                    window = (slice(3*r, 3*r+3), slice(3*c, 3*c+3))
                    if covered[window].any():
                        bases = run[window]
                        positive = bases[bases > 0]
                        expected_block[r,c] = (bool(len(positive)) if presence else
                                               round(positive.mean()*SCALE) if len(positive) else 0)
                    assert block[r,c] == expected_block[r,c]
            assert all('3' in update for update in f['sequence_analysis/updates'].values())
        previous = path


@pytest.mark.parametrize('external', [True, False])
def test_legacy_cache_keeps_original_bytes_and_direct_values(tmp_path, external):
    from overview import cache_existing
    source = template(tmp_path / 'template')
    with h5py.File(source, 'r+') as f:
        f['resolutions/2/contigs/atl'] = [[0, 0], [1, 1]]
    legacy = tmp_path / 'legacy'
    with OverlayWriter(source, legacy, [2], {}, scale=1) as writer:
        writer.record_coverage(2, [[0, 3]], [[0, 1]], {})
        writer.patch(2, [[0, 3]], [[0, 1]], [[9]])
    if external:
        with h5py.File(legacy, 'r+') as f:
            del f['sequence_analysis']
    digest = hashlib.sha256(legacy.read_bytes()).digest()
    output = tmp_path / 'cached'
    cache_existing(dict(source=legacy, template=source, output=output, directLevels=[2],
                        overviewLevels=[3], unit='counts' if external else 'identity_percent'))
    assert hashlib.sha256(legacy.read_bytes()).digest() == digest
    np.testing.assert_array_equal(read_matrix(output), read_matrix(legacy))
    with h5py.File(output) as f:
        root = f['resolutions/3/treap_coo']
        offset = int(root['block_offset'][0])
        # Source intervals [0,2) and [4,6) land wholly in coarse bins 0 and 1.
        assert int(root['block_length'][0]) == 1
        assert (root['block_rows'][offset],root['block_cols'][offset],root['block_vals'][offset]) == (0,1,9)
        if external:
            assert 'sequence_analysis' not in f
        else:
            assert all('3' in update for update in f['sequence_analysis/updates'].values())
