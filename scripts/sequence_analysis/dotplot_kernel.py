"""minimap2-compatible selected-rectangle dotplots on frozen source-bin axes.

Alignment samples retain the existing HiCT PAF interpolation convention. A
disk-backed accumulator bounds RAM, and patching replaces zeros as well as hits.
This is an alignment dotplot, not a nucleotide-identity estimate.
"""
import hashlib
import json
from pathlib import Path
import sqlite3
import subprocess
import threading
import numpy as np
from moddotplot_kernel import PreparedFasta
from overlay_store import OverlayWriter


def write_regions(source, path, ranges, axis):
    records = {}
    with open(path, 'xb') as out:
        for index, (start, end) in enumerate(ranges, 1):
            name = axis if len(ranges) == 1 else f'{axis}-{index}'
            records[name] = (start, end - start)
            out.write(('>' + name + '\n').encode())
            for left in range(start, end, 80 * 8192):
                sequence = source.read(left, min(end, left + 80 * 8192))
                out.write(b''.join(sequence[i:i+80] + b'\n' for i in range(0, len(sequence), 80)))
    return records


def sample_self_match(rows, columns, start, end, interval, emit):
    """Keep exact self-match samples fixed within each owned source bin."""
    ri = np.flatnonzero((rows[:, 2] < end) & (rows[:, 3] > start))
    ci = np.searchsorted(columns[:, 2], rows[ri, 2], side='left')
    valid = ci < len(columns)
    ri, ci = ri[valid], ci[valid]
    same_bin = np.all(rows[ri, :3] == columns[ci, :3], axis=1)
    ri, ci = ri[same_bin], ci[same_bin]
    # A centred within-bin grid has the same number of samples when the
    # aligner emits the diagonal as one record or several clipped records.
    anchor = rows[ri, 2] + interval // 2
    first = np.maximum(start, rows[ri, 2]) - anchor
    last = np.minimum(end, np.minimum(rows[ri, 3], columns[ci, 3])) - anchor
    counts = np.maximum(0, -((-last) // interval) + (-first // interval))
    nonzero = counts > 0
    emit(ri[nonzero], ci[nonzero], counts[nonzero])


def sample_paf(path, rows, columns, row_records, col_records, step_bp, min_length, emit):
    """Emit canonical physical-bin pairs; reject points in unowned bin gaps."""
    if step_bp < 1 or min_length < 1:
        raise ValueError('Sample interval and minimum alignment length must be positive')
    with open(path, encoding="utf-8") as stream:
        for line in stream:
            fields = line.rstrip().split('\t')
            if len(fields) < 12:
                raise ValueError('Malformed PAF record')
            qlen, qs, qe, tlen, ts, te, length = map(int, (fields[1], fields[2], fields[3], fields[6], fields[7], fields[8], fields[10]))
            query, target = row_records.get(fields[0]), col_records.get(fields[5])
            if (query is None or target is None or qlen != query[1] or tlen != target[1]
                    or fields[4] not in ('+', '-') or not (0 <= qs < qe <= qlen and 0 <= ts < te <= tlen)):
                raise ValueError('PAF coordinates do not match prepared axes')
            if length < min_length:
                continue
            if fields[4] == '+' and (query[0] + qs, query[0] + qe) == (target[0] + ts, target[0] + te):
                sample_self_match(rows, columns, query[0] + qs, query[0] + qe, step_bp, emit)
                continue
            steps = max(1, length // step_bp)
            for start in range(0, steps + 1, 8192):
                fraction = np.arange(start, min(steps + 1, start + 8192), dtype=np.float64) / steps
                q = qs + np.floor(fraction * (qe - qs - 1) + 0.5).astype(np.int64) + query[0]
                t = np.floor(fraction * (te - ts - 1) + 0.5).astype(np.int64)
                t = (ts + t if fields[4] == '+' else te - 1 - t) + target[0]
                ri = np.searchsorted(rows[:, 2], q, side='right') - 1
                ci = np.searchsorted(columns[:, 2], t, side='right') - 1
                valid = (ri >= 0) & (ci >= 0)
                valid &= (q < rows[np.maximum(ri, 0), 3]) & (t < columns[np.maximum(ci, 0), 3])
                emit(ri[valid], ci[valid])


def run(plan, log=print):
    options = plan['settings']
    for key in ('k', 'window', 'chainScore', 'sampleBp', 'minAlignmentLength', 'threads'):
        if type(options[key]) is not int or options[key] <= 0:
            raise ValueError('Invalid alignment setting: ' + key)
    if options['k'] > 28 or options['threads'] > 256:
        raise ValueError('Aligner k must be <=28 and threads <=256')
    root = Path(plan['output']).parent
    def axis_ranges(axis, field):
        if field in plan:
            return plan[field]
        start = min(w[2] for level in plan['levels'] for w in level[axis])
        end = max(w[3] for level in plan['levels'] for w in level[axis])
        return [(start, end)]

    source = PreparedFasta(plan)
    try:
        row_records = write_regions(source, root / 'rows.fasta', axis_ranges('rows', 'rowSequences'), 'rows')
        col_records = write_regions(source, root / 'columns.fasta', axis_ranges('columns', 'columnSequences'), 'columns')
    finally:
        source.close()
    with open(plan['aligner'], 'rb') as stream:
        aligner_sha = hashlib.file_digest(stream, 'sha256').hexdigest()
    settings = dict(kind='alignment-dotplot',
                    parameters={key: value for key, value in options.items() if key != 'threads'}, alignerSha256=aligner_sha,
                    sourceFasta=plan['sourceFastaIdentity'], sampling='paf-source-bin-self-matches-v2', gapPolicy=plan.get('gapPolicy', 'legacy-gap-free'))
    threads = plan.get('execution', {}).get('threads', options.get('threads', 1))
    command = [plan['aligner'], '-t', str(threads), '-k', str(options['k']), '-w', str(options['window']),
               '-m', str(options['chainScore']), '-P', '--no-long-join', str(root / 'columns.fasta'), str(root / 'rows.fasta')]
    log('Aligning selected sequence axes with ' + str(plan['aligner']))
    with open(root / 'alignment.paf', 'xb') as paf:
        process = subprocess.Popen(command, stdout=paf, stderr=subprocess.PIPE, text=True)
        try:
            for line in process.stderr:
                log(line.rstrip())
            if process.wait() != 0:
                raise RuntimeError('Alignment failed; see job log')
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
    with OverlayWriter(plan['template'], plan['output'], [x['resolution'] for x in plan['levels']], settings,
                       overviews=plan.get('overviewLevels', ()), previous=plan.get('previous'),
                       unit='alignment_sample_count', scale=1,
                       template_name=plan.get('templateName'), job_id=plan.get('jobId')) as writer:
        for level in plan['levels']:
            resolution = level['resolution']
            rows, cols = np.asarray(level['rows'], dtype=np.int64), np.asarray(level['columns'], dtype=np.int64)
            width = int(writer.handle[f'resolutions/{resolution}/treap_coo'].attrs['dense_submatrix_size'])
            rkeys, ckeys = rows[:, 0] * width + rows[:, 1], cols[:, 0] * width + cols[:, 1]
            db = sqlite3.connect(root / f'samples-{resolution}.sqlite')
            try:
                db.execute('CREATE TABLE samples(a INTEGER, b INTEGER, n INTEGER, PRIMARY KEY(a,b)) WITHOUT ROWID')
                db.execute('PRAGMA cache_size=-8192')
                def accept(ri, ci, counts=None):
                    a, b = rkeys[ri], ckeys[ci]
                    keys = np.column_stack((np.minimum(a, b), np.maximum(a, b)))
                    if counts is None:
                        keys, counts = np.unique(keys, axis=0, return_counts=True)
                    db.executemany('INSERT INTO samples VALUES (?,?,?) ON CONFLICT(a,b) DO UPDATE SET n=n+excluded.n',
                                   [(int(a), int(b), int(n)) for (a,b),n in zip(keys,counts)])
                sample_paf(root / 'alignment.paf', rows, cols, row_records, col_records,
                           options['sampleBp'], options['minAlignmentLength'], accept)
                db.commit()
                writer.record_coverage(resolution, rows[:, :2], cols[:, :2], dict(snapshot=plan['snapshot'],
                    sourceFragments=plan['sourceFragments'], alignerSha256=aligner_sha, inputSha256=plan['inputSha256']))
                for a in range(0, len(rows), 128):
                    rk = rkeys[a:a+128]
                    for b in range(0, len(cols), 128):
                        ck = ckeys[b:b+128]
                        ri, ci = ','.join('?' for _ in rk), ','.join('?' for _ in ck)
                        values = {(int(x),int(y)): n for x,y,n in db.execute(
                            f'SELECT a,b,n FROM samples WHERE (a IN ({ri}) AND b IN ({ci})) OR (a IN ({ci}) AND b IN ({ri}))',
                            list(map(int,rk))+list(map(int,ck))+list(map(int,ck))+list(map(int,rk)))}
                        block = [[values.get((min(x,y),max(x,y)),0) for y in ck] for x in rk]
                        writer.patch(resolution, rows[a:a+len(rk), :2], cols[b:b+len(ck), :2], block)
                    log(f'Wrote {min(a+128,len(rows))}/{len(rows)} rows at {resolution} bp')
            finally:
                db.close()
