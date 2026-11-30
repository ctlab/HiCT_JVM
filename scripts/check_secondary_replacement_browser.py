#!/usr/bin/env python3
"""Exercise deprecated secondary API replacement against a joined, edited browser session."""
from sequence_browser_harness import configure_test_api
import argparse
import json
from pathlib import Path
from playwright.sync_api import sync_playwright


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ('url', 'api', 'output'):
        parser.add_argument('--' + arg, required=True)
    parser.add_argument('--secondary-drives-assembly', action='store_true')
    args = parser.parse_args()
    output = Path(args.output)
    output.mkdir(parents=True, exist_ok=True)
    result = {'setup': 'benchmark primary, deprecated secondary API and reversal, UI session join',
              'checks': [], 'pageErrors': [], 'unexpectedHttpErrors': []}
    with sync_playwright() as pw:
        browser = pw.chromium.launch(headless=True)
        context = browser.new_context(viewport={'width': 1440, 'height': 1000})
        context.add_init_script('window.__HICT_BENCHMARK_ENABLED__=true')
        configure_test_api(context, args.api)
        page = context.new_page()
        page.set_default_timeout(15000)
        page.on('pageerror', lambda error: result['pageErrors'].append(str(error)))
        page.on('response', lambda response: result['unexpectedHttpErrors'].append(
            {'url': response.url, 'status': response.status})
            if response.status >= 400 and not response.url.endswith(('/secondary/open', '/update/status')) else None)

        def post(path, data=None):
            response = context.request.post(args.api + path, data=data or {})
            assert response.ok, response.text()
            return response.json()

        def snapshot():
            pixels = page.evaluate("""async()=>{
                const api=window.__hictBenchmark.manager().networkManager.requestManager;
                const query=source=>api.queryMatrixFloat32({bpResolution:4,startRowPx:0,startColPx:0,
                    endRowPx:5,endColPx:5,source,signalMode:'RAW_COUNTS'});
                return {primary:Array.from((await query('PRIMARY')).values),secondary:Array.from((await query('SECONDARY')).values)};
            }""")
            contigs = page.evaluate('''()=>window.__hictBenchmark.manager().contigDimensionHolder.contigDescriptors
                .map(c=>({id:c.contigId,name:c.contigName,direction:c.direction}))''')
            return {'status': post('/secondary/status'), 'history': post('/assembly/history'),
                    'pixels': pixels, 'clientContigs': contigs}

        def choose(filename, allow_mismatch=False):
            return context.request.post(args.api + '/secondary/open', data={
                'filename': filename, 'allowMismatch': allow_mismatch,
            })

        def rejoin():
            page.reload()
            page.get_by_role('link', name='File', exact=True).click()
            page.get_by_role('link', name='Join running session', exact=True).click()
            page.get_by_role('dialog', name='Join running session', exact=True).get_by_role(
                'button', name='Connect', exact=True
            ).click()
            page.get_by_text('Attached to session tiny-primary.hict.hdf5', exact=True).wait_for(state='visible')

        try:
            page.goto(args.url)
            page.wait_for_function('window.__hictBenchmark')
            page.evaluate("api=>window.__hictBenchmark.open('tiny-primary.hict.hdf5',api)", args.api)
            post('/secondary/open', {'filename': 'old-secondary.hict.hdf5'})
            post('/reverse_selection_range', {'startBP': 0, 'endBP': 17})
            rejoin()
            before = snapshot()
            expected = list(reversed([1,3,0,0,0,3,0,7,0,0,0,7,0,0,0,0,0,0,0,0,0,0,0,0,11]))
            assert before['pixels'] == {'primary': expected, 'secondary': expected}
            if args.secondary_drives_assembly:
                post('/secondary/set_assembly_source', {'assemblySource': 'SECONDARY'})
                rejoin()
                page.wait_for_function("()=>window.__hictBenchmark.manager().contigDimensionHolder.contigDescriptors[0].direction===0")
                before = snapshot()
            failed = choose('broken.hict.hdf5')
            assert failed.status >= 400, failed.text()
            assert snapshot() == before
            result['checks'].append('invalid secondary retains both exact edited matrices and journal')
            pending = choose('tiny-unrelated.hict.hdf5')
            assert pending.ok and pending.json()['requiresConfirmation']
            assert snapshot() == before
            result['checks'].append('unconfirmed mismatch leaves both sources unchanged')
            accepted = choose('candidate.hict.hdf5')
            assert accepted.ok and not accepted.json()['requiresConfirmation']
            rejoin()
            after = snapshot()
            assert after['status']['filename'] == 'candidate.hict.hdf5'
            if args.secondary_drives_assembly:
                forward = list(reversed(expected))
                assert after['pixels'] == {'primary': forward, 'secondary': forward}
                page.wait_for_function("()=>window.__hictBenchmark.manager().contigDimensionHolder.contigDescriptors[0].direction===1")
                after = snapshot()
                assert before['clientContigs'][0]['direction'] == 0
                assert after['clientContigs'][0]['direction'] == 1
                result['checks'].append('secondary-driven replacement refreshes client strand and both exact matrices')
            else:
                assert after['pixels'] == before['pixels']
                assert after['clientContigs'] == before['clientContigs']
                result['checks'].append('accepted candidate follows reversed primary assembly with exact pixels')
            page.screenshot(path=str(output / 'replacement.png'))
            result['before'], result['after'] = before, after
            pending = choose('tiny-unrelated.hict.hdf5')
            assert pending.ok and pending.json()['requiresConfirmation']
            confirmed = choose('tiny-unrelated.hict.hdf5', allow_mismatch=True)
            assert confirmed.ok, confirmed.text()
            rejoin()
            assembly = confirmed.json()['assemblyInfo']['contigDescriptors']
            expected_contigs = [{'id': c['contigId'], 'name': c['contigName'], 'direction': c['contigDirection']} for c in assembly]
            client_contigs = page.evaluate('''()=>window.__hictBenchmark.manager().contigDimensionHolder.contigDescriptors
                .map(c=>({id:c.contigId,name:c.contigName,direction:c.direction}))''')
            assert client_contigs == expected_contigs
            assert post('/secondary/status')['filename'] == 'tiny-unrelated.hict.hdf5'
            result['checks'].append('confirmed mismatched replacement applies the returned assembly to the client')
            for source in ('PRIMARY', 'SECONDARY'):
                switched = post('/secondary/set_assembly_source', {'assemblySource': source})
                assert set(switched['assemblyInfo']['contigDescriptors'][0]['contigLengthBins']) == {'4', '10'}
            rejoin()
            page.wait_for_function('''()=>window.__hictBenchmark.manager().contigDimensionHolder.contigDescriptors[0]
                .contigLengthBins.has(4)''')
            page.screenshot(path=str(output / 'mismatched-replacement.png'))
            result['checks'].append('assembly-source switching keeps the primary coordinate grid for disjoint pyramids')
            assert not result['pageErrors'], result['pageErrors']
            assert not result['unexpectedHttpErrors'], result['unexpectedHttpErrors']
        finally:
            (output / 'results.json').write_text(json.dumps(result, indent=2) + '\n')
            browser.close()


if __name__ == '__main__':
    main()
