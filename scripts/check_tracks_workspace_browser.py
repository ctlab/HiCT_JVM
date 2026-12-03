#!/usr/bin/env python3
"""Qualify separated track/source controls, keyboard access and resized canvas pixels."""
import argparse
import functools
import hashlib
import http.server
import json
import math
from pathlib import Path
import shutil
import subprocess
import sys
import threading
import time
from playwright.sync_api import expect,sync_playwright
from sequence_browser_harness import BrowserCheck,HictTestServer, configure_test_api


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    for key in ('jar','webui','data-dir','output'):parser.add_argument('--'+key,required=True)
    parser.add_argument('--hdf-python',default=sys.executable)
    args=parser.parse_args();data,out=Path(args.data_dir).absolute(),Path(args.output).absolute();jar=Path(args.jar).resolve()
    if any(p!=p.resolve() or not p.is_relative_to('/tmp') for p in (data,out)):parser.error('Use fresh nonsymlinked disposable /tmp paths')
    data.mkdir(parents=True,exist_ok=False);out.mkdir(parents=True,exist_ok=False)
    scripts=Path(__file__).resolve().parent
    with (out/'fixture.log').open('w') as log:
        subprocess.run(['java','--class-path',str(jar),str(scripts.parent/'src/test/java/ru/itmo/ctlab/hict/fixtures/ReinforcementHdf5Fixture.java'),str(data)],check=True,stdout=log,stderr=subprocess.STDOUT)
        subprocess.run([args.hdf_python,str(scripts/'prepare_reinforcement_sources.py'),'--data-dir',str(data)],check=True,stdout=log,stderr=subprocess.STDOUT)
    legacy=data/'legacy-unknown.hict.hdf5';shutil.copyfile(data/'tiny-primary.hict.hdf5',legacy)
    subprocess.run([args.hdf_python,'-c',"""import h5py,sys
with h5py.File(sys.argv[1],'r+') as f:
 for key in ['contact_data_state','hict_score_scale','hict_source_metadata_version','hict_source_units']:
  if key in f.attrs:del f.attrs[key]
 for resolution in f['resolutions'].values():
  if 'hict_imported_weights' in resolution.attrs:del resolution.attrs['hict_imported_weights']
""",str(legacy)],check=True)
    import pyBigWig
    fixture = data / 'track-fixtures'
    fixture.mkdir()
    bed = 'tiny\t0\t3\tShort feature\t42\t+\ntiny\t7\t16\tLong feature\t24\t-\n'
    for path in (fixture / 'repeats.bed', data / 'hold.bed', data / 'keyboard-first.bed'):
        path.write_text(bed)
    (data / 'keyboard-other.bed').write_text('unknown\t1\t2\tMissing sequence\n')
    (fixture / 'genes.gff3').write_text('##gff-version 3\ntiny\tfixture\tgene\t1\t6\t.\t+\t.\tID=gene1\n')
    (fixture / 'broken.bw').write_text('not a BigWig')
    (fixture / 'corrupt.vcf.gz').write_text('not a gzip stream')
    (fixture / 'variants.vcf').write_text('##fileformat=VCFv4.3\ntiny\t3\tmarker\tA\tG\t.\tPASS\t.\n')
    (fixture / 'missing.bam').touch()
    with pyBigWig.open(str(fixture / 'signal.bw'), 'w') as bigwig:
        bigwig.addHeader([('tiny', 20)])
        bigwig.addEntries(['tiny'] * 3, [0, 7, 12], ends=[2, 10, 14], values=[2., 4., 6.])
    shutil.copyfile(data/'tiny-weighted.hict.hdf5',data/'workspace-secondary.hict.hdf5')
    hashes={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in data.glob('*.hict.hdf5')}
    class Quiet(http.server.SimpleHTTPRequestHandler):
        def log_message(self,*_):pass
    web=http.server.ThreadingHTTPServer(('127.0.0.1',0),functools.partial(Quiet,directory=str(Path(args.webui).resolve())))
    threading.Thread(target=web.serve_forever,daemon=True).start();url=f'http://127.0.0.1:{web.server_port}/'
    rows=[];geometry=[];coverage_oracle={}
    try:
        with HictTestServer(jar,data,out/'server.log') as api:
            # Existing numeric/feature/background/precompute/error acceptance remains independent.
            with (out/'controls.log').open('w') as log:
                subprocess.run([sys.executable,str(scripts/'check_track_controls_browser.py'),'--url',url,'--api',api.url,'--data-dir',str(data),'--output',str(out/'controls')],check=True,stdout=log,stderr=subprocess.STDOUT)
            with sync_playwright() as pw:
                browser=pw.chromium.launch(headless=True);page=browser.new_page(viewport={'width':1440,'height':1000})
                page.set_default_timeout(30000);page.add_init_script('window.__HICT_BENCHMARK_ENABLED__=true')
                page.add_init_script("window.__workspaceErrors=[];window.addEventListener('error',event=>{if(event instanceof ErrorEvent)window.__workspaceErrors.push(event.message);},true)")
                configure_test_api(page, api.url)
                check=BrowserCheck(page,out);dialog=page.locator('.track-manager-root [role=dialog]').first
                def manager():check.menu('View','1D tracks…');dialog.wait_for()
                def close():dialog.get_by_role('button',name='Close manager',exact=True).click();dialog.wait_for(state='hidden');check.settle()
                def hold_real_list():
                    page.evaluate("""async()=>{const m=window.__hictBenchmark.manager().linearTrackManager,rm=window.__hictBenchmark.manager().networkManager.requestManager;
                        const original=rm.listTracks,snapshot=await original.call(rm),probe={original};window.__heldTrackList=probe;
                        rm.listTracks=()=>{rm.listTracks=original;return new Promise(resolve=>{probe.release=()=>resolve(snapshot);});};
                        probe.pending=m.refreshTrackList(false);
                    }""")
                def release_real_list():
                    page.evaluate("""async()=>{const probe=window.__heldTrackList;if(!probe)return;
                        window.__hictBenchmark.manager().networkManager.requestManager.listTracks=probe.original;
                        probe.release?.();await probe.pending;delete window.__heldTrackList;}""")
                try:
                    page.goto(url);page.evaluate("api=>window.__hictBenchmark.open('tiny-weighted.hict.hdf5',api)",api.url);check.settle();manager()
                    def tabs():
                        expect(dialog.get_by_role('tab')).to_have_count(0)
                        expect(dialog.get_by_role('button',name='Attach',exact=True)).not_to_be_visible()
                        close();check.menu('View','Layers…')
                        expect(page.get_by_role('listbox',name='Layer stack, top layer first',exact=True)).to_be_focused()
                        expect(dialog).to_be_hidden();manager()
                    check.step('separate-track-and-source-managers',tabs)
                    def add_file():
                        page.locator(".track-manager-root .tm").screenshot(path=str(out/"frame-d-empty.png"))
                        picker = check.track_picker()
                        picker.locator('.file-name-cell').get_by_text('track-fixtures', exact=True).click()
                        picker.get_by_role('checkbox', name='Select repeats.bed', exact=True).check()
                        picker.get_by_role('checkbox', name='Select genes.gff3', exact=True).check()
                        picker.get_by_role('checkbox', name='Select signal.bw', exact=True).check()
                        picker.get_by_role('checkbox', name='Select broken.bw', exact=True).wait_for()
                        assert picker.get_by_role('checkbox', name='Select all listed files').evaluate('element => element.indeterminate')
                        expect(picker.get_by_role('checkbox', name='Select broken.bw', exact=True)).to_be_disabled()
                        expect(picker.get_by_role('checkbox', name='Select missing.bam', exact=True)).to_be_disabled()
                        expect(picker.get_by_role('checkbox', name='Select corrupt.vcf.gz', exact=True)).to_be_disabled()
                        picker.locator('.modal-content').screenshot(path=str(out/'frame-b-picker.png'))
                        picker.get_by_role('button', name='Add selected (3)', exact=True).click()
                        for name in ('repeats', 'genes', 'signal'):
                            expect(check.track_row(name)).to_be_visible()
                        assert len(json.loads(api.http('/tracks/list', {}))) == 3
                        check.rename_track('repeats', 'Workspace annotations')
                    check.step('file-add-uses-one-action-for-bed-gff3-bigwig', add_file)

                    def fail_and_cancel():
                        held = []

                        def intercept(route):
                            if route.request.post_data_json['filename'].endswith('hold.bed'):
                                held.append(route)
                            else:
                                route.continue_()

                        page.route('**/tracks/open', intercept)
                        try:
                            picker = check.track_picker()
                            good = picker.get_by_role('checkbox', name='Select keyboard-first.bed', exact=True)
                            bad = picker.get_by_role('checkbox', name='Select keyboard-other.bed', exact=True)
                            hold = picker.get_by_role('checkbox', name='Select hold.bed', exact=True)
                            good.focus()
                            page.keyboard.press('Space')
                            picker.locator('.file-name-cell').get_by_text('track-fixtures', exact=True).click()
                            expect(picker.get_by_role('checkbox', name='Select repeats.bed', exact=True)).to_be_disabled()
                            picker.locator('.file-name-cell').get_by_text('..', exact=True).click()
                            expect(good).to_be_checked()
                            bad.focus()
                            page.keyboard.press('Shift+Space')
                            page.keyboard.press('Control+Space')
                            page.keyboard.press('Control+Space')
                            hold.focus()
                            page.keyboard.press('Space')
                            with page.expect_response(lambda response: response.url.endswith('/tracks/open')
                                and response.request.post_data_json['filename'] == 'keyboard-other.bed') as rejected:
                                page.keyboard.press('Enter')
                            assert rejected.value.status == 400, rejected.value.text()
                            picker.wait_for(state='hidden')
                            expect(check.track_row('keyboard-first')).to_be_visible()
                            expect(check.track_row('keyboard-other.bed').get_by_role('status')).to_contain_text(
                                'sequence names match this assembly')
                            expect(check.track_row('hold.bed').get_by_role('button', name='Cancel hold.bed')).to_be_visible()
                            close()
                            page.get_by_role('button', name='Jobs', exact=False).click()
                            jobs = page.get_by_role('dialog', name='Background jobs', exact=True)
                            expect(jobs.get_by_text('hold.bed', exact=True)).to_be_visible()
                            jobs.get_by_role('button', name='Close', exact=True).click()
                            manager()
                            genes = check.track_row('genes')
                            genes.get_by_role('button', name='Settings for genes', exact=True).click()
                            expect(genes.get_by_text('Log scale shows its base', exact=False)).to_be_visible()
                            genes.press('F2')
                            dialog.locator('.modal-content').screenshot(path=str(out/'frame-a-manager.png'))
                            genes.locator('input[type=text]').press('Escape')
                            check.track_row('hold.bed').get_by_role('button', name='Cancel hold.bed').click()
                            expect(check.track_row('hold.bed')).to_have_count(0)
                            check.track_row('keyboard-other.bed').get_by_role('button', name='Remove keyboard-other.bed').click()
                            for name in ('genes', 'signal', 'keyboard-first'):
                                row = check.track_row(name)
                                row.get_by_role('button', name='Remove ' + name, exact=True).click()
                                row.wait_for(state='hidden')
                        finally:
                            for route in held:
                                route.abort()
                            page.unroute('**/tracks/open', intercept)
                        assert len(json.loads(api.http('/tracks/list', {}))) == 1
                        expected = 'Failed to load resource: the server responded with a status of 400 (Bad Request)'
                        assert check.errors in ([], [expected]), check.errors
                        check.errors.clear()
                    check.step('keyboard-range-failure-isolation-cancel-and-background-jobs', fail_and_cancel)

                    def add_weights(source, mode='FILE'):
                        picker = check.weights_dialog()
                        picker.locator(f'input[value="{source}/{mode}"]').check()
                        picker.get_by_role('button', name='Add weights', exact=True).click()
                        picker.wait_for(state='hidden')

                    def source_and_weights():
                        picker = check.weights_dialog()
                        expect(picker.locator('input[value="unattached"]')).to_be_disabled()
                        picker.locator('.modal-content').screenshot(path=str(out/'frame-c-weights.png'))
                        picker.get_by_role('button', name='Cancel', exact=True).click()
                        add_weights('PRIMARY')
                        picker = check.weights_dialog()
                        expect(picker.get_by_role('button', name='Already added', exact=True)).to_be_disabled()
                        picker.get_by_role('button', name='Cancel', exact=True).click()
                        close()
                        check.menu('View','Layers…')
                        attached = check.add_layer('workspace-secondary.hict.hdf5')
                        assert attached.ok, attached.text()
                        expect(check.layer_row('workspace-secondary.hict.hdf5')).to_be_visible()
                        manager()
                        add_weights('SECONDARY')
                        assert len(json.loads(api.http('/tracks/list', {}))) == 3
                    check.step('source-attachment-and-add-weights-for-both-maps', source_and_weights)

                    def signal():
                        name = 'Map weights (primary map)'
                        row = check.track_row(name)
                        expect(row.locator('.tm-style')).not_to_be_visible()
                        gear = row.get_by_role('button', name='Settings for ' + name, exact=True)
                        gear.click()
                        expect(row.locator('.tm-style')).to_be_visible()
                        row.get_by_role('button', name='Log for ' + name, exact=True).click()
                        base = row.locator('input[title="Log base for log(1+x)"]')
                        base.fill('2')
                        base.press('Tab')
                        range_mode = row.get_by_role('combobox', name='Range for ' + name, exact=True)
                        range_mode.select_option('manual')
                        page.wait_for_function("name=>window.__hictBenchmark.manager().linearTrackManager.getTracksSnapshot().find(t=>t.name===name)?.rangeAuto===false", arg=name)
                        hold_real_list()
                        try:
                            maximum = row.locator('input[title="Signal range maximum"]')
                            maximum.fill('8')
                            release_real_list()
                            expect(maximum).to_have_value('8')
                        finally:
                            release_real_list()
                        maximum.press('Tab')
                        page.wait_for_function("name=>{const m=window.__hictBenchmark.manager().linearTrackManager,t=m.getTracksSnapshot().find(t=>t.name===name);return t?.logScale===true&&t?.rangeAuto===false&&t?.rangeMax===8&&m.getTrackLogBase(t.trackId)===2;}", arg=name)
                        range_mode.select_option('auto')
                        row.get_by_role('button', name='Linear for ' + name, exact=True).click()
                        gear.click()
                    check.step('signal-settings-have-a-deliberate-disclosure', signal)

                    def track_cards():
                        row = check.track_row('Workspace annotations')
                        row.press('F2')
                        field = row.locator('input[type=text]')
                        field.fill('Discard this name')
                        field.press('Escape')
                        expect(row).to_be_visible()
                        check.rename_track('Workspace annotations', 'Renamed annotations')
                        row = check.track_row('Renamed annotations')
                        row.get_by_role('button', name='Hide Renamed annotations', exact=True).click()
                        row.get_by_role('button', name='Show Renamed annotations', exact=True).click()
                        for axis, label in [('horizontal', 'Columns'), ('vertical', 'Rows')]:
                            toggle = row.get_by_role('button', name=f'{label} for Renamed annotations', exact=True)
                            toggle.click()
                            expect(toggle).to_have_attribute('aria-pressed', 'false')
                            assert page.evaluate("axis=>!window.__hictBenchmark.manager().linearTrackManager.getVisibleTracksForAxis(axis).some(t=>t.name==='Renamed annotations')", axis)
                            toggle.click()
                        swatch = row.get_by_label('Colour for Renamed annotations', exact=True)
                        swatch.evaluate("element=>{element.value='#16a34a';element.dispatchEvent(new Event('change',{bubbles:true}));}")
                        page.wait_for_function("()=>window.__hictBenchmark.manager().linearTrackManager.getTracksSnapshot().find(t=>t.name==='Renamed annotations')?.color==='#16a34a'")
                        handle = row.get_by_role('button', name='Reorder Renamed annotations', exact=True)
                        target = check.track_row('Map weights (primary map)')
                        start, end = handle.bounding_box(), target.bounding_box()
                        page.mouse.move(start['x']+7, start['y']+13)
                        page.mouse.down()
                        page.mouse.move(end['x']+20, end['y']+25, steps=8)
                        page.mouse.up()
                        page.wait_for_function("()=>['horizontal','vertical'].every(axis=>window.__hictBenchmark.manager().linearTrackManager.getVisibleTracksForAxis(axis)[1]?.name==='Renamed annotations')")
                        handle.press('ArrowUp')
                        page.wait_for_function("()=>window.__hictBenchmark.manager().linearTrackManager.getTracksSnapshot()[0]?.name==='Renamed annotations'")
                        old_id = row.get_attribute('data-track-id')
                        page.evaluate("async id=>{const m=window.__hictBenchmark.manager().linearTrackManager;await m.updateTrack(id,{name:'External annotation'});}", old_id)
                        check.rename_track('External annotation', 'Workspace annotations')
                        row = check.track_row('Workspace annotations')
                        row.get_by_role('button', name='Remove Workspace annotations', exact=True).click()
                        expect(row).to_have_count(0)
                        assert (data/'track-fixtures'/'repeats.bed').is_file()
                        dialog.get_by_role('button', name='Undo', exact=True).click()
                        expect(row).to_have_attribute('data-track-id', old_id)
                        summary = json.loads(api.http('/tracks/list', {}))[0]
                        assert summary['trackId'] == old_id and summary['color'] == '#16a34a'
                    check.step('track-card-rename-visibility-axes-color-order-remove-undo-and-live-updates', track_cards)
                    def old_list():
                        hold_real_list()
                        try:
                            page.evaluate("async()=>{const m=window.__hictBenchmark.manager().linearTrackManager,t=m.getTracksSnapshot().find(t=>t.name==='Workspace annotations');await m.updateTrack(t.trackId,{name:'Newer annotations'});}")
                            expect(check.track_row('Newer annotations')).to_be_visible()
                            release_real_list()
                            row=check.track_row('Newer annotations');expect(row).to_be_visible()
                            check.rename_track('Newer annotations', 'Workspace annotations')
                            expect(check.track_row('Workspace annotations')).to_be_visible()
                        finally:release_real_list()
                    check.step('late-real-list-cannot-revert-a-newer-track-edit',old_list)


                    def fitting():
                        for width,height in [(1440,1000),(1024,768),(800,600)]:
                            page.set_viewport_size({'width':width,'height':height})
                            page.wait_for_function("""()=>{const d=document.querySelector('.track-manager-root .modal-content'),b=d?.querySelector('.modal-body');if(!d||!b)return false;const r=d.getBoundingClientRect();return r.top>=0&&r.bottom<=innerHeight+1&&r.left>=0&&r.right<=innerWidth+1&&b.scrollWidth<=b.clientWidth+1;}""")
                            page.screenshot(path=str(out/f'manager-{width}-1D.png'))
                            close();check.menu('View','Layers…')
                            stack=page.get_by_role('listbox',name='Layer stack, top layer first',exact=True)
                            expect(stack).to_be_focused()
                            assert stack.evaluate('element => element.scrollWidth <= element.clientWidth + 1')
                            page.screenshot(path=str(out/f'manager-{width}-layers.png'));manager()
                        page.set_viewport_size({'width':1440,'height':1000})
                    check.step('manager-fits-three-window-sizes-without-horizontal-clipping',fitting)
                    def layers():
                        close();check.menu('View','Layers…')
                        control=page.get_by_role('button',name='Borders & labels',exact=True)
                        if control.get_attribute('aria-expanded')=='false':control.click()
                        control.focus()
                        expect(control).to_have_attribute('aria-expanded','true');expect(control).to_be_focused()
                        control.click();page.get_by_role('button',name='Hide side panel',exact=True).click()
                        check.menu('View','Layers…');control.click()
                        expect(control).to_have_attribute('aria-expanded','true');expect(control).to_be_focused()
                        control.click();check.settle()
                    check.step('map-layer-action-opens-and-focuses-the-existing-sidebar',layers)
                    check.layer_row('tiny-weighted.hict.hdf5').locator('.thumb').click()
                    layer_settings = page.locator('.layer-settings')
                    layer_normalization = layer_settings.get_by_label('Normalization', exact=True)
                    with page.expect_response("**/set_visualization_options?*") as applied:
                        layer_settings.get_by_role('combobox', name='Visualization preset', exact=True).select_option(label='Red on black')
                    expect(layer_settings.get_by_label('Upper signal threshold', exact=True)).to_have_value('1')
                    assert applied.value.ok, applied.value.text()
                    colormap = applied.value.json()["colormap"]
                    assert colormap["startColorRGBAString"].replace(" ", "").startswith("rgba(0,0,0,"), colormap
                    expect(page.locator(".interactive-workspace_corner_tracks_ruler")).to_have_css("background-color", "rgb(0, 0, 0)")
                    check.settle()
                    def geometry_matches():
                        page.wait_for_function("""()=>{const m=window.__hictBenchmark.manager(),t=m.getMap().getTargetElement(),s=m.getMap().getSize();return s[0]===t.clientWidth&&s[1]===t.clientHeight&&['horizontal','vertical'].every(a=>{const h=document.querySelector('#'+a+'-igv-track-div'),c=h?.querySelector('canvas');return c&&c.width===h.clientWidth&&c.height===h.clientHeight;});}""")
                        return page.evaluate("""()=>{const m=window.__hictBenchmark.manager();return {map:m.getMap().getSize(),corners:['.interactive-workspace_corner_tracks_ruler','.interactive-workspace_corner_ruler_tracks'].map(s=>getComputedStyle(document.querySelector(s)).backgroundColor),axes:['horizontal','vertical'].map(a=>{const h=document.querySelector('#'+a+'-igv-track-div'),c=h.querySelector('canvas'),ctx=c.getContext('2d');const pts=a==='horizontal'?[[5,c.height-3],[Math.floor(c.width/2),c.height-3],[c.width-5,c.height-3]]:[[c.width-3,5],[c.width-3,Math.floor(c.height/2)],[c.width-3,c.height-5]];return {axis:a,host:[h.clientWidth,h.clientHeight],canvas:[c.width,c.height],pixels:pts.map(p=>Array.from(ctx.getImageData(...p,1,1).data))};})};}""")
                    def resizes():
                        for size in [80,240,140]:
                            for axis in ['horizontal','vertical']:
                                handle=page.get_by_role('separator',name='Horizontal tracks panel height' if axis=='horizontal' else 'Vertical tracks panel width',exact=True)
                                previous=float(handle.get_attribute('aria-valuenow'));box=handle.bounding_box();x,y=box['x']+box['width']/2,box['y']+box['height']/2
                                page.mouse.move(x,y);page.mouse.down();page.mouse.move(x+(size-previous if axis=='vertical' else 0),y+(size-previous if axis=='horizontal' else 0),steps=12);page.mouse.up();check.settle()
                            item=geometry_matches();geometry.append({'size':size,**item})
                            assert all(pixel[3]==255 and pixel[:3]!=[255,255,255] for a in item['axes'] for pixel in a['pixels']),item
                            assert item['axes'][0]['canvas'][0]==item['map'][0] and item['axes'][1]['canvas'][1]==item['map'][1],item
                            assert item['corners']==['rgb(0, 0, 0)','rgb(0, 0, 0)'],item
                            page.screenshot(path=str(out/f'resized-{size}.png'))
                        for axis in ['horizontal','vertical']:
                            handle=page.get_by_role('separator',name='Horizontal tracks panel height' if axis=='horizontal' else 'Vertical tracks panel width',exact=True)
                            handle.focus();page.keyboard.press('End')
                        page.set_viewport_size({'width':800,'height':600})
                        page.wait_for_function("()=>[...document.querySelectorAll('[role=separator][aria-valuenow]')].every(e=>Number(e.getAttribute('aria-valuenow'))<=Number(e.getAttribute('aria-valuemax')))")
                        geometry_matches();page.screenshot(path=str(out/'resized-window-800.png'))
                        page.set_viewport_size({'width':1440,'height':1000});check.settle()
                        horizontal=page.get_by_role('separator',name='Horizontal tracks panel height',exact=True);horizontal.focus();before=int(horizontal.get_attribute('aria-valuenow'));page.keyboard.press('ArrowDown');expect(horizontal).to_have_attribute('aria-valuenow',str(before+10));geometry_matches()
                        page.keyboard.press('Home');expect(horizontal).to_have_attribute('aria-valuenow','60');geometry_matches()
                        vertical=page.get_by_role('separator',name='Vertical tracks panel width',exact=True);vertical.focus();before=int(vertical.get_attribute('aria-valuenow'));page.keyboard.press('ArrowRight');expect(vertical).to_have_attribute('aria-valuenow',str(before+10));geometry_matches()
                        box=vertical.bounding_box();page.mouse.move(box['x']+2,box['y']+2);page.mouse.down();page.mouse.move(box['x']+22,box['y']+2);page.evaluate("window.dispatchEvent(new Event('blur'))");page.mouse.up();geometry_matches();assert page.evaluate('document.body.style.cursor')==''
                    check.step('three-panel-sizes-dark-edge-pixels-keyboard-and-blur-cleanup',resizes)
                    def weight_sources():
                        layer_normalization.select_option('sqrt')
                        layer_settings.locator(".deferred-visualization").get_by_role("button", name="Apply", exact=True).click()
                        page.wait_for_function("window.__hictBenchmark.manager().networkManager.requestManager.getNormalizationWeightsMode('PRIMARY')==='SQRT_COVERAGE'")
                        assert json.loads(api.http('/normalization/coverage/status', {'source': 'SECONDARY'}))['mode'] == 'FILE'
                        check.settle();manager()
                        add_weights('PRIMARY', 'SQRT_COVERAGE')
                        expect(check.track_row('Coverage weights (primary map)')).to_be_visible()
                        page.screenshot(path=str(out/'coverage-manager.png'))
                        values=json.loads(api.http('/tracks/query_1d',{'unit':'BP','startBP':0,'endBP':20,'widthPx':5,'bpResolution':4}))
                        weight=next(t for t in values['tracks'] if t['trackId']==next(t['trackId'] for t in json.loads(api.http('/tracks/list',{})) if t['sourceFile']=='__internal__/cooler_weights/PRIMARY/SQRT_COVERAGE'))
                        raw=[[1,3,0,0,0],[3,0,7,0,0],[0,7,0,0,0],[0,0,0,0,0],[0,0,0,0,11]]
                        row_sums=[sum(row) for row in raw];total=sum(row_sums)
                        unscaled=sum(raw[i][j]/math.sqrt(row_sums[i]*row_sums[j]) for i in range(5) for j in range(5) if row_sums[i]>0 and row_sums[j]>0)
                        scale=total/unscaled
                        expected_weights=[math.sqrt(scale/r) for r in row_sums if r>0]
                        actual_weights=[b['value'] for b in weight['bins']]
                        assert len(actual_weights)==len(expected_weights)==4,actual_weights
                        assert all(math.isclose(a,b,rel_tol=1e-12) for a,b in zip(actual_weights,expected_weights)),(actual_weights,expected_weights)
                        close()
                        requests = 'window.__hictBenchmark.manager().networkManager.requestManager'
                        page.evaluate(f"{requests}.prepareCoverageNormalization('SECONDARY')")
                        deadline = time.monotonic() + 30
                        while True:
                            status = page.evaluate(f"{requests}.coverageNormalizationStatus('SECONDARY')")
                            if status['state'] == 'READY' and status['prepared']:
                                break
                            assert status['state'] == 'RUNNING' and time.monotonic() < deadline, status
                            time.sleep(0.1)
                        page.evaluate(f"{requests}.selectNormalizationWeights('SQRT_COVERAGE', 'SECONDARY')")
                        for source in ['PRIMARY','SECONDARY']:
                            queries=page.evaluate("""async source=>{const q={bpResolution:4,startRowPx:0,endRowPx:5,startColPx:0,endColPx:5,source},api=window.__hictBenchmark.manager().networkManager.requestManager;
                                return {raw:Array.from((await api.queryMatrixFloat32({...q,signalMode:'RAW_COUNTS'})).values),normalized:Array.from((await api.queryMatrixFloat32({...q,signalMode:'COOLER_WEIGHTED'})).values)};}""",source)
                            assert queries['raw']==[v for row in raw for v in row],queries
                            assert len(queries['normalized'])==25,queries
                            expected=[scale*raw[i][j]/math.sqrt(row_sums[i]*row_sums[j]) if row_sums[i]>0 and row_sums[j]>0 else 0 for i in range(5) for j in range(5)]
                            assert all(math.isclose(a,b,rel_tol=1e-6,abs_tol=1e-6) for a,b in zip(queries['normalized'],expected)),queries
                            assert math.isclose(sum(queries['normalized']),total,rel_tol=1e-6),queries
                            coverage_oracle[source]=queries
                        coverage_oracle.update(rowSums=row_sums,total=total,scale=scale,weights=actual_weights)
                        explanation=page.locator('.coverage-explanation');summary=explanation.locator('summary')
                        expect(layer_settings.get_by_text('Total contacts means', exact=False)).to_be_visible()
                        summary.focus();page.keyboard.press('Enter');expect(explanation).to_have_attribute('open','')
                        for width,height in [(1440,1000),(800,600)]:
                            page.set_viewport_size({'width':width,'height':height});explanation.scroll_into_view_if_needed()
                            assert explanation.evaluate("e=>{const r=e.getBoundingClientRect();return r.left>=0&&r.right<=innerWidth;}"),width
                            page.screenshot(path=str(out/f'coverage-explanation-{width}.png'))
                        summary.focus();page.keyboard.press('Enter');expect(explanation).not_to_have_attribute('open','')
                        page.set_viewport_size({'width':1440,'height':1000})
                        page.screenshot(path=str(out/'coverage-map.png'))
                        layer_normalization.select_option('file')
                        expect(explanation).to_have_count(0)
                        page.wait_for_function("window.__hictBenchmark.manager().networkManager.requestManager.getNormalizationWeightsMode('PRIMARY')==='FILE'")
                        assert json.loads(api.http('/normalization/coverage/status', {'source': 'SECONDARY'}))['mode'] == 'SQRT_COVERAGE'
                        check.settle();manager()
                        expect(check.track_row('Map weights (primary map)').get_by_text('Normalization weights · from the map file', exact=True)).to_be_visible()
                        expect(check.track_row('Coverage weights (primary map)').get_by_text('Normalization weights · computed coverage', exact=True)).to_be_visible()
                        close()
                    check.step('weight-hints-and-records-identify-file-versus-computed-source',weight_sources)
                    def late_poll():
                        held=[];requests=[]
                        def hold(route):requests.append(route.request.url);held.append(route)
                        page.route('**/tracks/precompute/status',hold)
                        try:
                            manager();page.wait_for_timeout(100);assert len(held)==1
                            close();held.pop().continue_();page.wait_for_timeout(2700)
                            assert len(requests)==1,requests
                        finally:
                            for route in held:route.abort()
                            page.unroute('**/tracks/precompute/status',hold)
                    check.step('closed-manager-does-not-start-a-late-polling-loop',late_poll)
                    def unavailable_weights():
                        page.evaluate("api=>window.__hictBenchmark.open('tiny-identity.hict.hdf5',api)",api.url);check.settle();manager()
                        picker = check.weights_dialog()
                        expect(picker.get_by_role('button',name='Add weights',exact=True)).to_be_disabled()
                        reason=page.evaluate('window.__hictBenchmark.manager().networkManager.requestManager.sourceCapabilities.PRIMARY.importedWeights.reason')
                        assert reason;expect(picker.get_by_text(reason,exact=True)).to_be_visible()
                        assert json.loads(api.http('/tracks/list',{}))==[]
                        picker.get_by_role('button', name='Cancel', exact=True).click()
                        close()
                    check.step('known-unavailable-source-weights-have-a-readable-reason',unavailable_weights)
                    def legacy_weights():
                        page.evaluate("api=>window.__hictBenchmark.open('legacy-unknown.hict.hdf5',api)",api.url);check.settle();manager()
                        add_weights('PRIMARY')
                        expect(check.track_row('Map weights (primary map)')).to_be_visible()
                        advanced = dialog.locator('details[data-advanced-id="tracks"]')
                        if advanced.get_attribute('open') is None:
                            advanced.locator(':scope > summary').click()
                        expect(dialog.get_by_text('Map weights are read directly and need no preparation.',exact=True)).to_be_visible()
                        expect(dialog.get_by_role('button',name='Precompute all',exact=True)).to_be_disabled()
                        close()
                    check.step('legacy-unknown-weight-provenance-remains-available',legacy_weights)

                    window_errors=page.evaluate('window.__workspaceErrors');assert not window_errors,window_errors
                    assert not check.errors,check.errors
                    assert all(hashlib.sha256((data/name).read_bytes()).hexdigest()==digest for name,digest in hashes.items())
                    rows=check.rows
                    (out/'results.json').write_text(json.dumps({'status':'ok','checks':rows,'geometry':geometry,'coverageOracle':coverage_oracle,'sourceHashes':hashes,'pageErrors':check.errors,'windowErrors':window_errors},indent=2))
                except Exception:
                    page.screenshot(path=str(out/'failed.png'));raise
                finally:browser.close()
    finally:web.shutdown();web.server_close()


if __name__=='__main__':main()
