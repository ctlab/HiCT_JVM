#!/usr/bin/env python3
"""Read-only browser checks for whole-resolution contrast bounds; no generation jobs."""
from sequence_browser_harness import configure_test_api
import argparse
import json
from pathlib import Path
from playwright.sync_api import sync_playwright
from browser_review_helpers import expand_signal_advanced, select_visualization_source


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://127.0.0.1:8186")
    parser.add_argument("--api", default="http://127.0.0.1:5106")
    parser.add_argument("--output", default="/tmp/hict-review-20261018/exact-browser")
    parser.add_argument("--delay-source-hydration", action="store_true")
    args = parser.parse_args()
    out = Path(args.output)
    out.mkdir(parents=True, exist_ok=True)
    errors, blocks, results = [], [], []
    with sync_playwright() as pw:
        browser = pw.chromium.launch(headless=True)
        page = browser.new_page(viewport={"width": 1440, "height": 1000})
        page.set_default_timeout(60000)
        page.on("pageerror", lambda error: errors.append(str(error)))
        page.on("request", lambda request: blocks.append(request.post_data_json)
                if request.url.endswith("/matrix/statistics") and not request.post_data_json.get("metadataOnly") else None)
        page.add_init_script("window.__HICT_BENCHMARK_ENABLED__ = true")
        configure_test_api(page, args.api)
        page.goto(args.url)
        page.wait_for_function("window.__hictBenchmark")
        page.evaluate("api => window.__hictBenchmark.open('combined_ind2_4DN.hict.hdf5', api)", args.api)
        page.wait_for_timeout(1500)
        button = page.get_by_role("button", name="Show raw contacts (no balancing)", exact=True)
        if button.is_visible():
            button.click()
        page.evaluate("""async () => {
            const m=window.__hictBenchmark.manager(),api=m.networkManager.requestManager;
            const status=await api.openSecondarySource('ind2.self.hict.hdf5',true);
            m.viewAndLayersManager.setSecondaryResolutionModel(status.compatibility);
            const color=s=>({type:'colormap',mode:'LINEAR',input:{type:'source',source:s},
                minSignal:0,maxSignal:100,startColor:'#ffffff00',endColor:s==='PRIMARY'?'#ff0000ff':'#000000ff'});
            await api.setRenderPipelineConfig({enabled:true,swapUpperLower:false,
                upperExpression:color('PRIMARY'),lowerExpression:color('SECONDARY')});
            await m.reloadTilesFromBackend();m.viewAndLayersManager.fitViewToActiveExtent();
        }""")
        expand_signal_advanced(page)
        page.get_by_role("button", name="Scan whole map", exact=True).click()
        page.locator(".deferred-visualization").get_by_role("button", name="Apply", exact=True).click()
        page.wait_for_function("""() => {
            const t=document.querySelector('[data-testid="exact-range-status"]')?.textContent ?? '';
            return t.includes('Exact limits:') && !t.includes('blocks');
        }""")
        page.wait_for_timeout(1000)
        before = page.get_by_test_id("exact-range-status").inner_text()
        block_count = len(blocks)
        page.evaluate("""() => {const m=window.__hictBenchmark.manager(),v=m.getView(),c=v.getCenter();
            v.setCenter([c[0]+v.getResolution()*10,c[1]]);m.getMap().renderSync();}""")
        page.wait_for_timeout(1500)
        assert page.get_by_test_id("exact-range-status").inner_text() == before
        assert len(blocks) == block_count, "Panning restarted a completed whole-resolution scan"
        results.append({"test": "pan retains exact bounds and cache", "status": before, "blocks": block_count})
        held_options = []
        route_pattern = "**/get_visualization_options"
        scans_while_held = 0

        def hold_options(route):
            held_options.append(route)

        if args.delay_source_hydration:
            page.route(route_pattern, hold_options)
        try:
            select_visualization_source(page, "SECONDARY")
            page.get_by_role("button", name="Scan whole map", exact=True).click()
            page.locator(".deferred-visualization").get_by_role("button", name="Apply", exact=True).click()
            if args.delay_source_hydration:
                page.wait_for_timeout(200)
                assert held_options, "Source option hydration was not delayed"
                scans_while_held = len(blocks) - block_count
        finally:
            if args.delay_source_hydration:
                page.unroute(route_pattern, hold_options)
                for route in held_options:
                    route.fallback()
        if args.delay_source_hydration:
            page.wait_for_load_state("networkidle")
            assert scans_while_held == 0, "The scan ran with unsettled source options"
        page.wait_for_function("""previous => {
            const t=document.querySelector('[data-testid="exact-range-status"]')?.textContent ?? '';
            return t.includes('Exact limits:') && !t.includes('blocks') && t!==previous;
        }""", arg=before)
        secondary = page.get_by_test_id("exact-range-status").inner_text()
        assert blocks[block_count:] and all(
            block.get("expression", {}).get("source") == "SECONDARY"
            for block in blocks[block_count:]
        ), "The new scan must use only secondary data"
        results.append({"test": "independent secondary bounds", "status": secondary})
        page.screenshot(path=str(out / "exact-range-desktop.png"))
        before_return = len(blocks)
        select_visualization_source(page, "PRIMARY")
        page.wait_for_function("""expected => document.querySelector('[data-testid="exact-range-status"]')?.textContent.trim()===expected""", arg=before)
        assert len(blocks) == before_return, "Switching back did not reuse the completed source range"
        results.append({"test": "returning to PRIMARY uses cached exact extrema"})
        page.set_viewport_size({"width": 390, "height": 844})
        page.wait_for_timeout(500)
        page.get_by_test_id("exact-range-status").scroll_into_view_if_needed()
        page.get_by_test_id("exact-range-status").screenshot(path=str(out / "exact-range-mobile-label.png"))
        assert not errors, errors
        (out / "results.json").write_text(json.dumps(results, indent=2) + "\n")
        browser.close()
        print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
