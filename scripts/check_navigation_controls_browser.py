#!/usr/bin/env python3
"""Verify menu keyboard navigation, reload, sidebar and resolution restrictions."""

import argparse
import json
from pathlib import Path

from playwright.sync_api import expect, sync_playwright
from sequence_browser_harness import BrowserCheck, configure_test_api


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("url", "api", "output"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--file", default="combined_ind2_4DN.hict.hdf5")
    args = parser.parse_args()
    output = Path(args.output)
    output.mkdir(parents=True, exist_ok=True)
    results = []
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(headless=True)
        page = browser.new_page(viewport={"width": 1440, "height": 1000})
        page.set_default_timeout(30000)
        page.add_init_script("window.__HICT_BENCHMARK_ENABLED__=true")
        configure_test_api(page, args.api)
        check = BrowserCheck(page, output)

        def view():
            return page.evaluate(
                "() => {const v=window.__hictBenchmark.manager().getView();return {center:v.getCenter(),resolution:v.getResolution(),rotation:v.getRotation()};}"
            )

        def enabled():
            return page.evaluate(
                "window.__hictBenchmark.manager().getLayersManager().getEnabledBpResolutions()"
            )

        try:
            page.goto(args.url + ("&" if "?" in args.url else "?") + "dev=1")
            page.wait_for_function("window.__hictBenchmark")
            page.evaluate(
                "async a=>{await window.__hictBenchmark.open(a.file,a.api)}", vars(args)
            )
            check.settle()
            manager = "window.__hictBenchmark.manager()"
            before = view()
            graph = page.evaluate(
                f"async()=>await {manager}.networkManager.requestManager.getRenderPipelineConfig()"
            )
            menus = page.locator('nav a[data-bs-toggle="dropdown"]')
            expect(menus).to_have_count(7)
            for menu in menus.all():
                menu.focus()
                menu.press("ArrowDown")
                expect(menu).to_have_attribute("aria-expanded", "true")
                page.keyboard.press("Escape")
                expect(menu).to_have_attribute("aria-expanded", "false")
                expect(menu).to_be_focused()
            assert view() == before
            results.append(
                {"test": "Menu keyboard opening and Escape restore focus and view"}
            )
            page.evaluate("""() => {
                window.__navigationReloadPixels = Array.from(document.querySelectorAll('.ol-layer canvas'),
                    canvas => canvas.toDataURL());
            }""")
            page.get_by_role("link", name="Dev", exact=True).click()
            page.locator("#reload-tiles-button").click()
            check.settle()
            assert view() == before
            assert page.evaluate("""() => {
                const after = Array.from(document.querySelectorAll('.ol-layer canvas'),
                    canvas => canvas.toDataURL());
                return after.length > 0 && JSON.stringify(after) === JSON.stringify(window.__navigationReloadPixels);
            }"""), "Reload changed rendered map pixels"
            assert (
                page.evaluate(
                    f"async()=>await {manager}.networkManager.requestManager.getRenderPipelineConfig()"
                )
                == graph
            )
            results.append(
                {"test": "Reload preserves exact graph, viewport and rendered pixels"}
            )
            for direction, toolbar, native in (
                (1, "Zoom in", ".ol-zoom-in"),
                (-1, "Zoom out", ".ol-zoom-out"),
            ):
                page.evaluate(
                    """direction => {
                    const view = window.__hictBenchmark.manager().getView();
                    view.setZoom(view.getConstrainedZoom(view.getZoom() + direction * 1000));
                }""",
                    direction,
                )
                check.settle()
                endpoint = view()
                page.get_by_role("button", name=toolbar, exact=True).click()
                check.settle()
                assert view() == endpoint, (toolbar, endpoint, view())
                page.locator(native).click()
                check.settle()
                assert view() == endpoint, (native, endpoint, view())
            page.evaluate(
                """state => {
                const view = window.__hictBenchmark.manager().getView();
                view.setResolution(state.resolution);
                view.setCenter(state.center);
            }""",
                before,
            )
            check.settle()
            assert view() == before
            results.append(
                {
                    "test": "Toolbar and native zoom respect both constrained endpoints and preserve center"
                }
            )
            surface = page.get_by_role("region", name="Contact map", exact=True)
            for key in ("=", "+"):
                surface.press(key)
                check.settle()
                assert view()["resolution"] < before["resolution"]
                assert view()["center"] == before["center"]
                surface.press("-")
                check.settle()
                assert abs(view()["resolution"] - before["resolution"]) < before["resolution"] * 1e-9
            text_entry = page.get_by_label("Lower signal threshold", exact=True)
            text_entry.focus()
            page.keyboard.press("=")
            check.settle()
            assert view() == before
            results.append({"test": "Map keyboard zoom keeps the center and ignores text fields"})
            page.get_by_role("button", name="Hide side panel", exact=True).click()
            expect(page.locator("aside.sidebar")).to_have_class(
                "sidebar sidebar-collapsed"
            )
            page.get_by_role("button", name="Show side panel", exact=True).click()
            check.settle()
            assert view() == before
            results.append({"test": "Sidebar collapse and restore preserve viewport"})
            check.menu("View", "Restrict resolutions…")
            dialog = page.get_by_role("dialog").filter(
                has=page.get_by_role("heading", name="Restrict resolutions", exact=True)
            )
            switches = dialog.get_by_role("switch")
            levels = [
                int(switch.get_attribute("id").removeprefix("resolution-modal-"))
                for switch in switches.all()
            ]
            assert len(levels) >= 2
            finest, coarsest = min(levels), max(levels)
            for level in sorted(levels)[1:]:
                dialog.locator(f"#resolution-modal-{level}").uncheck()
                assert level in enabled()
                dialog.get_by_role("button", name="Apply", exact=True).click()
                assert level not in enabled()
                assert finest in enabled()
            assert enabled() == [finest]
            expect(dialog.locator(f"#resolution-modal-{finest}")).to_be_disabled()
            assert enabled() == [finest]
            expect(dialog.locator(f"#resolution-modal-{finest}")).to_be_checked()
            dialog.locator("#resolution-finest-limit").fill(str(finest))
            dialog.locator("#resolution-coarsest-limit").fill(str(coarsest))
            dialog.get_by_role("button", name="Set limits", exact=True).click()
            dialog.get_by_role("button", name="Apply", exact=True).click()
            assert enabled() == sorted(levels)
            dialog.locator("#resolution-finest-limit").fill(str(coarsest))
            dialog.locator("#resolution-coarsest-limit").fill(str(finest))
            dialog.get_by_role("button", name="Set limits", exact=True).click()
            assert enabled() == sorted(levels)
            dialog.locator("#resolution-finest-limit").fill(str(coarsest))
            dialog.locator("#resolution-coarsest-limit").fill(str(coarsest))
            dialog.get_by_role("button", name="Set limits", exact=True).click()
            dialog.get_by_role("button", name="Apply", exact=True).click()
            assert enabled() == [coarsest]
            dialog.get_by_role("button", name="Done", exact=True).click()
            check.settle()
            assert (
                page.evaluate(
                    f"{manager}.getLayersManager().currentViewState.resolutionDesciptor.bpResolution"
                )
                == coarsest
            )
            check.menu("View", "Restrict resolutions…")
            dialog.locator("#resolution-finest-limit").fill(str(finest))
            dialog.locator("#resolution-coarsest-limit").fill(str(coarsest))
            dialog.get_by_role("button", name="Set limits", exact=True).click()
            dialog.get_by_role("button", name="Apply", exact=True).click()
            dialog.get_by_role("button", name="Done", exact=True).click()
            check.settle()
            results.append(
                {
                    "test": "Each resolution switch, last-level guard, limits and reversed-limit rejection",
                    "levels": levels,
                }
            )
            assert not check.errors, check.errors
        finally:
            page.screenshot(path=str(output / "last-state.png"))
            (output / "results.json").write_text(
                json.dumps({"checks": results, "errors": check.errors}, indent=2) + "\n"
            )
            browser.close()
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
