#!/usr/bin/env python3
"""Exercise the Layers panel with four source kinds and a resumed session."""

import argparse
from functools import partial
from http.server import ThreadingHTTPServer
import json
from pathlib import Path
import shutil
import threading

import h5py
import numpy as np
from playwright.sync_api import expect, sync_playwright

from check_secondary_layer_controls_browser import fixtures, QuietFiles
from sequence_browser_harness import BrowserCheck, HictTestServer, configure_test_api


def run_checks(page, url, api, output, primary, secondary, identity, dotplot, legacy_session):
    check = BrowserCheck(page, output)
    page.goto(url)
    page.wait_for_function("window.__hictBenchmark")
    page.evaluate("async ([name, api]) => window.__hictBenchmark.open(name, api)", [primary, api])
    panel = page.get_by_role("region", name="Layers", exact=True)
    stack = panel.get_by_role("listbox")
    rows = stack.get_by_role("option")
    expect(rows).to_have_count(1)

    def row(name):
        return rows.filter(has_text=name)

    def attach(name, *, dotplot=False):
        response = check.add_layer(name, dotplot=dotplot)
        assert response.ok, response.text()
        expect(row(name)).to_be_visible()
        expect(row(name)).to_have_attribute("aria-selected", "true")

    check.menu("View", "Layers…")
    expect(stack).to_be_focused()
    attach(secondary)
    attach(identity, dotplot=True)
    identity_settings = page.locator(".layer-settings")
    expect(identity_settings.get_by_text("Identity range (%)")).to_be_visible()
    expect(identity_settings.get_by_role("combobox", name="Colours", exact=True)).to_have_value("Blue–Yellow–Red")
    expect(page.get_by_text("Displayed signal", exact=True)).to_have_count(0)
    expect(page.get_by_label("Normalization", exact=True)).to_have_count(0)
    with page.expect_response(lambda response: "/set_visualization_options?" in response.url) as applied:
        identity_settings.get_by_role("combobox", name="Colours", exact=True).select_option("White–Blue–Red")
    assert applied.value.ok, applied.value.text()
    attach(dotplot, dotplot=True)
    expect(rows).to_have_count(4)
    expect(row(dotplot)).to_be_visible()

    row(secondary).click()
    page.screenshot(path=str(output / "23-layers-panel.png"))
    row(secondary).dblclick()
    properties = page.get_by_role("dialog", name="Layer properties")
    expect(properties).to_be_visible()
    page.screenshot(path=str(output / "24-layer-properties.png"))
    properties.get_by_role("button", name="◥ Above diagonal").click()
    slider = properties.get_by_role("slider", name="Opacity slider", exact=True)
    thumb = slider.bounding_box()
    y = thumb["y"] + thumb["height"] / 2
    old_label = row(secondary).inner_text()
    page.mouse.move(thumb["x"] + thumb["width"] - 5, y)
    page.mouse.down()
    page.mouse.move(thumb["x"] + thumb["width"] * 0.38, y, steps=8)
    page.wait_for_timeout(200)
    assert row(secondary).inner_text() == old_label, "Opacity changed during the drag"
    page.mouse.up()
    expect(row(secondary)).not_to_have_text(old_label)
    opacity = properties.get_by_label("Opacity", exact=True)
    opacity.fill("42")
    expect(row(secondary)).not_to_contain_text("42%")
    opacity.press("Tab")
    expect(row(secondary)).to_contain_text("42%")
    properties.get_by_role("button", name="Cancel", exact=True).click()
    expect(row(secondary)).not_to_contain_text("42%")

    row(secondary).dblclick()
    properties.get_by_role("button", name="◥ Above diagonal").click()
    opacity.fill("70")
    opacity.press("Tab")
    properties.get_by_label("Blend mode", exact=True).select_option("multiply")
    properties.get_by_role("button", name="OK", exact=True).click()
    expect(properties).to_be_hidden()
    expect(row(secondary)).to_contain_text("above diagonal")
    expect(row(secondary)).to_contain_text("70%")

    row(identity).locator(".eye").click()
    expect(row(identity)).to_contain_text("Hidden · no tiles are loaded")
    expect(row(secondary)).to_have_attribute("aria-selected", "true")
    row(identity).locator(".eye").click()
    expect(row(identity)).not_to_contain_text("Hidden")
    panel.get_by_role("button", name="Move layer up", exact=True).click()
    expect(rows.nth(1)).to_contain_text(secondary)

    row(dotplot).get_by_role("button", name="Remove layer (the file is kept)").click()
    expect(rows).to_have_count(3)
    page.locator("[data-sonner-toast]").get_by_role("button", name="Undo", exact=True).click()
    expect(rows).to_have_count(4)
    expect(row(dotplot)).to_be_visible()
    page.wait_for_timeout(2800)

    page.reload()
    resume = page.get_by_role("button", name=f"Continue with {primary}", exact=True)
    expect(resume).to_be_visible()
    resume.click()
    expect(rows).to_have_count(4)
    expect(row(secondary)).to_contain_text("70%")
    expect(rows.nth(1)).to_contain_text(secondary)
    expect(row(primary).locator(".x")).to_be_disabled()
    page.screenshot(path=str(output / "24-layer-resume.png"))

    row(primary).click()
    expect(page.get_by_label("Upper signal threshold", exact=True)).to_be_visible()
    expect(page.get_by_text("Displayed signal", exact=True)).to_be_visible()
    row(identity).get_by_role("button", name=f"Hide {identity}", exact=True).click()
    with page.expect_download() as download:
        check.menu("File", "Save session…")
    session_file = output / "layer-stack-session.json"
    download.value.save_as(session_file)
    saved = json.loads(session_file.read_text())
    assert len(saved["snapshot"]["layers"]) == 4
    layout = saved["client"]["workspace"]["layerLayout"]
    saved_identity = next(layer for layer in saved["snapshot"]["layers"] if layer["displayName"] == identity)
    palette = saved_identity["visualizationOptions"]["colormap"]
    assert palette["type"] == "MultiStopGradient" and len(palette["stops"]) == 3
    assert not next(layer for layer in layout["layers"] if layer["id"] == saved_identity["id"])["visible"]

    def restore(filename):
        with page.expect_file_chooser() as chooser:
            check.menu("File", "Open session…")
        chooser.value.set_files(filename)
        page.get_by_text("Session restored. Undo history starts from the restored assembly.").wait_for()
        check.settle()

    check.menu("File", "Close map")
    page.get_by_role("heading", name="No contact map open").wait_for()
    restore(session_file)
    expect(rows).to_have_count(4)
    expect(rows.nth(1)).to_contain_text(secondary)
    expect(row(secondary)).to_contain_text("70%")
    expect(row(identity)).to_contain_text("Hidden · no tiles are loaded")
    row(identity).click()
    expect(page.locator(".layer-settings").get_by_role("combobox", name="Colours", exact=True)).to_have_value("White–Blue–Red")
    if legacy_session:
        check.menu("File", "Close map")
        page.get_by_role("heading", name="No contact map open").wait_for()
        restore(legacy_session)
        expect(rows).to_have_count(2)
        expect(row("legacy-primary.hict.hdf5")).to_be_visible()
        expect(row("legacy-secondary.hict.hdf5")).to_be_visible()
        page.screenshot(path=str(output / "24-legacy-session.png"))
    assert not check.errors, check.errors
    return {"visibleLayers": 4, "hideShow": True, "reorder": True, "previewCancel": True,
            "placementOpacityBlend": True, "removeUndo": True, "resumedLayout": True,
            "assemblyControls": True, "savedStackRestored": True,
            "legacySession": "passed" if legacy_session else "NOT RUN"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("jar", "webui", "data-dir", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--legacy-session", type=Path, help="Session saved by HiCT 2.0.543 with its adjacent input maps")
    args = parser.parse_args()
    args.data_dir.mkdir(parents=True, exist_ok=True)
    args.output.mkdir(parents=True, exist_ok=True)
    primary, secondary, identity = fixtures(args.jar, args.data_dir)
    if args.legacy_session:
        for name in ("legacy-primary.hict.hdf5", "legacy-secondary.hict.hdf5"):
            shutil.copyfile(args.legacy_session.parent / name, args.data_dir / name)
    dotplot = "alignment-fixture.hict.hdf5"
    shutil.copyfile(args.data_dir / "tiny-primary.hict.hdf5", args.data_dir / dotplot)
    with h5py.File(args.data_dir / dotplot, "r+") as file:
        file.attrs["hict_source_metadata_version"] = np.int32(1)
        file.attrs["hict_source_units"] = "ALIGNMENT_SAMPLE_COUNT"
        file.attrs["contact_data_state"] = "ABSENT"

    with ThreadingHTTPServer(("127.0.0.1", 0), partial(QuietFiles, directory=args.webui)) as web:
        assert web.server_port not in (5000, 8080, 8765)
        threading.Thread(target=web.serve_forever, daemon=True).start()
        try:
            with HictTestServer(args.jar, args.data_dir, args.output / "server.log") as app, sync_playwright() as playwright:
                browser = playwright.chromium.launch(headless=True)
                page = browser.new_page(viewport={"width": 1440, "height": 900})
                page.set_default_timeout(8000)
                page.add_init_script("window.__HICT_BENCHMARK_ENABLED__=true")
                configure_test_api(page, app.url)
                try:
                    result = run_checks(page, f"http://127.0.0.1:{web.server_port}/", app.url,
                                        args.output, primary, secondary, identity, dotplot, args.legacy_session)
                except Exception:
                    page.screenshot(path=str(args.output / "failed.png"))
                    raise
                (args.output / "results.json").write_text(json.dumps(result, indent=2) + "\n")
                browser.close()
        finally:
            web.shutdown()


if __name__ == "__main__":
    main()
