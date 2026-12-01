#!/usr/bin/env python3
"""Check secondary controls, independent ranges, responsive layout and rejoining."""

import argparse
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import shutil
import subprocess
import threading

import h5py
import numpy as np
from playwright.sync_api import expect, sync_playwright

from sequence_browser_harness import BrowserCheck, HictTestServer, configure_test_api


def fixtures(jar, data):
    source = Path(__file__).resolve().parent.parent / "src/test/java/ru/itmo/ctlab/hict/fixtures/ReinforcementHdf5Fixture.java"
    subprocess.run(["java", "-Xmx512m", "--class-path", str(jar), str(source), str(data)], check=True)
    primary = "primary_fixture_with_a_long_contact_map_name.hict.hdf5"
    secondary = "secondary_fixture_with_a_long_contact_map_name.hict.hdf5"
    identity = "identity_fixture_with_a_long_dotplot_name.hict.hdf5"
    for name in (primary, secondary, identity):
        shutil.copyfile(data / "tiny-primary.hict.hdf5", data / name)
    with h5py.File(data / secondary, "r+") as file:
        for resolution in file["resolutions"].values():
            for name in ("block_vals", "dense_blocks"):
                column = resolution.get("treap_coo/" + name)
                if column is not None and column.size:
                    column[...] = column[...] * 25
    with h5py.File(data / identity, "r+") as file:
        file.attrs["hict_source_metadata_version"] = np.int32(1)
        file.attrs["hict_source_units"] = "IDENTITY_PERCENT"
        file.attrs["contact_data_state"] = "ABSENT"
        file.attrs["hict_score_scale"] = 1.0
    return primary, secondary, identity


class QuietFiles(SimpleHTTPRequestHandler):
    def log_message(self, *_):
        pass


def run_checks(page, url, api, output, primary, secondary, identity):
    check = BrowserCheck(page, output)
    page.on("console", lambda message: print(message.text, flush=True)
            if message.text.startswith("Could not fit Secondary") else None)
    page.goto(url)
    page.wait_for_function("window.__hictBenchmark")
    page.evaluate("async ([name, url]) => window.__hictBenchmark.open(name, url)", [primary, api])
    check.settle()
    sidebar = page.locator(".sidebar")
    upper = sidebar.get_by_label("Upper signal threshold", exact=True)
    expect(upper).to_be_visible()
    primary_upper = upper.input_value()

    check.menu("View", "Layers…")
    attached = check.add_layer(secondary)
    assert attached.ok, attached.text()
    secondary_id = attached.json()["id"]
    expect(check.layer_row(secondary)).to_have_attribute("aria-selected", "true")
    secondary_limit = sidebar.get_by_role("spinbutton", name="Upper signal threshold", exact=True)
    expect(secondary_limit).to_have_value("275", timeout=12_000)
    secondary_limit.fill("12")
    secondary_limit.press("Tab")
    expect(secondary_limit).to_have_value("12")
    page.wait_for_function("""id => {
      const l = window.__hictBenchmark.manager().viewAndLayersManager;
      return l.getLayerVisibleSignalRange(id)?.max === 275;
    }""", arg=secondary_id)
    sidebar.get_by_role("button", name="Fit levels", exact=True).click()
    expect(secondary_limit).to_have_value("275", timeout=12_000)
    secondary_upper = secondary_limit.input_value()
    assert float(secondary_upper.replace(",", "")) > float(primary_upper.replace(",", ""))
    check.layer_row(primary).click()
    expect(upper).to_have_value(primary_upper)

    page.set_viewport_size({"width": 1280, "height": 720})
    layout = page.evaluate("""() => {
      const nav = document.querySelector('.navbar-bar');
      const search = document.querySelector('#search-container');
      const rem = parseFloat(getComputedStyle(document.documentElement).fontSize);
      const chips = [...nav.querySelectorAll('.source-details .file-chip')];
      const items = [...nav.querySelectorAll('.navbar-brand, .navbar-nav .nav-link, .source-details .file-chip, .jobs-button')];
      const boxes = items.filter(item => item.getClientRects().length).map(item => item.getBoundingClientRect());
      return {navHeight: nav.getBoundingClientRect().height, navWidth: nav.scrollWidth,
        oneRow: Math.max(...boxes.map(box => box.top)) < Math.min(...boxes.map(box => box.bottom)),
        searchWidth: search.getBoundingClientRect().width, searchMinimum: 11 * rem,
        chips: chips.map(chip => ({title: chip.title,
          label: chip.querySelector('.file-chip-short')?.textContent}))};
    }""")
    page.screenshot(path=str(output / "secondary-1280.png"))
    assert layout["oneRow"] and layout["navWidth"] <= 1280, layout
    assert layout["searchWidth"] >= layout["searchMinimum"] - 1, layout
    assert len(layout["chips"]) == 4 and "…" in layout["chips"][0]["label"], layout
    expect(page.get_by_title("Show the Layers panel", exact=True)).to_contain_text("2/2")
    expect(check.layer_row(secondary)).to_be_visible()

    check.layer_row(secondary).get_by_title("Remove layer (the file is kept)", exact=True).click()
    expect(check.layer_row(secondary)).to_have_count(0)
    attached = check.add_layer(identity, dotplot=True)
    assert attached.ok, attached.text()
    expect(check.layer_row(identity)).to_have_attribute("aria-selected", "true")
    expect(sidebar.get_by_text("Displayed signal", exact=True)).to_have_count(0)
    expect(sidebar.get_by_label("Normalization", exact=True)).to_have_count(0)
    expect(sidebar.get_by_text("Square-root coverage", exact=True)).to_have_count(0)
    expect(sidebar.get_by_role("combobox", name="Colours", exact=True)).to_be_visible()
    expect(sidebar.get_by_label("Region outlines", exact=True)).to_be_visible()
    page.screenshot(path=str(output / "identity-controls.png"))

    page.reload()
    workspace = page.locator(".empty-workspace-prompt")
    resume = workspace.get_by_role("button", name=f"Continue with {primary}", exact=True)
    expect(resume).to_be_visible()
    expect(workspace.locator(".btn-primary")).to_have_count(1)
    page.screenshot(path=str(output / "continue-session.png"))
    resume.click()
    expect(workspace).to_be_hidden()
    expect(page.locator(".source-details").get_by_title(primary)).to_be_visible()
    expect(check.layer_row(identity)).to_be_visible()
    assert not check.errors, check.errors
    return {"primaryUpper": primary_upper, "secondaryUpper": secondary_upper, "continuation": primary,
            "responsiveWidth": 1280, "identityContactControlsHidden": True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("jar", "webui", "data-dir", "output"):
        parser.add_argument("--" + name, required=True, type=Path)
    args = parser.parse_args()
    for path in (args.data_dir, args.output):
        if not path.is_absolute() or not path.is_relative_to("/tmp") or path.resolve() != path:
            parser.error("Use fresh nonsymlinked disposable paths under /tmp")
        path.mkdir(parents=True, exist_ok=False)
    primary, secondary, identity = fixtures(args.jar, args.data_dir)
    with ThreadingHTTPServer(("127.0.0.1", 0), partial(QuietFiles, directory=args.webui)) as web:
        threading.Thread(target=web.serve_forever, daemon=True).start()
        try:
            with HictTestServer(args.jar, args.data_dir, args.output / "server.log") as app, sync_playwright() as playwright:
                browser = playwright.chromium.launch(headless=True)
                page = browser.new_page(viewport={"width": 1440, "height": 900})
                page.add_init_script("window.__HICT_BENCHMARK_ENABLED__=true")
                configure_test_api(page, app.url)
                result = run_checks(page, f"http://127.0.0.1:{web.server_port}/", app.url, args.output,
                                    primary, secondary, identity)
                (args.output / "results.json").write_text(json.dumps(result, indent=2) + "\n")
                browser.close()
        finally:
            web.shutdown()


if __name__ == "__main__":
    main()
