#!/usr/bin/env python3
"""Exercise tools opened from the ribbon and the assembly context menu."""

import argparse
from pathlib import Path
import re

from playwright.sync_api import expect, sync_playwright
from sequence_browser_harness import BrowserCheck, configure_test_api


TOOLS = {
    "dotplot": ("Dotplot from current assembly…", "Dotplot of region…", "Dotplot from current assembly"),
    "moddotplot": ("ModDotPlot…", "ModDotPlot of region…", "ModDotPlot"),
    "search": ("Find sequences in linked FASTA…", "Find sequences in region…", "Find sequences"),
}


def open_tool(page, check, tool, entry):
    tools_action, context_action, title = TOOLS[tool]
    if entry == "tools":
        check.menu("Tools", tools_action)
    else:
        position = page.evaluate("""() => {
            const m = window.__hictBenchmark.manager();
            const view = m.viewAndLayersManager;
            const region = view.getRegionBounds();
            const grid = view.currentViewState.resolutionDesciptor;
            const pixel = bp => m.contigDimensionHolder.getFractionalPxOfBp(bp, grid.bpResolution)
                * grid.pixelResolution;
            const map = m.getMap();
            const middle = map.getPixelFromCoordinate([
                pixel((region.columnStart + region.columnEnd) / 2),
                -pixel((region.rowStart + region.rowEnd) / 2)
            ]);
            const viewport = map.getViewport().getBoundingClientRect();
            return [viewport.left + middle[0], viewport.top + middle[1]];
        }""")
        page.mouse.click(*position, button="right")
        page.get_by_role("menu", name="Assembly actions").get_by_role(
            "menuitem", name="Analyse", exact=True,
        ).hover()
        page.get_by_role("menu", name="Analyse").get_by_role(
            "menuitem", name=context_action, exact=True,
        ).click()
    return page.get_by_role("dialog", name=title, exact=True)


def fasta_handoff(page, check, args, tool, entry):
    page.evaluate("({ file, api }) => window.__hictBenchmark.open(file, api)", {
        "file": args.file, "api": args.api,
    })
    check.settle()
    check.select_range()
    dialog = open_tool(page, check, tool, entry)
    is_search = tool == "search"
    scope = dialog.get_by_label("Search scope" if is_search else "Analysis scope", exact=True)
    scope.select_option("selection")
    region = (dialog.get_by_text(re.compile(r"^Bases \d")) if is_search
              else scope.locator('option[value="selection"]'))
    original_region = region.text_content()
    draft = dialog.locator("#search-sequences" if is_search else "#sequence-overlay-resolutions")
    draft_value = "ACGTACGTACGT" if is_search else "200, 400, 800"
    if not is_search:
        dialog.get_by_label("Finest detail", exact=True).select_option("custom")
    draft.fill(draft_value)
    link = dialog.get_by_role("button", name="Link FASTA…", exact=True)
    picker = page.get_by_role("dialog", name="Select FASTA file", exact=True)
    start = dialog.get_by_role("button", name="Search" if is_search else "Generate", exact=True)

    def expect_draft():
        expect(dialog).to_be_visible()
        expect(scope).to_have_value("selection")
        expect(region).to_have_text(original_region)
        expect(draft).to_have_value(draft_value)

    link.click()
    expect(picker).to_be_visible()
    expect(dialog).to_be_hidden()
    page.keyboard.press("Escape")
    expect(picker).to_be_hidden()
    expect_draft()
    expect(link).to_be_visible()
    expect(start).to_be_disabled()

    link.click()
    expect(picker).to_be_visible()
    with page.expect_response("**/link_fasta") as linked:
        picker.locator(".file-name-cell").get_by_text(args.fasta, exact=True).dblclick()
    assert linked.value.ok and not linked.value.json()["requiresConfirmation"], linked.value.text()
    expect(picker).to_be_hidden()
    expect_draft()
    expect(link).to_be_hidden()
    expect(start).to_be_enabled()
    page.keyboard.press("Escape")
    expect(dialog).to_be_hidden()
    check.menu("File", "Close map")
    expect(page.get_by_role("heading", name="No contact map open")).to_be_visible()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("url", "api"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--file", default="structural.hict.hdf5")
    parser.add_argument("--fasta", default="structural.fa")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page(viewport={"width": 1440, "height": 1000})
        page.add_init_script("window.__HICT_BENCHMARK_ENABLED__=true")
        configure_test_api(page, args.api)
        check = BrowserCheck(page, args.output)
        page.goto(args.url)
        page.wait_for_function("window.__hictBenchmark")
        for entry in ("tools", "context"):
            for tool in TOOLS:
                check.step(f"link-fasta-{entry}-{tool}", lambda: fasta_handoff(page, check, args, tool, entry))
        browser.close()


if __name__ == "__main__":
    main()
