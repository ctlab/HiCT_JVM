#!/usr/bin/env python3
"""Exercise tools opened from the ribbon and the assembly context menu."""

import argparse
import base64
from io import BytesIO
import json
from pathlib import Path
import random
import re

from PIL import Image
from playwright.sync_api import expect, sync_playwright
from sequence_browser_harness import BrowserCheck, configure_test_api


TOOLS = {
    "dotplot": ("Dotplot from current assembly…", "Dotplot of region…", "Dotplot from current assembly"),
    "moddotplot": ("ModDotPlot…", "ModDotPlot of region…", "ModDotPlot"),
    "search": ("Find sequences in linked FASTA…", "Find sequences in region…", "Find sequences"),
}


def map_points(page, points):
    return page.evaluate("""points => {
        const m = window.__hictBenchmark.manager();
        const grid = m.viewAndLayersManager.currentViewState.resolutionDesciptor;
        const pixel = bp => m.contigDimensionHolder.getFractionalPxOfBp(bp, grid.bpResolution)
            * grid.pixelResolution;
        const map = m.getMap();
        const viewport = map.getViewport().getBoundingClientRect();
        return points.map(([row, column]) => {
            const point = map.getPixelFromCoordinate([pixel(column), -pixel(row)]);
            return [viewport.left + point[0], viewport.top + point[1]];
        });
    }""", points)


def open_tool(page, check, tool, entry):
    tools_action, context_action, title = TOOLS[tool]
    if entry == "tools":
        check.menu("Tools", tools_action)
    else:
        region = page.evaluate("window.__hictBenchmark.manager().viewAndLayersManager.getRegionBounds()")
        row = (region["rowStart"] + region["rowEnd"]) / 2
        column = (region["columnStart"] + region["columnEnd"]) / 2
        page.mouse.click(*map_points(page, [(row, column)])[0], button="right")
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


def continue_dotplot(page, check, args, tool, entry):
    page.evaluate("({ file, api }) => window.__hictBenchmark.open(file, api, 'regions.fa')", {
        "file": args.file, "api": args.api,
    })
    check.settle()
    page.evaluate("""() => window.__hictBenchmark.manager().viewAndLayersManager.setRegionBounds({
        rowStart: 25000, rowEnd: 150000, columnStart: 25000, columnEnd: 150000
    })""")
    dialog = open_tool(page, check, tool, entry)
    dialog.get_by_label("Finest detail", exact=True).select_option("custom")
    sizes = dialog.locator("#sequence-overlay-resolutions")
    sizes.fill("400, 800")
    continuation = dialog.get_by_role("button", name="Generate another region", exact=True)
    generate = dialog.get_by_role("button", name="Generate", exact=True)

    def submit(index):
        with page.expect_response(f"**/sequence/{tool}/jobs") as request:
            generate.click(timeout=45_000)
        response = request.value
        assert response.ok, response.text()
        options = response.request.post_data_json
        assert options["mergeCompatible"] and options["resolutions"] == [400, 800], options
        expect(dialog.get_by_text(f"Added region {index}", exact=False)).to_be_visible(timeout=90_000)
        return response.json()["jobId"], options["region"]

    # Use a DOM marker to detect a close-and-reopen implementation.
    dialog.evaluate("dialog => dialog.dataset.continuity = 'original'")
    first_job, first_region = submit(1)
    continuation.click()
    expect(dialog).to_have_attribute("data-continuity", "original")
    expect(dialog).to_have_attribute("aria-modal", "false")
    expect(dialog.get_by_text("1 region (", exact=False)).to_be_visible()
    expect(sizes).to_have_value("400, 800")

    page.evaluate("window.__hictBenchmark.manager().eventManager.resetSelection()")
    expect(generate).to_be_disabled()
    expect(generate).to_have_attribute("title", "Select a region on the map")
    region_field = dialog.locator("#moddotplot-scope")
    expect(region_field).to_have_text("Select a region on the map")

    start, end = map_points(page, [(190000, 190000), (350000, 350000)])
    page.keyboard.down("Control")
    page.mouse.move(*start)
    page.mouse.down()
    page.mouse.move(*end, steps=10)
    page.mouse.up()
    page.keyboard.up("Control")
    expect(region_field).to_contain_text("Selected region")
    dialog.screenshot(path=str(check.output / f"{tool}-{entry}-next-region.png"))
    second_job, second_region = submit(2)
    expect(dialog).to_have_attribute("data-continuity", "original")
    expect(continuation).to_be_enabled()
    dialog.screenshot(path=str(check.output / f"{tool}-{entry}-finished.png"))
    assert first_region["columnEnd"] < second_region["columnStart"], (first_region, second_region)

    jobs = page.request.post(f"{args.api}/sequence/jobs/list", data={}).json()
    summary = {job["jobId"]: job["resultSet"] for job in jobs if job["jobId"] in (first_job, second_job)}
    assert summary[first_job]["id"] == summary[second_job]["id"], summary
    assert summary[second_job]["regionCount"] == 2, summary
    (check.output / f"{tool}-{entry}-results.json").write_text(json.dumps(summary, indent=2))
    # The result outlines must belong to the same registered layer.
    result = next(item for item in page.request.post(f"{args.api}/sequence/overlays/list", data={}).json()
                  if item["id"] == summary[second_job]["id"])
    assert result["shown"] and len(result["regions"]) == 2, result
    layer = result["layerId"]
    for index, region in enumerate((first_region, second_region), 1):
        expect(page.locator(f'.dotplot-region-outlines [data-layer="{layer}"][data-region="{index}"] rect')).to_be_visible()
        # Sample a native tile that intersects only this region.
        size = 256
        tile = (region["columnStart"] + 40_000) // (400 * size)
        response = page.request.get(f"{args.api}/get_tile?source={layer}&bpResolution=400"
                                    f"&row={tile}&col={tile}&tile_size={size}&format=JSON_PNG_WITH_RANGES"
                                    "&half=full&version=0")
        assert response.ok, response.text()
        png = base64.b64decode(response.json()["image"].split(",", 1)[1])
        with Image.open(BytesIO(png)) as image:
            assert image.convert("RGBA").getchannel("A").getextrema()[1] > 0, (tool, index, tile)
    page.keyboard.press("Escape")
    expect(dialog).to_be_hidden()
    check.menu("File", "Close map")
    expect(page.get_by_role("heading", name="No contact map open")).to_be_visible()


def write_region_fixture(path):
    generator = random.Random(705)
    def dna(size):
        return "".join(generator.choices("ACGT", k=size))

    # Repeated segments produce alignment counts away from the diagonal.
    repeat = dna(5_000)
    with path.open("w") as fasta:
        for name in ("one", "two", "three", "four"):
            fasta.write(f">{name}\n")
            for _ in range(20):
                fasta.write(repeat + dna(15_000) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("url", "api"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--file", default="structural.hict.hdf5")
    parser.add_argument("--fasta", default="structural.fa")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--case", choices=("link", "continue"))
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    if args.case != "link":
        write_region_fixture(args.data_dir / "regions.fa")
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page(viewport={"width": 1440, "height": 1000})
        page.add_init_script("window.__HICT_BENCHMARK_ENABLED__=true")
        configure_test_api(page, args.api)
        check = BrowserCheck(page, args.output)
        page.goto(args.url)
        page.wait_for_function("window.__hictBenchmark")
        if args.case != "continue":
            for entry in ("tools", "context"):
                for tool in TOOLS:
                    check.step(f"link-fasta-{entry}-{tool}", lambda: fasta_handoff(page, check, args, tool, entry))
        if args.case != "link":
            for tool, entry in (("dotplot", "tools"), ("moddotplot", "context")):
                check.step(f"continue-{entry}-{tool}", lambda: continue_dotplot(page, check, args, tool, entry))
        browser.close()


if __name__ == "__main__":
    main()
