#!/usr/bin/env python3
"""Verify the built WebUI metadata, citation and guide entry in a fresh browser."""

from sequence_browser_harness import BrowserCheck, configure_test_api
import argparse
import json
from pathlib import Path
import re
from playwright.sync_api import sync_playwright


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("url", "api", "output", "webui-version", "webui-commit"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument(
        "--file", help="Optional disposable map to verify workspace preservation"
    )
    args = parser.parse_args()
    output = Path(args.output)
    output.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(headless=True)
        context = browser.new_context(viewport={"width": 1440, "height": 1000})
        context.grant_permissions(["clipboard-read", "clipboard-write"], origin=args.url.rstrip("/"))
        page = context.new_page()
        page.add_init_script("window.__HICT_BENCHMARK_ENABLED__=true")
        check = BrowserCheck(page, output, writable_picker=False)
        configure_test_api(page, args.api)
        response = context.request.get(args.api.rstrip("/") + "/version")
        assert response.ok, response.status
        api_versions = response.json()
        assert api_versions.get("webuiVersion") == args.webui_version, api_versions

        page.goto(args.url)
        assembly_before = None
        if args.file:
            page.wait_for_function("window.__hictBenchmark")
            page.evaluate(
                "async a=>{await window.__hictBenchmark.open(a.file,a.api)}", vars(args)
            )
            assembly_before = page.evaluate(
                "async ()=>(await window.__hictBenchmark.manager().networkManager.requestManager.getSessionSnapshot(true)).primary.agpSha256"
            )
        page.get_by_role("link", name="Help", exact=True).click()
        page.get_by_role("link", name="User guide and shortcuts…", exact=True).click()
        guide = page.get_by_role("dialog", name="User guide and shortcuts")
        guide.get_by_role("heading", name="Keyboard and pointer actions", exact=True).wait_for()
        page.screenshot(path=str(output / "user-guide.png"))
        guide.get_by_role("button", name="Close", exact=True).click()
        guide_href = "./docs/user-guide.md"
        page.get_by_role("link", name="Help", exact=True).click()
        page.get_by_role("link", name="About HiCT…", exact=True).click()
        dialog = page.get_by_role("dialog", name="About HiCT")
        dialog.get_by_role("heading", name="How to cite", exact=True).wait_for()
        page.wait_for_function("""() => {
            const text = document.querySelector('.about-versions')?.textContent ?? '';
            return text.length > 0 && !text.includes('loading');
        }""")
        versions = dialog.locator(".about-versions").inner_text()
        assert f"WebUI revision: {args.webui_commit}" in versions.splitlines(), versions
        assert f"WebUI: {args.webui_version}" not in versions, versions
        assert "unknown" not in versions and "loading" not in versions, versions
        citation = dialog.locator(".how-to-cite").inner_text()
        assert api_versions["version"] in citation and api_versions["backendRevision"] in citation and args.webui_commit in citation
        assert "Serdiukov" in citation and "Zamyatin" in citation
        dialog.get_by_role("button", name="Copy citation", exact=True).click()
        copied = page.evaluate("() => navigator.clipboard.readText()")
        for part in (api_versions["version"], api_versions["backendRevision"], args.webui_commit):
            assert part in copied, copied
        machine = context.request.get(args.url.rstrip("/") + "/docs/CITATION.cff")
        assert machine.ok and f"version: '{api_versions['version']}'" in machine.text()
        assert (
            dialog.get_by_role("link", name="Machine-readable software citation")
            .get_attribute("href")
            .endswith("/CITATION.cff")
        )
        contacts = dialog.locator('a[href^="mailto:"]')
        assert contacts.count() == 4
        mail_targets = []
        for contact in contacts.all():
            address = contact.inner_text().strip()
            assert contact.get_attribute("href") == "mailto:" + address
            mail_targets.append(address)
        page.screenshot(path=str(output / "about-citation.png"))
        dialog.get_by_role("button", name="Attribution", exact=True).click()
        attribution = dialog.locator(".attribution-panel").inner_text()
        for tool in ("hictk", "BLAST", "minimap2"):
            assert tool.lower() in attribution.lower(), tool
        assert "MIT" in attribution
        dois = {
            "https://doi.org/10.1093/bioinformatics/btae408",
            "https://doi.org/10.1093/bioinformatics/bty191",
            "https://doi.org/10.1093/bioinformatics/btag083",
            "https://doi.org/10.1093/bioinformatics/btae493",
            "https://doi.org/10.1002/imt2.191",
            "https://doi.org/10.1186/1471-2105-10-421",
        }
        links = dialog.locator('.attribution-panel a[href^="https://doi.org/"]')
        assert {link.get_attribute("href") for link in links.all()} == dois
        for link in links.all():
            assert link.get_attribute("target") == "_blank"
            assert "noopener" in link.get_attribute("rel").split()
        for runtime in ("electron", "tauri"):
            page.evaluate("""runtime => {
                window.clickedDOIs = [];
                delete window.hictDesktop;
                delete window.__TAURI__;
                if (runtime === "electron") {
                    window.hictDesktop = {openCitation: async url => window.clickedDOIs.push(url)};
                } else {
                    window.__TAURI__ = {core: {invoke: async (command, {url}) => {
                        if (command !== "plugin:opener|open_url") throw Error(command);
                        window.clickedDOIs.push(url);
                    }}};
                }
            }""", runtime)
            for link in links.all():
                link.press("Enter")
            assert set(page.evaluate("window.clickedDOIs")) == dois, runtime
        page.evaluate("delete window.__TAURI__")
        page.screenshot(path=str(output / "about-attribution.png"))
        dialog.get_by_role("button", name="Changelog", exact=True).click()
        changelog = context.request.get(args.api.rstrip("/") + "/changelog")
        assert changelog.ok, changelog.text()
        heading = re.search(r"^## (.+)$", changelog.json()["text"], re.MULTILINE)
        assert heading, changelog.text()
        dialog.locator(".about-changelog").get_by_role(
            "heading", name=heading.group(1), exact=True
        ).wait_for()
        page.screenshot(path=str(output / "about-changelog.png"))
        dialog.get_by_role("button", name="About", exact=True).click()
        assert dialog.locator(".about-versions").inner_text() == versions
        if assembly_before:
            assembly_after = page.evaluate(
                "async ()=>(await window.__hictBenchmark.manager().networkManager.requestManager.getSessionSnapshot(true)).primary.agpSha256"
            )
            assert assembly_after == assembly_before

        assert not check.errors, check.errors
        (output / "results.json").write_text(
            json.dumps(
                {
                    "versions": versions,
                    "apiVersions": api_versions,
                    "citation": copied,
                    "dois": sorted(dois),
                    "guide": guide_href,
                    "mailTargets": mail_targets,
                    "tabs": ["About", "Attribution", "Changelog"],
                    "workspaceAgpSha256": assembly_before,
                    "errors": check.errors,
                },
                indent=2,
            )
        )
        browser.close()


if __name__ == "__main__":
    main()
