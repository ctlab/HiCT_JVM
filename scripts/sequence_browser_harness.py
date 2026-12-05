"""Owned local server and explicit UI actions for sequence lifecycle acceptance."""

import json
import hashlib
import tempfile
import os
from pathlib import Path
import re
import signal
import socket
import subprocess
import sys
import time
from urllib.parse import urlsplit
from urllib.request import Request, urlopen


class HictTestServer:
    def __init__(self, jar, data, log, *, environment=None):
        self.jar = Path(jar).resolve()
        self.data = Path(data).resolve()
        self.log = Path(log).resolve()
        self.process = None
        self.stream = None
        self.artifact = None
        self.environment = environment or {}

    def __enter__(self):
        with socket.socket() as reservation:
            reservation.bind(("127.0.0.1", 0))
            port = reservation.getsockname()[1]
        self.url = f"http://127.0.0.1:{port}"
        environment = {
            **os.environ,
            "HICT_DATA_DIR": str(self.data),
            "DATA_DIR": str(self.data),
            "PROCESSED_DIR": str(self.log.parent / "processed"),
            "VXPORT": str(port),
            "HICT_BIND_HOST": "127.0.0.1",
            "SERVE_WEBUI": "false",
            **self.environment,
        }
        self.artifact = self._snapshot_artifact()
        try:
            self.stream = self.log.open("w")
            self.process = subprocess.Popen(
                ["java", "-Xmx2g", "-jar", str(self.artifact), "start-server", "--serve-webui=false"],
                cwd=self.log.parent,
                env=environment,
                stdout=self.stream,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                if self.process.poll() is not None:
                    raise RuntimeError(f"Server exited during startup, see {self.log}")
                try:
                    self.http("/version")
                    return self
                except OSError:
                    time.sleep(0.1)
            raise TimeoutError(f"Server startup timed out, see {self.log}")
        except BaseException:
            self.__exit__(None, None, None)
            raise

    def _snapshot_artifact(self):
        # Never execute a JAR that a later build can overwrite underneath the JVM.
        before = self.jar.stat()
        digest = hashlib.sha256()
        with tempfile.NamedTemporaryFile(prefix=".hict-test-server-", suffix=".jar",
                                         dir=self.log.parent, delete=False) as target:
            artifact = Path(target.name)
            try:
                with self.jar.open("rb") as source:
                    while block := source.read(1024 * 1024):
                        target.write(block)
                        digest.update(block)
                after = self.jar.stat()
                if (before.st_ino, before.st_size, before.st_mtime_ns) != (after.st_ino, after.st_size, after.st_mtime_ns):
                    raise RuntimeError("Server artifact changed while copying; finish the build before launching acceptance")
                self.log.with_suffix(".artifact.sha256").write_text(digest.hexdigest()+"  "+self.jar.name+"\n")
            except BaseException:
                artifact.unlink(missing_ok=True)
                raise
        return artifact

    def http(self, path, payload=None):
        body = None if payload is None else json.dumps(payload).encode()
        request = Request(
            self.url + path, data=body, headers={"Content-Type": "application/json"}
        )
        with urlopen(request, timeout=60) as response:
            return response.read()

    def __exit__(self, *_):
        if self.process is not None and self.process.poll() is None:
            os.killpg(self.process.pid, signal.SIGTERM)
            try:
                self.process.wait(timeout=20)
            except subprocess.TimeoutExpired:
                os.killpg(self.process.pid, signal.SIGKILL)
                self.process.wait(timeout=10)
        if self.stream is not None:
            self.stream.close()
        if self.artifact is not None:
            self.artifact.unlink(missing_ok=True)


def configure_test_api(target, address, *, auto_attach=False):
    """Select the disposable API and preserve explicit fixture setup unless testing auto-attach."""
    endpoint = json.dumps(address)
    opt_out = "" if auto_attach else "if (!url.searchParams.has('attach')) url.searchParams.set('attach', '0');"
    target.add_init_script(f"""(() => {{
        if (window !== window.top || !/^https?:$/.test(location.protocol)) return;
        const url = new URL(location.href);
        if (url.pathname === '/api/v1' || url.pathname.startsWith('/api/v1/')) return;
        if (location.origin !== new URL({endpoint}).origin) url.searchParams.set('api', {endpoint});
        {opt_out}
        history.replaceState(history.state, '', url);
    }})();""")


def install_download_picker(page):
    """Provide a writable browser save picker backed by observable downloads."""
    page.add_init_script('''(() => {
      window.showOpenFilePicker=undefined;
      window.showSaveFilePicker=async options=>{
        let content;
        return {name:options.suggestedName,
          getFile:async()=>new File([content],options.suggestedName,{type:content.type}),
          createWritable:async()=>{const chunks=[];return {write:async chunk=>{
            // Snapshot the bytes before resolving, as a completed file write does.
            // The exporter can reuse or transfer a stream buffer on its next read.
            chunks.push(chunk instanceof Blob ? chunk : new Blob([chunk]));
          },close:async()=>{
            content=new Blob(chunks,{type:chunks[0]?.type||'text/plain'});
            const a=document.createElement('a'),url=URL.createObjectURL(content);
            a.href=url;a.download=options.suggestedName;a.click();setTimeout(()=>URL.revokeObjectURL(url),1000);
          },abort:async()=>{}};}};
      };
    })();''')


def standalone_update_status_unavailable(response):
    return (response.status == 404 and response.request.method == "GET"
            and urlsplit(response.url).path == "/update/status")


def standalone_update_status_console_error(message):
    return urlsplit(message.location.get("url", "")).path == "/update/status" and "404" in message.text


class BrowserCheck:
    def __init__(self, page, output, *, writable_picker=True):
        # Normal map/sequence checks use a writable picker backed by browser downloads.
        # File-destination acceptance overrides it to exercise cancel/failure/fallback paths.
        if writable_picker:
            install_download_picker(page)
        self.page = page
        self.output = Path(output)
        self.rows = []
        self.errors = []
        page.add_init_script("""window.addEventListener('unhandledrejection', event => {
            console.error('Unhandled promise in browser acceptance check', event.reason);
        });""")
        page.on("pageerror", lambda error: self.errors.append(str(error)))
        page.on("console", self.report_console)
        page.on("requestfailed", lambda request: self.report_request_failure(request, request.failure))
        page.on("response", lambda response: (
            self.report_request_failure(response.request, f"HTTP {response.status}")
            if response.status >= 400 else None
        ))

    @staticmethod
    def report_request_failure(request, detail):
        print(f"Browser request failed: {request.method} {request.url} ({detail})", file=sys.stderr, flush=True)

    def report_console(self, message):
        if message.type != "error":
            return
        # Standalone test servers report that the Launcher update bridge is unavailable.
        if standalone_update_status_console_error(message):
            return
        self.errors.append(message.text)

    def menu(self, menu, action):
        if menu == "Selection":
            # The ribbon button also displays the active entity or region summary.
            trigger = self.page.locator(".header-ribbon button.selection-label")
        else:
            trigger = self.page.get_by_role("link", name=menu, exact=True).or_(
                self.page.get_by_role("button", name=menu, exact=True)
            )
        trigger.click()
        options = trigger.locator("..")
        target = options.get_by_role("link", name=action, exact=True)
        for role in ("button", "menuitemradio", "menuitemcheckbox"):
            target = target.or_(options.get_by_role(role, name=action, exact=True))
        target.click()
        if (menu, action) == ("File", "Join running session"):
            self.page.get_by_role("dialog", name=action, exact=True).get_by_role(
                "button", name="Connect", exact=True
            ).click()

    def advanced(self):
        for toggle in self.page.locator(
            '[role="dialog"]:visible details.hict-advanced:not([open]) > summary:visible'
        ).all():
            toggle.click()

    def layer_row(self, filename):
        panel = self.page.get_by_role("region", name="Layers", exact=True)
        return panel.get_by_role("option").filter(has=self.page.get_by_title(filename, exact=True))

    def add_layer(self, filename, *, dotplot=False):
        panel = self.page.get_by_role("region", name="Layers", exact=True)
        panel.get_by_role("button", name="Add", exact=True).click()
        action = "Open dotplot file…" if dotplot else "Contact map (.hict.hdf5, .mcool, .cool)…"
        panel.get_by_role("button", name=action, exact=True).click()
        picker = self.page.get_by_role("dialog").last
        with self.page.expect_response("**/sources/attach") as response:
            picker.locator(".file-name-cell").get_by_text(filename, exact=True).dblclick()
        return response.value

    def track_picker(self):
        self.page.get_by_role("button", name="Add tracks…", exact=True).click()
        return self.page.get_by_role("dialog", name="Add tracks", exact=True)

    def pick_track_file(self, filename):
        picker = self.track_picker()
        picker.locator(".file-name-cell").get_by_text(filename, exact=True).dblclick()
        picker.wait_for(state="hidden")

    def track_row(self, name):
        return self.page.get_by_role("group", name="Track " + name, exact=True)

    def rename_track(self, old, new):
        row = self.track_row(old)
        row.press("F2")
        field = row.get_by_role("textbox", name="Track name for " + old, exact=True)
        field.fill(new)
        field.press("Enter")
        self.track_row(new).wait_for()

    def weights_dialog(self):
        self.page.get_by_role("button", name="Add weights…", exact=True).click()
        return self.page.get_by_role("dialog", name="Add normalization weights", exact=True)

    def choose_file(self, filename):
        dialog = self.page.locator(".modal.show").last
        table_cell = dialog.locator(".file-name-cell").get_by_text(filename, exact=True)
        if table_cell.count():
            table_cell.click()
        else:
            dialog.locator("span[title]").filter(
                has_text=re.compile("^" + re.escape(filename) + "$")
            ).click()

    def settle(self):
        self.page.locator(".open-progress-modal").wait_for(state="hidden")
        self.page.evaluate("""() => {
            const manager=window.__hictBenchmark.manager();
            if(manager){manager.getMap().on('rendercomplete',()=>{});manager.getMap().renderSync();}
        }""")
        self.page.wait_for_function("""() => {
            const manager=window.__hictBenchmark.manager();
            if(!manager)return true;
            const map=manager.getMap();
            if(!map.getView().getAnimating() && map.tileQueue_.getTilesLoading()===0 && map.tileQueue_.getCount()===0)map.renderSync();
            return !map.getView().getAnimating() && map.renderComplete_
                && map.tileQueue_.getTilesLoading()===0 && map.tileQueue_.getCount()===0;
        }""")
        self.page.wait_for_timeout(300)

    def select_range(self, region=True):
        self.page.evaluate("""() => {
            const manager=window.__hictBenchmark.manager();
            manager.eventManager.resetSelection();
            manager.viewAndLayersManager.fitViewToActiveExtent();
        }""")
        self.settle()
        points = self.page.evaluate("""() => {
            const manager=window.__hictBenchmark.manager(),layers=manager.viewAndLayersManager;
            const holder=manager.contigDimensionHolder,d=layers.currentViewState.resolutionDesciptor;
            const rect=manager.getMap().getViewport().getBoundingClientRect();
            return [.25,.65].map(fraction=>{
                const bp=holder.contigDescriptors[0].contigLengthBp*fraction;
                const px=holder.getFractionalPxOfBp(bp,d.bpResolution)*d.pixelResolution;
                const point=manager.getMap().getPixelFromCoordinate([px,-px]);
                return [rect.left+point[0],rect.top+point[1]];
            });
        }""")
        modifier = "Control" if region else "Shift"
        self.page.keyboard.down(modifier)
        self.page.mouse.move(*points[0])
        self.page.mouse.down()
        self.page.mouse.move(*points[1], steps=12)
        self.page.mouse.up()
        self.page.keyboard.up(modifier)
        self.page.wait_for_function(
            "window.__hictBenchmark.manager().viewAndLayersManager.currentViewState.selectionBorders.leftBP!==undefined" if region else
            "window.__hictBenchmark.manager().viewAndLayersManager.currentViewState.selectedContigIds.length>0"
        )

    def reverse(self):
        self.select_range(region=False)
        with self.page.expect_response("**/reverse_selection_range") as response:
            self.page.get_by_role(
                "button", name="Reverse Selection", exact=True
            ).click()
        assert response.value.ok, response.value.text()

    def step(self, name, action):
        try:
            action()
            self.settle()
            assert not self.errors, self.errors
            self.page.screenshot(path=str(self.output / (name + ".png")))
            self.rows.append({"test": name, "status": "passed"})
            print("Passed", name, flush=True)
        except BaseException as failure:
            self.rows.append({"test": name, "status": "failed", "error": str(failure)})
            self.page.screenshot(path=str(self.output / (name + "-failed.png")))
            raise
