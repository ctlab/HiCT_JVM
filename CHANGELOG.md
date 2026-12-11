# HiCT Changelog

## Unreleased

- Carry renamed contigs in standard AGP comments, restore them on import, and offer a matching FASTA for renamed AGP components.

- Suggest reusable dotplot filenames, browse for destinations, and accept absolute paths inside the data folder.
- Preserve reusable dotplot copies when cleaning superseded managed overlays.

- Compare the same queued tile requests across a packaged reversal while retaining the actual network request counts.

- Allow the packaged Windows reversal and zero-bin redo checks to finish on slower hosted runners.

- Identify the existing contig or scaffold and its coordinates when a rename uses a name already in the assembly.

- Allow the Intel macOS Java check to complete on slower hosted runners.

- Check that signed BigWig bars share one zero and transpose exactly between axes.

- Draw vertical signal tracks from the map-facing zero and preserve their orientation in SVG, PNG and PDF exports.

- Start workers from the running Java installation when macOS omits the process command.

- Warm both layouts before measuring packaged reversal performance.

- Preserve contig names across AGP reloads and recover obsolete name overrides when saving or opening sessions.

- Retry the hosted Apple Silicon updater check after a GitHub API rate limit.

- Qualify the Development packages and verify signed updates from R10, including the installed Windows and Linux Go back actions.

- Avoid repainting unchanged map rulers during navigation and verify figure export after the fresh capture completes.

- Skip damaged BAM blocks, show the affected range, and keep healthy coverage available on both sides when the index provides a safe restart point.

- Prepare saved coverage tracks on session restore, preserve the map's selected weights, and verify wizard recovery from a killed track worker.

- Run the Launcher layout checks in a separate process for each theme and display scale.

- Clear stale FASTA letters on assembly edits and verify the freshly rendered letters during undo and redo.

- Verify exported figure metadata after square-root coverage has finished and its weights are active.

- Verify that a crashed converter reports the worker exit code, peak memory and log path and leaves the server running.

- Run track preparation, conversions, FASTA indexing and dotplot jobs in memory-limited worker processes with progress and cancellation.

- Check AGP files before editing the assembly, explain format repairs and map mismatches, and allow a consistent layout to be applied after explicit approval to skip damaged rows.

- Retry detaching a busy temporary disk in the macOS installer check.

- Check that the example wizard's accessible remove label uses the selected track's name.

- Remove and replace optional FASTA, assembly and track files in Open with options using the keyboard or mouse.

- Cache ruler dimensions between workspace resizes to avoid synchronous layout reads during map navigation.

- Explain when hictk is unavailable during wizard conversion and check pipeline keyboard navigation after the controls finish loading.

- Open the converted map before applying optional files, report each result with recovery actions, and offer to reuse the saved conversion.

- Authenticate the pinned WebUI checkout in hosted builds to avoid anonymous Git failures during packaging.

- Verify every visible map tile after a Shown switch, including when the browser caches placeholders beyond the assembly.

- Keep map tiles complete when switching between Full, Above and Below, and synchronize Shown across attached windows.

- Retry temporary Git failures while building the pinned WebUI revision.

- Skip damaged BigWig blocks, mark affected track ranges, and report the damage while healthy data stays visible.

- Draw large BigWig tracks from their indexed zoom summaries and keep memory bounded when querying dense tracks.

- Refresh tiles, histograms, and statistics after a pipeline changes signal values, including in another window.

- Drive the signed Windows Launcher's actual command line in the update test and retry Apple Silicon qualification after a GitHub API rate limit.

- Inspect the Windows installer test folder after restoring its permissions to verify that failed unpacking left it empty.

- Verify the documented installer commands and the signed installed and portable update through the previous Windows Launcher.

- Refresh colour changes when an older workspace resumes and offer a reload if it loses its connection.

- Publish signed one-line installers at the Development download URLs and verify the documented commands on each supported platform.

- Keep letter-scale alignment lines within each scaffold while allowing lines across contig joins in a scaffold.

- Unpack portable installers into versioned subfolders, explain failures with recovery steps, and keep verified packages when extraction fails.

- Wait for the Windows portable EXE in the post-upload smoke check and report its actual exit code and diagnostics.

- Draw updater step icons so the check mark and failure cross stay visible with the Windows system font.

- Use the package's extracted toolchain for converter release checks, matching the Launcher and avoiding repeated extraction in converter children.

- Wait for each Windows portable and installed package command to finish before checking its exit status and removing the test runtime.

- Resolve the same locked CISD Base dependency from a checksum-pinned JHDF5 source revision when building release packages.

- Measure the Launcher's initial bounds before creating its native window, keeping it within the active display's work area.

- Test clean and edited desktop window close through the wrapper's own startup and verify that both leave the exact live session open.

- Qualify installed and portable updates and rollback from the previous Development release alongside the Windows fixes and autosave recovery.

- Keep long Windows install paths and the OneDrive warning readable in the installer.

- Offer per-user and administrator-approved Windows installs, choose a local data folder when OneDrive syncs Documents, and expose both folders in the Launcher.

- Show every Launcher update step with live progress, a retry on failure and a server startup confirmation.

- Keep browser fixture options out of links to the API documentation.

- Show numeric 1D track ranges and exact hover values on the map and in figure axes, and read signed bedGraph signals.

- Size the Launcher from the visible status panel when no crash recovery is needed.

- Accept Windows line endings in the installed Launcher's version marker and report the startup dialog text in CI.

- Autosave the working session on the server and restore the exact assembly, layers, tracks and view after a crash.

- Reopen HiCT in the running session automatically, with a Launcher setting and a manual retry if attaching fails.

- Close Electron and Tauri windows with a session-aware prompt and let the Launcher save edits before stopping the server.

- Run the packaged Windows gate against the current weighted Cooler import regression.

- Use the new HiCT app icons in all launchers and share one Windows taskbar identity.

- Skip contact-weight coverage on identity and alignment maps.

- Open the Windows Launcher without a console window, with visible portable extraction and CLI output in the calling terminal.

- Verify the fresh Launcher fits within 90% of the work area at all four display scales.

- Keep Map Info and automatic FASTA alignment visible without overlapping at high display scales.

- Wrap Launcher map and update text without truncation and verify the main window at four Windows display scales.

- Report requested and used conversion threads, explain CPU limits and retain peak task reservations in the Jobs panel and conversion log.

- Show temporary disk space separately in every Dotplot and ModDotPlot estimate.

- Preserve the source Cooler weights and show raw contacts when generated weights fail or the weighted viewport is blank.

- Update edited-join notices and Regenerate scopes after assembly edits and history changes in attached windows.

- Regenerate Dotplot and ModDotPlot only in the original selected pieces after assembly edits.

- Keep Reverse Selection help available without a delayed popover during assembly edits.

- Verify signed Development updates on Linux, Windows and Apple Silicon for the Part K release.

- Include the reference BAM depth and log-scale guidance in the track settings row.

- Measure software-rendered reversal against unchanged budgets and capture CPU profiles in a separate trial.

- Exercise the 1D tracks manager header dismissal and focus restoration in the browser menu checks.

- Wait for session restoration before measuring exact letter-scale geometry in packaged Chromium.

- Add tracks in batches with per-file progress and errors, explicit weights, inline styling and undoable removal.
- Size Launcher Settings to the display and explain changed, locked and restart-required settings.

- Explain which selected contigs are hidden at the current zoom in the map, ruler and plot dialogs.

- Mark disrupted sequence search hits and hits near edited joins with an explanation on hover.

- Validate the axis-dependent FASTA menu title in the Chromium selector check.

- Check projected ModDotPlot histogram counts and ruler label spacing at collapsed contigs.

- Add FASTA selection actions for strand-aware copying and opening sequence search with the selected bases.

<!-- Windows updater proof baseline: jvm-sfx-native-3.0.440-ci1-d19b912 -->
<!-- R8 updater R7 baseline: jvm-sfx-native-3.0.483-ci1-0f8d0f3 -->
<!-- R9 updater R8 baseline: jvm-sfx-native-3.0.496-ci1-37de13c -->
<!-- R10 updater R9 baseline: jvm-sfx-native-3.0.524-ci1-e71b45f -->
<!-- R11 updater R10 baseline: jvm-sfx-native-3.0.532-ci1-5aa5361 -->

- Poll tile request counters directly so headless rendering cannot stall the live-colour regression wait.

- Track tile request completion and cancellation inside Chromium for the live-colour regression.

- Collect additional matched tile timings when a browser trial has too few observations in the p95 tail.

- Make packaged live-colour regression checks wait for completed tile requests after every viewport change.

- Exercise the shipped sequence toolchain in the packaged overlay gate and qualify updates from Development 3.0.440.

- Retry the macOS browser dependency install once when its npm registry connection goes idle.

- Skip layout work in empty 1D track panels when panning and zooming.

- Wait for in-flight browser tile requests to finish before measuring live colour gestures.

- Collect more matched tile timings when a zoom draws few new tiles while keeping the existing reversal latency limits.

- Wait for session attachment before testing the detail viewport for layer colours and sequence letters.

- Render the requested letter viewport before sampling glyphs and verify that the intended threshold control captures each timed soak drag.

- Stabilize colour regression checks on the detailed viewport and wait for the minimap tile queue before timing live gestures.

- Check that each timed colour drag in the release soak changes a valid draft before measuring its update on release.

- Attribute reversal tile requests to the viewport that queued them while retaining dispatch timing for diagnosis.

- Exercise both 1D tracks through edits in the release soak and add a signed Apple Silicon Launcher update check.

- Verify live colours against the affected layer's replacement tiles and measure first-tile dispatch from the browser's pointer release.

- Verify hardware-rasterized navigation across edited joins with all three map layers and four tracks.

- Show edited joins on generated overlays and open the existing generation dialog with the captured scope and settings.

- Reattach compatible overlays after cuts within a bin and check map, ruler and track alignment across assembly edits.

- Keep live colour changes in sync across windows and verify that visible Hi-C and ModDotPlot tiles stay drawn.

- Restore the larger default Launcher window on displays where it fits.

- Assert both overlay job logs report worker counts and the reason for a single-worker job.

- Verify the certificate fixture is rejected again after removing its disposable keychain.

- Keep the version and both revisions visible in Launcher About and verify the first-start maps folder on each platform.

- Wrap the Launcher footer and Network messages when space is tight, and reset Settings scroll when switching categories.

- Test trusted SSL certificates in disposable hosted Windows and macOS system stores without interactive prompts.

- Keep the Layers title clear at narrow widths and show concise thresholds with full precision while editing.

- Check packaged Dotplot and ModDotPlot on zero-bin contigs and replay edits against an independent assembly and track oracle.

- Keep sequence ruler glyphs sharp when scrollbars change its width and verify platform certificate stores in CI.

- Explain example download certificate failures and offer a confirmed retry while keeping pinned SHA-256 checks.

- Allow an explicit opt-out for Launcher update signatures while keeping verified HTTPS, checksums and installer verification.

- Keep rejected update files with an .insecure suffix and report their signing key and SHA-256 values.

- Offer a per-check retry when GitHub certificate verification fails and still require signed update manifests and downloads.

- Use system certificates for outbound connections by default and let users choose another trust mode in Launcher Settings.

- Use solid compression for Windows portable packages.

- Show denser FASTA letters at the first readable zoom and keep both rulers sharp on high-DPI displays.

- Link verified software DOIs from the WebUI and Launcher and print them in command-line notices.

- Show the HiCT version, copyright and bundled license locations in the runfile and command-line version notice.

- Render sharp Launcher logos, show copyable build details in About, and honour the configured maps folder on first start.

- Adapt ModDotPlot block sizes to the available CPUs and explain the thread count in both dotplot job logs.

- Estimate dotplot results and temporary space separately using the visible sequence in the selected region.

- Keep selected Launcher versions across updates and start any installed version from Settings.

- Use the primary Hi-C ruler for fine overlays, FASTA letters and tracks. Flag hidden contigs in selections and searches while retaining them in the assembly.

- Build fine Dotplot and ModDotPlot overviews when a native matrix level omits some contigs.

- Wait for secondary square-root coverage weights to finish preparing in the track workspace browser check.

- Redesign the Launcher with labelled Settings and Help, a separate log window, a compact update banner, and layouts scaled to the screen and preferred text size.

- Apply colour and curve changes when an interaction ends. Keep previous tiles visible until the changed layer loads and show Apply for deferred work.

- Save completed keyboard edits with presets and sessions. Keep rendering pipeline changes local until Apply.

- Wrap long Launcher Settings labels and keep tile cache revisions out of saved sessions.

- Keep Compact, Large and Extra large text sizes consistent across platforms and preserve desktop scaling.

- Keep selection and alignment borders within the visible map at fine zoom. Draw separate Dotplot and ModDotPlot outlines when an assembly edit splits a region.

- Add arrow-key navigation to the layer list, improve contrast on the selected layer placement button, and match the FASTA button’s accessible name to its visible label.

- Check overlay drawing bounds in all four packaged platforms and profile scaffold reversal with hardware rasterization.

- Verify the tile request budget at every zoom step and check rendered matrix colours independently of the Info overlay at narrow window sizes.

- Check that the automatic alignment layer enables viewport clipping in the WebUI unit suite.

- Reuse prepared coordinate layouts at letter zoom and skip offscreen scaffold projections. Keep ruler canvases allocated while their size stays the same.

- Cut HiDPI tile canvas work while zooming when CSS pixels can represent every matrix sample. Keep full device resolution for smaller cells and figure exports.

- Reuse unchanged map layer canvases as tiles arrive and keep the Launcher Go back dialog within the screen at high display scaling.

- Reverse a contig in place or reverse a scaffold selection from the toolbar, Assembly menu, map context menu or Shift+R while viewing any layer.

- Combine layer colours and tile resolutions with Map Info. Show the current resolution in each Layers row.

- Start the Launcher at Large size and select Compact or Extra large in Settings. Keep main controls and first-run choices visible when display scaling is enabled.

- Verify mixed-grid assembly edits against AGP and profile packaged reversal on a throttled browser at laptop display scaling.

- Qualify the signed Windows update and Go back in installed and portable modes.

- Measure packaged fine-layer reversal over three matched browser runs while keeping the same p95 limits.

- Check layer resolution bounds against the current Info overlay while tile telemetry updates.

- Verify FASTA handoffs and dotplot continuation in browser CI with the real sequence tools.

- Keep plot overviews on shared map resolutions while retaining efficient fine-level zoom.

- Check native dotplot rendering at letter scale during the Linux package soak.

- Prepare optional Authenticode signing for the portable Windows EXE and document how to verify HiCT release signatures.

- Keep Windows update keys verifiable, explain update-check failures in the Launcher and offer the signed EXE to portable EXE users.

- Reduce mixed-resolution dotplot reads at intermediate zooms and keep independently oriented layers aligned at base scale after scaffold edits. Add Help → Save diagnostics… for tile and browser timings.

- Keep each layer’s resolution, tile path and server time readable in Map Info. Move the map legend below the expanded readout when needed.

- Place the colour rail immediately below Lower and Upper and above the histogram for all map layers.

- Generate another region from the same dotplot dialog. Pick the next region on the map while keeping your settings and result-set summary.

- Return to the same Dotplot, ModDotPlot or Find sequences dialog with its selection and settings after linking FASTA or closing the file picker.

- Keep built-in Hi-C presets, zoom scaling and coverage normalization available in named layer settings. Preserve preset drafts during loading and support Escape in the layer pipeline editor.

- Open the matching editor when an existing rendering graph was enabled by the API.

- Preserve the original controls on a standalone map and add Linear and Log2 to the per-layer displayed signal controls.

- Preserve the triangle editor and session format for legacy rendering graphs while keeping per-layer output chains available.

- Document colour maps, per-layer pipeline outputs, layer ordering and the Info readout in the user guide.

- Open layer properties with a gear, drag whole layer rows to reorder them, and inspect each layer’s palette swatch and hovered tile details with Info → Layer resolutions.

- Give every data layer its own rendering pipeline output. Standard controls stay in sync with the sidebar, and custom chains survive session save and reopen.

- Add per-layer histograms, colour curves and editable gradients. New dotplots use Black and ModDotPlot uses Blue–Yellow–Red. Existing session colours are retained.

- Render matching dotplot grids more efficiently after scaffold edits and retain exact landmarks through Undo. Record per-layer tile timing and native read volume.

- Select the bundled generic native-processing library on Apple silicon and report its load error if it cannot be used.

- Verify that conversion cancellation stops the child and leaves no staged output, including when Windows needs longer to release private scratch files.

- Keep FASTA-only and sequence-analysis inputs until their jobs have published, and report temporary-file cleanup independently of the result.

- Publish completed conversions before temporary-file cleanup. On Windows, reuse a versioned native DLL cache, retry locked scratch in the background, and remove retired files on the next start.

- Qualify the packaged converter on Linux, Windows, and both macOS architectures with generated Cooler round trips. Check the pinned Borrelia map in the nightly workflow.

- Show the map Info overlay over visible layers in the layer stack.

- Fit the colour range of an additional contact map at sequence zoom.

- Explain failed assembly requests when the server connection closes and keep their diagnostics available.

- Apply the selected visualization preset's background to the contact map.

- Run standalone browser checks with the SVG renderer and the declared sequence-tool fixture.

- Qualify browser responsiveness on standalone HiCT servers, where the Launcher update status is unavailable.

- Check the four-layer tile request budget after the viewport has settled.

### Install and update

- Retry interrupted Windows shortcut creation and report its failure details.

- Distinguish incomplete downloads from checksum mismatches in both terminal installers.

- Check portable installs for files and HiCT directories in the user profile.

- Report interrupted Windows installer downloads before checking the package checksum.

- Qualify the signed installer in Windows PowerShell 5.1 with its system modules.

- Remove long paths in the per-user Windows installation during deferred uninstall.

- Create missing Windows Start menu and Desktop folders when installing for the current user.

- Trust the first recovery-signed keyring in the Launcher and terminal installers.

- Check on Linux, macOS and Windows that every package and release staging job uses the same resolved version.

- Keep Launcher settings and update status readable when the window is narrow.

- Reject stale Linux runfile unpackers that cannot verify release signatures.

- Compute Development and Stable versions from release tags and prevent older packages from replacing newer releases.

- Show a one-time WebUI notice and About message when the Launcher finds a signed HiCT update.

- Show signed updates in the Launcher, including a choice to save an open map session before restarting.

- Verify Launcher updates before downloading and installing them, keep the previous version, and restore it if the new version fails to start.

- Sign release packages and update manifests when signing is configured and attest the platform packages in GitHub Actions.

- Add verified terminal installers for Linux, macOS and Windows with release selection and per-user shortcuts.

- Let the Launcher choose install or portable mode on first start and manage installed versions and shortcuts in Settings.

- Install HiCT per user on Windows, macOS and Linux, with version switching, shortcuts and uninstall that keeps your data folder.

- Verify ECDSA release signatures with recovery-signed HiCT keyrings across the Launcher and installer toolchains.

#### Start HiCT and connect

- Move Launcher settings into a searchable window with hardware-aware performance presets and inline validation.

- Give the Launcher one Start or Open action, a collapsible log, a copyable address, and a layout that follows system scaling.

- Serve the map viewer and API on one port, with a single Port field in the Launcher and a prefilled server address when joining a running session. Set distinct `VXPORT` and `WEBUI_PORT` values to keep the legacy two-port layout.
- Show the single-port SSH forwarding example in the portable release notes.
- Keep Launcher console logs available after a manual stop or startup failure.
- Continue the running map session from the empty workspace. Fit attached contact maps to their own visible signal, show only applicable controls, and keep the desktop navigation on one row.
- Show the packaged version and WebUI revision in About.
- Show the release and both source revisions in `--version`. Keep runtime libraries and temporary conversion files out of file pickers.
- Add section links to the bundled user guide and keep notifications behind active dialogs.
- Report the JVM and WebUI revisions in local builds and reject stale browser assets or analysis tools when packaging.
- Verify late alignment responses, exact histogram scans and fine dotplot rendering against the packaged browser workspace.
- Check the legacy fine-only overview using the current dotplot result metadata.
- Pin the JHDF5 build with direct HDF5 chunk access and report its version and features at startup.

### Layers

- Apply typed histogram view limits reliably when Enter is pressed.

- Keep approximation provenance visible on its layer and apply sequence overlay presets to the selected result kind without replacing other maps.

- Preserve layer appearance in saved sessions and add an optional layer legend to exported figures.

- Keep generated dotplot results in separate layers and compare two Hi-C maps using their own normalization.

- Manage map and dotplot layers from one panel with ordering, individual colors and settings, an on-map legend and Undo for removal.

- Draw each visible map layer independently with its own placement, opacity and blend mode.

- Attach up to eight map, dotplot and comparison layers and preserve their settings in saved sessions.

### Fixes

- Restore two-source sessions that recorded an empty list of layers.
- Detect the visible contact map when placing a scissors cut.
- Keep visible dotplot resolutions available during zoom down to the sequence scale.
- Preserve saved two-source rendering graphs and their histogram controls when selecting a layer.
- Keep the desktop top bar on one row, with a readable search box and the full source name in the chip tooltip.
- Use a single Continue button for a running map session, and show one copyable Launcher address.
- Refresh the layer controls after attachment and fit each Hi-C map to its own signal. Hide contact controls on dotplot layers.

#### Select and edit assemblies

- Select whole scaffolds with Shift and keep the selected contigs highlighted across edits. Use the contig menu to move one contig.
- Selecting a scaffold followed by short hidden contigs now highlights and edits exactly that scaffold at every zoom level.
- Save and restore isolated coordinate regions and contig selections in sessions.
- Keep the map context menu within nine rows with contig and scaffold submenus, and restore the full map directly after isolating a region.
- Show each visible source's bin size in expanded Info and name the Shift-selection isolation action in the map menu.
- Shorten the selected region's context menu, show the region and contig sizes, and keep Analyse and export within reach in projector-sized windows.
- Group region commands into Edit, Copy, Export and Analyse. Print figures at a chosen width with an adjustable minimum label size.
- Undo and redo from the toolbar, confirm scaffold removal, and link the matching FASTA directly from export guidance.
- Keep assembly edits available while opening tracks or linking FASTA, retain Undo when overlays change, and protect open maps from replacement.
- Reject invalid map edits and file requests without changing the assembly, and refresh tiles after applying an AGP.

#### Move, zoom and navigate tracks

- Keep zoom controls off the map diagonal and make assembly-edge translocation targets easier to click. Show or hide map zoom controls from View.
- Move contigs and scaffolds to either end of the assembly using the outer translocation triangles.
- Verify that keyboard zoom works in both directions while map zoom controls are hidden.
- Zoom the map from 1D tracks by default, or turn on track scrolling in View. Drag the dividers to resize tracks.
- Keep BED feature labels beside their blocks when there is room.
- Render BED coding blocks, UTRs and directional intron chevrons on both axes and in figures, with file colors taking precedence over strand colors.
- Keep 1D tracks within their query limits when jumping to FASTA zoom with a dotplot open.
- Refresh the map after scoped zoom when queued tiles have no active transfers.
- Keep the viewport steady at the finest zoom and leave visualization settings intact when the server rejects a preset.
- Keep every map tool visible in desktop windows and indicate when more tools are below in shorter windows.
- Keep signal scales readable when the track background changes.

#### Use the map ribbon

- Keep search, scope and signal controls in place as the selection changes. Find Selection and Square selection at the end of the left ribbon group.
- Show the full region dimensions in the desktop ribbon while keeping it on one row. Align the empty workspace card and its opening actions.
- Dim Find and Go to along with the other disabled ribbon controls before a map opens.
- Keep the map wider in narrow windows, with expandable map tools and full filenames in Sources.
- Keep the Selection ribbon steady while selecting a region, clarify file-picker labels, and allow Escape to close matrix export.
- Keep Notifications visible in short windows while the editing tools scroll independently.
- Keep the Selection menu accessible in short windows and replace rounded thresholds cleanly when entering exact values.

#### Choose dotplot detail and review estimates

- Choose one finest detail or enter custom sizes for Dotplot and ModDotPlot. Review expected storage and acknowledge large worst cases before generating. Jobs stop if free disk space runs low.
- Browse FASTA files while discovery runs, and generate a standalone ModDotPlot from the Tools menu.
- Show the ModDotPlot storage estimate below the resolution controls. Keep the budget warning and its recovery action together on desktop.
- Align the analysis dialog footers and keep the visualization Apply button visible in short windows.
- Open ModDotPlot and assembly dotplots on the selected rectangle from either menu. If the selected sizes exceed the budget, use coarser sizes that fit.
- Show readable errors with diagnostic details, check for an open map before joining a running session, and show the tool log when dotplot generation fails.

#### Accumulate, save and reopen dotplot results

- Add Dotplot and ModDotPlot regions to compatible results across different levels of detail. Missing regions remain transparent and computed regions follow assembly edits.
- Pass the chosen thread count to the Dotplot aligner while keeping compatible results together across execution settings.
- List dotplot result sets, jump to their regions, and save or reopen complete result files. Region outlines follow assembly edits.

#### Follow matrix conversions

- Import Cooler resolutions in parallel, with memory-budgeted balancing and parallel pyramid generation for compatible resolution lists. Use `--converter-engine legacy` to select the previous importer.
- Add a shared conversion engine with bounded memory, parallel worker stages and direct HDF5 chunk codecs.
- Server conversions run in a separate Java process with their own memory budget, so you can keep browsing the map during an import or export.
- Time individual conversion stages from CLI progress logs and compare the contents and storage settings of two HDF5 outputs with the converter benchmark tools.
- See elapsed time, an estimated time left, and a timestamped log for each conversion. Open a converted map automatically or from the finished job.
- Keep the opening wizard compact, label the current step, and put the primary and optional maps in reading order.
- Put map and session commands first in File, add Open and Save shortcuts, and name the next undo action. Make Advanced visualization settings easier to scan and show the map resolution in base-pair units.
- Keep the replacement map open when a previous Close map request is slow.
- Keep the opening wizard controls in view, clarify menu guidance, and move optional gap and compatibility settings under Advanced.
- Keep everyday dialog controls visible and move detailed options under Advanced. Open maps with optional sequence and layout in three steps, and read the user guide inside HiCT.

#### Work on a light contact map

- Keep the contact map workspace white when the operating system uses a dark theme.
- Keep the empty workspace focused on opening a map, and retain full signal threshold precision while editing rounded values.

#### Reuse square-root coverage and zoom-level colour limits

- Save square-root coverage once per map and reuse colour limits when returning to a zoom level. Manage saved coverage under Processed data.
- Stop repeated coverage-status requests on idle maps while keeping progress updates during normalization.
- Choose square-root coverage independently for each contact map, including when the other source is a ModDotPlot. Sessions restore each source's normalization choice.
- Keep square-root coverage readable when zooming, restore exact contrast limits for each source, and keep zoom controls within the available detail levels.
- Keep whole-map contrast limits when switching visualization sources and requesting a scan immediately.
- Hide contacts near the current assembly diagonal and exclude them from displayed statistics on request. Save the mask with presets, sessions and figures.
- Show the custom rendering toggle only on the Observed tab, where it takes effect.
- Put the Normalization label above its full-width selector and keep Apply visible at desktop window sizes.
- Refresh the threshold fields immediately when a visualization preset changes the signal range.

#### Shape the colour curve

- Draw S-shaped colour curves on the Log slider scale, with an inflection through the control point. Linear curves also retain the interpolation used to create them.
- Drag or use the keyboard on the square histogram endpoints to set colors at and beyond the Lower and Upper limits.

#### Set the histogram view

- Zoom, pan or type a histogram view range independently of the map colours.
- Keep the histogram in place when you grab a colour-curve endpoint.
- Put Slider scale beside Fit levels below the histogram and label the map's value transform Displayed signal.

#### Use bookmarks and keyboard controls

- Show new bookmarks first in Entities and highlight them briefly. Pan the focused, unlocked contact map with arrow keys or Shift+arrows.
- Zoom around the center with +, =, and − while the map has keyboard focus.

#### Windows launch and tool fixes

- Recover from failed FASTA searches and stale export previews. On Windows, handle Unicode paths, shorten deep tool paths, and report failures before server readiness.
- Wait briefly for Windows to release temporary files in the cancellation tests.
- Prefer per-user working folders in the Windows portable launcher and recover when redirected temporary folders are unwritable.
- Preserve Unicode command-line filenames in the Windows EXE and portable ZIP.

#### Open, save and recover

- Open curated datasets from **File → Examples…**. Follow downloads and conversion in Jobs, cancel or retry a stage, and reopen a ready example with its FASTA and recorded source attribution.
- Browse large data folders in the file picker as entries load in pages. Start matrix conversion directly from a selected file or browse conversion folders to select several inputs.
- Convert unordered 4DN pairs with a configurable base bin size and build the map's resolution pyramid.
- Save sessions, FASTA, AGP and figures to a chosen destination. HiCT remembers file choices by purpose and keeps edits available if a write fails. Open sessions from the startup screen or the File menu and export AGP from FASTA-only assemblies.
- Find the active Hi-C map, FASTA and AGP next to Jobs. Stop HiCT returns the Launcher to its Start view and keeps the stopped session’s console available. The packaged Electron interface can reopen locally when its page is unavailable.

#### Select, navigate and edit

- Shift-click or drag to select contigs or scaffolds. Ctrl-drag (⌘-drag on macOS) creates a persistent analysis region. Set its bounds in assembly or contig coordinates, copy the coordinates or a PNG to the clipboard, and export the selected sequence.
- Enter, convert and copy region boundaries in assembly, scaffold or contig coordinates. Choose 1-based inclusive or 0-based half-open coordinates in the region editor.
- Zoom with the wheel from the contact map to FASTA letters while staying anchored at the pointer. Center on a track feature at the current scale or zoom to its span. Hide assembly boundaries in a scoped intersection while retaining selection highlights.
- Search contigs, scaffolds and features from the map toolbar with a clearer search field and Go to control.
- Cut exactly with the scissors at FASTA zoom, by a typed coordinate, or at a GTF/GFF feature edge. HiCT preserves sequence and source contact bins, projects edits to secondary maps, and restores exact cuts when reopening sessions.

#### Render maps and analyse sequences

- Put both visible bin sizes in the main Info overlay and figure notes, including the outgoing level while a finer overlay loads. Keep Apply accessible with both sources open.
- Manage 1D tracks separately from sources and layers. Add a track file or Cooler weights, resize the track panels, and examine signed BigWig values and aligned-base BAM depth.
- Show BED blocks, strand arrows and per-feature colors. Scroll each annotation track independently, and keep annotation density anchored to its source across assembly edits.
- Use the resolution pyramid appropriate to each map when comparing or overlaying sources, including in the minimap.
- Fit the visible signal with the histogram and range handles. Choose O/E colours in the sidebar or Rendering Pipeline. The square-root coverage help explains how a bin's total contacts are counted, and maps remain readable when their Cooler weights are unusable.
- Add and move curve points over the histogram to adjust how HiCT maps signal to color.
- Select FASTA letters to copy an interval or measure a repeat period. Alignment previews show continuous runs, substitutions and indels at base zoom. Search local databases or opt in to NCBI BLAST with query-upload consent and Jobs cancellation.
- Select a ModDotPlot or alignment dotplot resolution range, omit individual resolutions, or enter custom values. Display finer sequence bins as an overlay or in one triangle while the Hi-C map keeps its stored contact resolution.
- Export Cooler files with source counts and weights preserved where available. Sequence-cut rebins are labelled estimates, with their provenance carried forward when reopened.

#### Capture and share figures

- Show Print width and Label size together. Offer larger labels when the smallest text may be unreadable in print.
- Confirm expensive selection exports and clipboard copies with the sampled bin count and figure dimensions.
- Retry failed figure previews with the keyboard, keep export settings in place, and announce when the preview is ready.
- Reduce browser memory use when saving large FASTA and AGP exports.
- Make edited, original and AGP assembly order explicit when exporting a Cooler matrix.
- Preview and export the map, rulers, tracks and ModDotPlot as PNG, SVG or PDF. Compare named snapshots of cuts and scaffolds, set print width, and reopen PNG or SVG inside HiCT.
- Review the dimensions and bin count before rendering a large region. Copy a region as PNG or choose PNG, SVG or PDF from the Export submenu.
- Reproduce the public-data Borrelia editing figure using the pinned inputs, caption, vector artwork and 900-dpi TIFF in the [figure guide](docs/publication/borrelia-editing/README.md).

#### Portable packages

- Extract Linux runfiles with a built-in static unpacker that checks the download without system archive tools.
- Extract macOS runfiles with system tar and support macOS 12.0. ModDotPlot requires macOS 12.3 when the package uses the fallback SciPy build.
- Retry interrupted toolchain downloads and use checksum-verified backup sources when building portable packages.
- Verify the JHDF5 library and native files against the selected release’s SHA-256 hashes before packaging. Builds recover a damaged cached download automatically.
- Put exact operating-system downloads, startup guidance, and a short changelog in each portable release.
- Record map startup and sustained idle CPU separately in the Linux browser check.
- Provide stable Main and Development download links alongside versioned releases.
- Publish each branch preview once all platform files and checksums are verified.
- Reclaim unused native heap pages periodically in the bundled Linux JVM during long sessions.
- Publish branch previews as versioned prereleases with one verified asset set per build.
- Add browser checks for assembly safeguards, export destinations, error feedback, and contrast across zoom levels.
- Linux, Windows and macOS packages include the pinned WebUI and the native tools needed for the supported workflows. Release publication verifies the requested installers and their checksums while keeping the previous downloads available through an interrupted upload.
- Linux launchers use fewer glibc allocation arenas by default, reducing resident memory during repeated map opening and editing.
- Linux launchers start with a smaller Java heap and release idle heap more readily. The existing extra JVM options still take precedence.
- The bundled ModDotPlot uses updated imaging dependencies. Linux retains glibc 2.17 compatibility, and package checks now render real PNG and SVG plots.
- Portable package builds keep the verified BLAST cache when ModDotPlot requirements change.

### Known limitations

- Windows and macOS desktop testing is pending the owner’s run.
- If macOS blocks the ZIP app, verify the checksum and select Open Anyway in Privacy & Security, or use the signed terminal installer when available.
- Updates require release signing. The first automatic update requires two signed releases.
- Packages using the fallback SciPy build require macOS 12.3 for ModDotPlot. The other macOS tools target macOS 12.0.

- Sequence-analysis output goes under `DATA_DIR/processed`.
- Windows re-tests for Unicode input paths, Launcher startup, export preview retry and deeply nested installs are pending the owner's live run (F1, F2, F3, F5 and F8).
- A curve keeps the smoothing of the Slider scale it was created on. Reset curve starts again.
- A dotplot file opens only with the map it was made for.

## 2.0.0

### Release preparation and cleanup

- Enforce navigation timing limits in release checks and verify public-example strand, sequence and matrix-count fidelity.

- Remove Move arrows immediately when cancelling the tool with Escape.

- Render custom graphs built from constants, coordinates or tracks on the primary map grid.

- Keep dialog controls reachable, contain keyboard focus and return focus to the opening menu when dialogs close.

- Scale contact signals by exact resolution ratios, including non-divisible pyramid levels and very large resolutions.

- Start portable Linux packages safely when multiple first launches share the same payload cache.

- Preserve all presets and thresholds when an imported preset file contains an invalid item.

- Export contig and scaffold names through the supported API method for reliable name round trips.

- Navigate to contigs and scaffolds from the sidebar using their actual assembly coordinates at every zoom level.

- Show an empty conversion-job list accurately after all conversions finish.

- Close open menus with Escape and keep the last active map resolution visibly enabled.

- Honor the selected Cooler compression level, including uncompressed interaction data with optional balancing.

- Preserve edited bookmark names through export, import, sidebar changes and saved-session recovery.

- Explain the available Cooler export compression and balancing modes before starting an export.

- Let Escape cancel edits in focused text fields while keeping map-tool cancellation available outside editors.

- Release open maps and their private gzip FASTA indexes when stopping the server, including primary and secondary references.
- Keep normalization choices current when switching resolution levels, including files with balancing weights at only some levels.
- Add a five-minute example quick start, an illustrated installation guide, a user guide with shortcuts and machine-readable software citations.
- Show the built WebUI version and source revision in About, include aggregated third-party notices in portable packages and run the complete JVM regression suite in platform CI.

### Opening and examples

- Preserve AGP strand orientation during matrix imports and require fresh conversion of older cached outputs.
- Add Borrelia Hi-C and yeast Micro-C quick starts with verified matching references and automatic preparation.
- Detect rapid equal-size source changes before reusing conversions and validate FASTA replacements on filesystems without file keys.
- Open native maps directly through a keyboard-accessible file picker. Use Open with options for conversion, secondary inputs and preparation. Tools show their prerequisites while a map is closed.
- Open the small tardigrade example with matching FASTA in three clicks. Cheetah and mosquito examples have verified source hashes, complete conversion and linked-sequence checks. Catalogs preserve provider terms and citations.
- Import `.hic`, `.cool` and `.mcool` files through the bundled native tools. Generate requested pyramids from multiresolution Cooler inputs and validate incompatible assembly layouts before publication.
- Fit the opening color range to visible signal. Mask excluded weighted bins by default and retain a per-file policy. Failed primary, secondary and session opens preserve the working assembly.
- Open plain or gzip FASTA as a sequence-only assembly. Preserve sequence and gaps through optional splitting at N runs and report unusable or duplicate records.

### Assembly editing and sessions

- Reverse, move, split, group, ungroup, rename and mark debris with an edit journal and Undo/Redo. Keep insertion targets current across resolution changes and cancel armed tools with Escape.
- Save and restore assembly edits, native split lineage, tracks, scopes, input references, visualization graphs and view. Validate changed inputs before replacement. Save failures retain the unsaved state and explain their cause.
- Ask before discarding edits during open, close and restore. Preserve text-field Undo behavior and guard editing history against stale clients.
- Preserve viewport centre, zoom and rotation through structural edits. Refresh FASTA, annotation provenance and context menus after edits, Undo/Redo and session restore.
- Preserve AGP component types, inclusive coordinates, gap types and linkage evidence. Reject discontinuous or overlapping layouts before mutation. Retain source-bin ownership and hidden-contig coordinates in imported layouts and matrix queries.
- Share configurable AGP and FASTA export gaps, defaulting to 1,000 bp. Provide AGP validation and annotation commands and retain scaffold order in native and assisted Cooler exports.

### Visualization and coordinates

- Preserve custom colormap alpha during contrast edits and confine changes to the selected source and triangle.
- Publish primary styling atomically and report failed sidebar edits once with retryable diagnostics.
- Preserve fractional alpha behavior while restoring saved visualization colors exactly.
- Save complete custom rendering graphs, editor layouts and lossless colors in visualization presets, JSON libraries and native sessions.
- Retry updated preset imports with the same filename and preserve the current visualization when a required graph input is missing.
- Use descriptive red-palette names and keep success confirmations clear of dialog actions.
- Show genome-browser rulers with round ticks at exact assembly positions, relative contig/scaffold modes, hidden-span marks and readable entity bands. Keep the tick ruler beside the map and include it in exports.
- Anchor the map against the ruler corner, with an optional unlock. Preserve cursor-centred zoom, independent row/column scopes and exact sequence positions at letter zoom.
- Compare layers with different resolution pyramids on the primary assembly grid. Select each layer's nearest level with hysteresis, bounded reduction, cancellation and a loading indicator.
- Show exact bounded CIGAR alignment detail at letter zoom, including substitutions, gaps, reverse alignments and ambiguous sequence. Discard stale results after navigation or edits.
- Apply and retain signal transforms, normalization and per-source contrast settings consistently. Separate the slider scale from the signal transform. O/E uses a diverging log-ratio range centred at one.
- Compute square-root coverage over one whole-map domain per resolution. Publish all completed levels together and cancel obsolete map work. Bins without contacts remain empty.
- Manage visualization presets through a compact list. Preserve custom rendering graphs, layout, viewport and histogram-only branches across round trips. Validate imported graphs and protect newer explicit changes from delayed threshold scans.
- Inspect visible, selected and whole-resolution signal distributions, with bounded scans and source/triangle selection. Count scalar and one-dimensional inputs according to their own sample domains.
- Keep selection contrast visible across palettes. Bound context menus to the viewport, avoid colliding labels and refresh the on-screen display after stationary-pointer zoom.

### Sequence tools and tracks

- Keep Cooler weight switches consistent while track updates are pending and restore their committed state after failure.
- Update track backgrounds immediately on both map axes and preserve their export colors.
- Generate alignment and ModDotPlot identity matrices and run exact, substitution or BLAST sequence searches through bundled tools. Preserve source references, analysis provenance and effective worker counts.
- Publish reusable matrix and BED results under validated data-directory paths with overwrite protection. Retain deterministic ModDotPlot accumulation and percentage-scale display presets.
- Project search hits and annotations through edited source coordinates. Color strands independently and mark disrupted matches. Pack overlapping features into lanes with a bounded density fallback.
- Manage signal and annotation tracks, their order and independent axis visibility. Retain visibility and labels in sessions. Validate coordinates, signal ranges, log bases and corrected values before publication.
- Provide FASTA linking and mismatch guidance from each sequence-dependent tool. Render a forward sequence strip and optional reverse strand at measured letter scale.

### Jobs, server and performance

- Show converter threads and reserved memory for running matrix jobs.
- Set a per-conversion thread count and memory limit in Advanced.
- Make shutdown logging release checks reliable under worker interruption.
- Follow conversion, sequence, coverage, track preparation, FASTA-only and example-download jobs in the navbar. Close busy dialogs, cancel work and open finished results from Jobs.
- Stop native process trees and background services on shutdown. Publish completed outputs atomically and identify incomplete work. A new launch starts with fresh job state.
- Resume verified example downloads through pinned public-host connections, including chunked partial responses. Clean conversion uploads and retain terminal results according to service TTL.
- Show one actionable failure message with copyable diagnostics. Keep background failures in Notifications and report queue saturation and conflicting coverage preparation explicitly.
- Bound tile dimensions, native read work, caches and obsolete requests. Avoid matrix block reads for sequence-only assemblies and publish session replacement atomically.
- Load heavy editors and export libraries on demand. Cache hashed assets, avoid PNG recompression and release listeners, rulers, tile sources and scheduled work on close.
- Read large-map weights in heap-bounded HDF5-aligned blocks, validate dataset shapes efficiently and restrict vector work to the visible region. Respect allocated CPU budgets in native conversion, alignment and sequence jobs.

### Exports and portable applications

- Direct .mcool export now writes all resolutions by default.
- Verify reload pixel fidelity, zoom boundaries and all exported caption positions in release checks.
- Expand release validation for session recovery, offline use, native exports and analysis settings.
- Export viewport or fitted whole-map PNG, SVG and PDF with consistent crop geometry, rulers and visible letter-scale alignment detail. Preserve source images during PDF conversion and avoid duplicated SVG scenes.
- Use typed export bytes and parented save dialogs in Electron, and asynchronous native save selection in Tauri. Preserve output preferences after cancellation or failed saves.
- Improve narrow-window layout, scrolling tools, accessible names, modal focus and keyboard file opening. Retain compatible settings and presets across opening paths.
- Provide a compact Launcher with persisted data paths, port validation, process control, logs and reset actions. Stop native children when the server stops. Portable Java defaults to 50% of available RAM and accepts an explicit heap limit.
- Bundle the API reference for offline use. Update jsPDF, DOMPurify, axios, Vue and Vert.x with rendered-export and browser qualification, compatible logging and locked dependency resolution. Production npm audit reports zero advisories. Development-tool findings are recorded in the validation notes.

## 1.0.190-a5f9213-webui_040c1a1

Changes since `master` version `1.0.175-5ddcf3c-webui_a609177`:

- Added a lazy web file selector for large server-side data directories, with path entry, explorer/tree views, symbolic-link support, and safer parent-directory navigation.
- Added support for opening and converting additional matrix-like input formats through the conversion workflow, including sparse text formats supported by hictk.
- Fixed `.hic` plus Juicebox assembly conversion regressions and improved handling of hidden/missing contigs during conversion.
- Fixed `.hict.hdf5` to `.mcool` export and `.mcool` re-import so exported files preserve contigs, contig lengths, directions, scaffold IDs, hidden contigs, and raw pixels instead of reopening as a single `assembly` contig.
- Fixed Cooler export after `.hic` plus `.assembly` import so hidden zero-bin assembly placeholders are not serialized as real Cooler chromosomes and do not reappear after export-import.
- Added metadata-preserving internal `.mcool` export as the default automatic export path, while keeping explicit hictk-assisted export available.
- Added resolution restriction controls so users can keep the map at selected bin sizes while zooming.
- Added ruler modes for global, intra-contig, and intra-scaffold coordinates.
- Added row/column contig and scaffold isolation controls with searchable dropdowns, all-options browsing, and a row-to-column copy button.
- Made rulers respect isolated row/column extents, so horizontal and vertical rulers span only the selected contig/scaffold scope.
- Improved global ruler labels: the main label stays global, while the secondary label now shows intra-scaffold offsets when scaffolded and intra-contig offsets for unscaffolded regions.
- Added configurable OSD overlay settings, including field visibility, order, and position.
- Added an export workflow for converting `.hict.hdf5` matrices to `.mcool`, with current or custom AGP assembly state.
- Added native-assisted sorting and chunked direct export improvements for HiCT-to-Cooler conversion, reducing memory pressure while preserving the existing `.hict.hdf5` layout and Cooler contracts.
- Added default-on hictk zoomify and balancing controls for opening `.cool` and `.mcool` inputs, so single-resolution Cooler files can be expanded into an optimized resolution pyramid before import.
- Fixed Open Wizard Cooler import preparation so hictk zoomify/balance options invalidate stale direct-import caches and no longer silently open a single-resolution map when pyramid generation was requested.
- Added editable Cooler export filenames, with `.cool` used by default for finest-resolution exports and `.mcool` used by default for all-resolution exports.
- Added default-on balancing for exported Cooler files in hictk-assisted export mode, and made automatic export mode prefer hictk when it is available.
- Added real single-resolution `.cool` export support through both direct internal and hictk-assisted export, while keeping multi-resolution `.mcool` export for all-resolution workflows.
- Added WebUI, API, CLI, and OpenAPI options for Cooler input balancing, exported Cooler balancing, and explicit export filenames.
- Improved `.mcool` to `.hict.hdf5` conversion throughput and added round-trip validation coverage for `.mcool -> .hict.hdf5 -> .mcool` workflows.
- Improved portable package size by reducing redundant bundled content where possible.
- Split platform-specific portable runtime contents from the universal fat JAR intent so portable packages can avoid incompatible native payloads while the universal JAR can keep broad compatibility.
- Fixed macOS packaging checks around platform-specific JHDF5/HDF5 native payloads.
- Enabled native processing by default when a supported native library is available.
- Improved color threshold controls for live updates and very small signal values.
- Reduced WebUI freezes caused by large contig/scaffold style updates.
- Updated the About window with correspondence contacts and this changelog.
- Rendered the About window changelog as Markdown for readable headings, lists, links, and inline code.
- Added multi-select 1D track picking in Open Wizard, with persistent selections while browsing directories and duplicate-track avoidance.
- Fixed workspace exports so PNG/SVG/PDF export follows the interactive view, including current row/column isolation, overlays, visible tracks, names, and visualization settings.
- Added a portable `toolbox` CLI entry point for launching bundled hictk, minimap2, and mm2-plus with upstream project, license, and citation notices.
- Improved CLI boolean option parsing with optional true/false values and paired `--no-*` forms, plus concise parse errors instead of stack traces.
- Changed sealed `.hic`/Cooler imports without external assembly files to place each imported chromosome/contig into its own scaffold.
- Changed default `.hic` conversion to rebuild a hictk resolution pyramid unless exact source resolutions are explicitly requested, reducing bad/empty coarse-level imports from problematic `.hic` files.
- Fixed sealed `.hic` imports so converted files synthesize singleton scaffolds during conversion when no external `.assembly` file is available.
- Fixed coarse-resolution contig display by hiding contigs whose bp length is smaller than the active resolution bin, while keeping them available at finer zoom levels.
- Fixed hidden-contig projection across zoom levels so contact-map tiles, contig borders, contig labels, and cursor coordinates use the same per-resolution visible-contig layout instead of copying visibility from nearby resolutions.
- Improved initial map visibility by computing a one-time opening upper threshold from the 0.9 signal quantile of the coarsest safe full-map resolution, so coarse maps no longer open as blank white because of an overly high default threshold.
- Improved contig and scaffold border visibility with a contrast outline behind the configured border color.
- Improved BED/GFF/GTF feature tracks at coarse zooms with bounded density rendering, clearer strand arrows, and safer rendering caps for dense annotation files.
- Fixed Visualization Settings requests with blank numeric fields, so disabling auto-threshold and other toggles no longer causes a backend cast error.
- Added detection and user-facing handling for invalid `NaN` Cooler balancing weights, including a warning dialog, red sidebar warning, and configurable rendering policy.
- Added post-open control for invalid Cooler weight handling, so users can change the selected `NaN` weight policy after a map is already loaded.
- Fixed first render after opening maps with invalid Cooler weights and delayed track initialization by refreshing OpenLayers, rulers, minimap viewport, and 1D tracks after the workspace grid changes, so the map no longer stays blank until minimap interaction.
- Fixed first render after opening Hi-C plus dotplot overlay maps by applying overlay presentation before rendering, rebuilding secondary compatibility after assembly synchronization, then refreshing the workspace once more after the wizard closes.

# Coordinate consistency correction (2026-10-20)

- Share orientation-aware bp/bin conversion between matrix queries and 1D tracks; use retained source ATU origins for split-derived components.
- Correct reversed zero-remainder track bins and screen-selected splits of reversed components with a terminal partial bin.
- Include the final intersecting bin of half-open bp matrix query intervals.
- Exclude the internal zero-resolution bp axis from signal-track precomputation.
- Close native HDF5 readers when pooled dataset bundles are destroyed; repeated map opens no longer retain pooled file handles.
- Run coordinate and scaffold regressions in the cross-platform Java workflow; allow 600 seconds for portable native-tool smoke checks.
