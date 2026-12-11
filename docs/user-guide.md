# HiCT user guide

The API and map viewer share `http://localhost:8080` by default. Set
`HICT_PORT` to use another port. Set `VXPORT` and `WEBUI_PORT` to two different
values to keep the old two-port layout.

## Open a map

Choose **Open map…** and double-click a `.hict.hdf5` file, or select it and press
Enter. The picker lists files inside the server's data directory. Use
**Open with options…** for `.hic`, `.cool` and `.mcool` conversion and optional
inputs. For a conversion, use **Open the map when it is ready** to open the result
automatically, or choose **Open map** when it finishes. While it runs, the converter
shows elapsed and estimated remaining time. **Show log** lets you see or copy
the timestamped conversion output.

**File → Examples… → Open example** prepares Borrelia Hi-C, yeast Micro-C
or tardigrade with matching FASTA. Borrelia downloads about 2.31 MB and yeast
about 170.76 MB. The Borrelia preparation selects its 19 mapped replicons and
changes their headers while preserving every original base. Downloads need
internet access. Completed local examples remain usable offline.

Opening fits the initial color range to the visible signal. Excluded weighted
bins are masked. The one-line note offers Change when you want another policy.
Use **File → Join running session** and select **Connect** to show the server’s
current map in another window. The address starts with the server that served
the page. Changes share one server assembly and save-conflict protection applies.
The active Hi-C map, linked FASTA, and loaded AGP appear beside **Jobs**.

## Navigate and select

Drag to pan and use the wheel or zoom buttons to change scale. The ruler-corner
lock anchors the map to its top and left boundaries. Unlock it for free panning.
Shift-click or Shift-drag on the diagonal selects contigs. A scaffold that is
touched is selected whole. To change one contig inside a scaffold, right-click
it. The temporary drag box disappears on release and the selection stays
highlighted.
Hold Ctrl (Command on macOS) and drag a persistent region for dot plots, sequence
tools, histograms and exports. A region does not select entities for editing.
Click outside the region, use **Selection → Clear selection**, or press Escape
to clear it. Escape first closes an open dialog or cancels an armed edit tool.

**Selection → Select region by coordinates…** accepts independent row/column
intervals as assembly positions or `current-contig:position`. The default is
one-based, inclusive, matching copied coordinates. BED-style zero-based,
half-open coordinates are also available. Entry is validated against the current
row/column scopes. The selection's BP endpoints stay exact when changing display
scale. When both axes are narrowed, **Selection → Hide borders in scoped view**
removes ordinary border clutter; selected entity borders remain highlighted.

Use **Selection → Copy selection coordinates** for assembly positions you can
paste into notes or a spreadsheet. Positions are one-based and inclusive.
For a rectangle, the copied text gives the row and column bounds separately.
In the coordinate editor, expand **Paste region** and paste the whole text,
including its heading. Review the frame, convention and both axes before
choosing **Select region**. A copied entity interval sets both axes.
Use **Selection → Copy selection as PNG** to paste the selected rectangle into
another application. Both actions are also available by right-clicking inside
the rectangle. If your browser blocks image clipboard writes, choose
**Export selection as PNG** from that context menu to save a file.

The search box locates
contigs, scaffolds and genomic coordinates. Row and column scope selectors limit
the displayed intervals independently. Ruler modes show global, contig-relative
or scaffold-relative coordinates. Hover reveals exact positions and hidden spans.

## Edit the assembly

Use the left toolbar or the selection's context menu to reverse, move, split,
group, ungroup, rename or send sequence to debris. Move displays insertion targets.
Split stays armed until a double-click chooses the cut position or Escape cancels
it. On current servers, a split retains every base and all original contact bins;
children share a source bin if the cut crosses it. GTF/GFF feature menus also
offer exact cuts at their displayed start/end boundaries. To type a cut, open
**Selection → Select region by coordinates…** and expand **Cut at a coordinate**.
Enter the 1-based assembly or current-contig position of the last base in the
first fragment, then choose **Cut contig**. Existing joins are disabled. Older
servers explicitly warn when using their historical bin-removing split operation.
The Journal records edits and provides Undo and Redo. A new edit after Undo
starts a new history branch. Text-field Undo operates on the text being edited.

Save session through File to retain the edited assembly, input references,
tracks, scopes, visualization and view. Sessions preserve split lineage. Restore
validates referenced files before replacing the current map. Keep those files
available. Undo history belongs to the live session. Export AGP to preserve an
assembly layout and export FASTA to materialize the curated sequence.

In **Assembly → Export AGP…**, the default uses sequence names and coordinates
from the original FASTA. Scaffold names are in the AGP rows. The header records
renamed contigs as comments, and HiCT restores those names when you load the
AGP. An AGP from another tool can still be loaded without this header.

Under **Advanced**, select **Use renamed contigs as components (pair with the
exported FASTA)** to use the display names as component identifiers. Use
**Export matching FASTA…** in the same dialog and keep both files together.
To check either AGP, run `hict convert validate-agp --agp assembly.agp --fasta original.fasta`
with its corresponding FASTA.

Where supported, saving opens a destination chooser. Cancelling or failing to
write leaves your edits unsaved. If you make more edits while a session is being
written, save again to include them. The success notification offers **Open saved
session**; **File → Open session** also restores a file you choose.
Browsers without a writable-file picker use their download settings. Enable
“Ask where to save” there to choose each destination. HiCT reports **Download
started** and keeps edits marked unsaved because it cannot confirm completion.
Check the downloaded session before choosing Discard edits to close the map.

Map and FASTA input choosers remember their last selected folder/file separately
for each server. A remembered file is highlighted when it still exists; click
Load to confirm it. These inputs are on the HiCT server, whereas browser session
files and downloads are on your computer. Use **File → Open Examples** to open
the existing example chooser. See [file-destinations.md](file-destinations.md)
for supported save behavior and remaining platform qualification.

FASTA and AGP exports stream directly to writable browser destinations. The
Exporting notice offers Cancel while preparing or transferring the file, then
shows the result. A cancelled or failed transfer does not confirm a saved file.
The bundled Electron and Tauri desktop windows stream FASTA and AGP to the
native destination you choose. Cancelling the chooser leaves the destination
untouched. Closing or replacing the WebUI cancels unfinished native saves and
clears their temporary files. A download-only browser uses its download
settings to choose the destination.

## Signal

Use the Visualization sidebar to change the color range, Displayed signal and
normalization, then Apply. Slider scale below the histogram changes the spacing
of the slider and histogram. Displayed signal changes the values used to color
the map. Drag the square curve handles up or down to change the color at and
beyond the Lower and Upper limits. Square-root coverage uses a single
whole-map domain at each resolution. HiCT saves it with the map's processed data
and reuses it on the next open. Bins without contacts remain empty.

Set the two **View** fields under the histogram to narrow the axis. Scroll
over the histogram to zoom at the pointer and drag the strip below it to pan.
The threshold handles, histogram and curve share that axis. Out-of-view handles
stay at the edges and can be dragged inward. **Fit view to colour range** puts
a margin around the colour thresholds. **Whole data** or a double-click on the
strip restores Auto, which includes the data range and both thresholds.
**Fit levels** updates the colour thresholds and preserves a manual view.
A new curve uses the Slider scale active when you create it. Changing Slider
scale preserves the curve's colours. **Reset curve** lets you start again.
In Advanced, use **Ignore values near the diagonal** to hide nearby contacts
and exclude them from displayed signal statistics. Enter the distance in bp,
kb or Mb. Figures preserve the mask and record its distance in their metadata.
Data exports retain the original contacts.
Select a layer before changing its Visualization settings. Square-root coverage
is available in the assembly map's normalization controls. Dotplot and ModDotPlot
layers use their sequence scores and offer a palette and region outlines.
Show O/E uses a diverging log-ratio range centered at one. It compares each
contact with the fitted mean of positive finite signals at the same distance
within its scaffold or unscaffolded contig. A measured zero with a positive
expected value uses the depletion color. Cells with no expected support,
including pairs across scaffolds, are transparent.
[Expected and O/E palettes](observed-expected-palettes.md)

Manage opens preset management. Save captures the applied visualization options,
both rendering branches, enable and swap flags, background and border styles.
Matching editor layouts and disconnected inspectors are retained. Apply pending
changes before saving a preset. Selecting a saved preset restores the complete
visualization. Export and Import transfer the library as JSON, and native session
files retain it. Older option-only preset files remain supported. A missing
secondary source or track produces guidance before the preset is applied.

The opening wizard labels complete presets as source style when using their
options to construct its selected presentation. The Rendering pipeline editor
supports custom signal expressions and complete graph export. A custom graph
remains explicitly identified when ordinary sidebar controls cannot rewrite it.

## Layers

Open **View → Layers…** or click the **Layers** chip. Use **Add** to open a
contact map, choose processed data, open a dotplot or compare two Hi-C layers.
HiCT supports up to eight layers. Use the eye to hide a layer. Drag a row to
the drop line to change the drawing order. Press Escape during the drag to
cancel. Click the gear or double-click a row to open **Layer properties**. There
you can rename the layer and change its placement, opacity and blend mode.
Cancel restores the previous appearance. The × removes the layer and offers Undo. The file stays
in the data folder.

The pinned assembly layer supplies the editing coordinates. The other maps can
have different resolution levels and use the closest one for the current view.
**Borders & labels** stays above the map layers. Open **View → 1D tracks…** to
reorder annotation and signal tracks or change which axes show them.

**Tools → Dotplot results…** lists the result sets for the open map. A finished
result joins the Layers panel unless you chose to save it without displaying it.
**Add as layer** loads a saved result and **Show layer** selects it in the panel.
Extending a result updates that layer in place. **Comparison of two Hi-C layers…**
uses each map's own normalization before computing the log ratio or difference.

Click a layer row and open **Visualization** for its range, histogram and colour
curve. The standalone map keeps its main controls until you select its layer
or open its pipeline. **Fit levels** uses the selected layer’s visible tiles.
In a Hi-C layer, **Displayed signal** switches between **Linear** and **Log2**.
The primary map can prepare **Square-root coverage** under **Normalization**.
Open **Advanced** to set its scaling across zoom levels. New Dotplot layers
use Black and new ModDotPlot layers use Blue–Yellow–Red. Choose a colour map in
**Colours**, or choose **Custom…** to edit two to five stops. Click a swatch to
change its colour or alpha, drag a stop to move it, use **+** to add one, or
right-click a stop to remove it. Click **Apply** to update the map. Saved
visualization presets are available for other layers of the same kind.

**View → Rendering pipeline…** shows an output for each registered layer. Its
standard controls and the sidebar edit the same settings. A custom chain makes
the corresponding sidebar controls read-only. **Reset to standard** restores
the last standard settings. The **Layer stack** in the editor shows the drawing
order, opacity, blend and placement. Click an entry to select its layer.

Turn on **Layer resolutions** in **View → Info settings… → Advanced**. Open
**More…** in the Info overlay and hover over the map. Each visible layer shows
the tile’s resolution, how it was produced, its state and the server time.

Alt+1 through Alt+8 toggles the layers from the top. Alt+0 toggles borders and
labels. Alt+Up or Alt+Down selects a layer. Add Shift to move it. Delete removes
the selected layer when the list has focus. **Save session…** keeps the file
references, layer order, colour maps and rendering chains. Use **Include layer legend** in Export figure to
include the visible layers in the saved figure.

## Sequence and analysis

Link a matching FASTA through File or the guidance in a sequence-dependent tool.
At letter zoom, sequence axes and local alignment detail follow the assembly.
Continuous lines span the aligned letter intersections: green forward matches,
purple reverse matches and orange substitutions. Dashed gray lines mark ambiguous
bases and horizontal/vertical indels. Alignment detail is bounded to the visible intervals and reports an empty result
when no alignment is found. **Open FASTA only…** creates an assembly without
contact signal. Its sequence and structural tools remain available.
Tiny windows use shorter seeds so short repeats remain visible. These are local
sequence comparisons; a short match alone does not establish homology. View →
Automatically align visible FASTA turns this display off/on. See
[the alignment method and limits](alignment-preview.md).

On a FASTA strip, Ctrl/Command-drag across letters to measure an interval. You
can also right-click and choose **Drag to select bases**; choose **Drag to pan**
to return to navigation. Both endpoints include their letters. The small
measurement card gives the exact base count and assembly coordinates, and copies
the selected sequence. Selecting the reverse-strand row copies its reverse
complement in reading direction. Shift-arrows extend a selection within the
visible bases. Escape cancels an unfinished drag or clears the measurement.

**Estimate period** runs an ungapped autocorrelation job for up to 4096 bases.
The card and Jobs show its result. Ambiguous bases never count as matching
evidence. An imperfect candidate is exploratory; check it with a dot plot,
especially when insertions/deletions may be present. Expand **How the estimate
works** for the thresholds. Counts and coordinates use the gap-free assembly;
configured scaffold separators are not inserted into this measurement. Edits or
FASTA changes clear it, and transient measurements are not saved in sessions.
See [the method and limitations](repeat-measurement.md).

Tools offers sequence search, alignment dotplots and ModDotPlot identity maps.
Use **Finest detail** or enter **Custom sizes**. The dialog lists the requested
analysis levels, automatic overviews, selected spans and estimated storage. Each requested level runs the
chosen analysis. Overviews summarize finer positive identity scores by overlap area
or record alignment presence. Both the original scores and their coverage remain
in the saved matrix. Use **Advanced** for worker and scaffold separator settings.
Regions that use compatible settings can accumulate in the same result set
across several zoom levels. **Tools → Dotplot results…** lists the sets for the
open map and lets you show them, hide them, go to a region and save a copy.
Use **Open dotplot file…** with the same map to open a saved copy. Analysis
output goes under `DATA_DIR/processed`. **Processed data** shows the storage
used by saved result sets and square-root coverage.
For an attached fine-only layer that exceeds the tile read budget, open its overview
job and use the completed cache as the secondary source.

Exact and substitution searches use SeqKit. BLAST uses the bundled BLAST+ tools.
**Tools → Search NCBI databases…** offers an explicit remote search without a
linked FASTA or contact map. It requires consent to upload the pasted queries and
keeps external subject coordinates in a separate report. See
[remote BLAST search and limits](remote-blast.md).
The job panel keeps progress, cancellation, errors and result actions available
when an analysis dialog is closed. Results retain their originating reference.
Stopping HiCT cancels work and native children. A later launch starts with fresh
job state. Cancelled downloads retain partial files for an explicit retry.

## Export

**Print size** offers the captured size or 86/178 mm column widths. The physical
size is retained in SVG, PDF and PNG; height follows the figure's aspect ratio.
The displayed DPI describes captured pixels, which are preserved without adding
image detail. Check labels at print size; SVG/PDF retain vector labels.

**Export** above the map opens a figure dialog and captures a preview. Choose
the viewport, whole map or selected rectangle, and whether to include rulers/FASTA
and 1D tracks. After changing options, choose **Refresh capture**. PNG, SVG and PDF
use the same frozen capture and each asks for a save destination. A concurrent
assembly/source/rendering change rejects the capture with a refresh message.
Closing during capture leaves the current workspace available.

Visible ModDotPlot split/overlay layers and letter-scale alignment detail are
included. Arrange the desired layers before opening Export. Figure metadata
records source units, assembly identity, rendering settings, base bounds for a
selection, rendered grid and crop geometry. File fingerprints identify their
algorithm; ordinary captures use quick fingerprints, not a fresh full-file hash.
See [figure capture and provenance](figure-capture.md). Check the final layout
and sequence against your analysis requirements. Assembly exports remain under
Assembly; FASTA export requires a linked reference.

To keep a before/after panel, enter a **Snapshot name** and choose **Save
snapshot**. After cutting, reversing or scaffolding, capture again and open
**Snapshots**. Select a saved name to view/export it, or **Compare to snapshot**
to pair it with the current capture. Choose panel labels and a side-by-side or
vertical layout, then **Update comparison**. Removing a snapshot offers Undo.
Save the session to keep the library; unsaved snapshot changes are protected
when closing or replacing the map. Sessions with figures require a version of
HiCT that supports session v5. The file limit is 32 MiB, including up to eight
snapshots with a combined 24 MiB storage budget. Reference datasets remain
separate files. See the figure guide for image and decoding limits.

**File → Open exported figure…** opens a read-only PNG/SVG viewer, including
when no map is open. Choose a file, use Fit or Actual size, and zoom with the
plus/minus buttons. Large previews scroll. Opening, cancelling or closing a
figure does not replace the assembly. Supported browser pickers remember the
figure folder; other environments use their standard file chooser. Previews
accept non-empty files up to 64 MiB and images up to 128 megapixels. PDF remains
an export format; this image viewer accepts PNG and SVG.

File → Export matrix writes `.cool` or multiresolution `.mcool` files. Choose
whether to export the current edited assembly or the saved source layout.
Cooler export supports Deflate, with level 0 producing uncompressed output.
Auto and hictk-assisted modes can balance output. The direct internal exporter
leaves balancing unavailable.

## Keyboard and pointer actions

| Action | Input |
|---|---|
| Pan | Drag on the map |
| Pan by 1/8 of the view | ← → ↑ ↓ on the focused, unlocked contact map |
| Pan by 1/2 of the view | Shift+arrows on the focused, unlocked contact map |
| Zoom | Mouse wheel, zoom buttons, or +, = and − on the focused contact map |
| Clear selection | Esc |
| Select contigs/scaffolds | Shift-drag |
| Keep a rectangle for sequence/dotplot analysis | Ctrl-drag |
| Open selected file | Enter or double-click |
| Arm Split and choose cut | Split button, then double-click on the map |
| Cancel armed Split or Move | Escape |
| Assembly Undo | Ctrl-Z or Command-Z with focus outside text fields and dialogs |
| Assembly Redo | Ctrl-Shift-Z, Command-Shift-Z, Ctrl-Y or Command-Y |
| Move through search and scope suggestions | Up and Down arrows, Enter to accept |
| Navigate modal controls | Tab and Shift-Tab |
| Activate focused button | Enter or Space |

## Recover from a failure

An action failure shows one message with Details and Copy diagnostics. Notifications
retains background messages. Job failures remain in Jobs. A failed session save
keeps the assembly marked unsaved. Before opening another map or closing an edited
one, respond to the unsaved-edits dialog. Keep a copy of your source data.

## Install and update

Install HiCT for this user to add a system shortcut and browse installed
versions. The application is installed separately from the folder you choose
for maps, sessions and processed data. Uninstall keeps that data folder.

On macOS, open `HiCT.app` from the ZIP for your processor. On Linux, run the
downloaded `.run`, and on Windows, open the portable `.exe`. For a terminal
installation, pass `--install --data <folder>` to the `.run` or `.exe`, or run
`hict install --from <extracted-folder> --data <folder>` from an existing
package. When installing a release file with `hict install --from`, place its
detached `.sig` alongside it. If the signature is missing, pass
`--download-signature <release-tag>` to fetch it from GitHub.
Use `hict verify-signature` or the PowerShell installer's verifier to check HiCT's detached release signature. The **Digital Signatures** tab in Windows Explorer shows the EXE's embedded Authenticode signature when present. [Microsoft Authenticode guidance](https://learn.microsoft.com/en-us/windows/win32/seccrypto/time-stamping-authenticode-signatures)

Use `hict install-status --json` to view the current version and data folder.
Use `hict list-versions`, `hict use-version <version>`, and
`hict uninstall --keep-portable <new-folder> --yes` to manage the installation.

On first start, choose **Install for this user** or **Portable**. In the Launcher,
open **Settings → Installation** to choose an installed version, manage shortcuts,
switch to a portable copy or uninstall. **Settings → Updates** selects Stable or
Development. When a signed update is available, the Launcher can save the open
session and install the update beside the current version. **Go back** switches
to the previous installation. The Launcher reports when updates are not set up.

The portable Launcher uses loopback by default. If you run `start-server`
directly, it binds to `0.0.0.0`. Set `HICT_BIND_HOST=127.0.0.1` to accept
connections from this computer only.
