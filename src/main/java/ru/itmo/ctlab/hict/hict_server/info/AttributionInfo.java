/*
 * MIT License
 *
 * Copyright (c) 2021-2026. Aleksandr Serdiukov, Anton Zamyatin, Aleksandr Sinitsyn, Vitalii Dravgelis, Zakhar Lobanov, Nikita Zheleznov, Pavel Avdeyev, Nikolay Cherkasov and Computer Technologies Laboratory ITMO University team.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */

package ru.itmo.ctlab.hict.hict_server.info;

import org.jetbrains.annotations.NotNull;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.List;

public final class AttributionInfo {
  public record Publication(String heading, String citation, String doi) {
    public String text() { return citation + " " + doi; }
  }

  public static final Publication HICTK = new Publication(".hic conversion (hictk)",
    "Rossini R, Paulsen J. hictk: blazing fast toolkit to work with .hic and .cool files. Bioinformatics 2024;40(7):btae408.",
    "https://doi.org/10.1093/bioinformatics/btae408");
  public static final Publication MINIMAP2 = new Publication("minimap2",
    "Li H. Minimap2: pairwise alignment for nucleotide sequences. Bioinformatics 2018;34(18):3094–3100.",
    "https://doi.org/10.1093/bioinformatics/bty191");
  public static final Publication MM2_PLUS = new Publication("mm2-plus",
    "Chandra G, Vasimuddin M, Misra S, Jain C. Accelerating minimap2 for whole-genome alignment. Bioinformatics 2026;42(3):btag083.",
    "https://doi.org/10.1093/bioinformatics/btag083");
  public static final Publication MODDOTPLOT = new Publication("ModDotPlot and ntHash",
    "Sweeten AP, Schatz MC, Phillippy AM. ModDotPlot—rapid and interactive visualization of tandem repeats. Bioinformatics 2024;40(8):btae493.",
    "https://doi.org/10.1093/bioinformatics/btae493");
  public static final Publication SEQKIT = new Publication("SeqKit",
    "Shen W, Sipos B, Zhao L. SeqKit2: A Swiss army knife for sequence and alignment processing. iMeta 2024;3(3):e191.",
    "https://doi.org/10.1002/imt2.191");
  public static final Publication BLAST = new Publication("NCBI BLAST+",
    "Camacho C et al. BLAST+: architecture and applications. BMC Bioinformatics 2009;10:421.",
    "https://doi.org/10.1186/1471-2105-10-421");

  public static List<Publication> publications() { return List.of(HICTK, MINIMAP2, MM2_PLUS, MODDOTPLOT, SEQKIT, BLAST); }

  public static String canonicalCitation(String text) {
    for (var publication : publications()) {
      if (text.contains(publication.doi().substring(publication.doi().lastIndexOf('/') + 1))) return publication.text();
    }
    if (text.contains("2024.11.25.625328")) return MM2_PLUS.text();
    if (text.contains("3094-3100") && text.contains("Li H")) return MINIMAP2.text();
    return text;
  }

  private static final @NotNull String AUTHORS_LINE = "Aleksandr Serdiukov, Anton Zamyatin, Aleksandr Sinitsyn, Vitalii Dravgelis, Zakhar Lobanov, Nikita Zheleznov, Pavel Avdeyev, Nikolay Cherkasov and Computer Technologies Laboratory ITMO University team.";
  private static final @NotNull String LICENSE_LINE = "MIT License";
  private static final @NotNull List<String> USED_SOFTWARE_LINES = List.of(
    "Eclipse Vert.x - HTTP API, routing and WebUI serving - https://vertx.io/",
    "FlatLaf - Apache-2.0 desktop Launcher theme - https://www.formdev.com/flatlaf/",
    "HDF5 and JHDF5 - matrix storage and native HDF5 access - https://www.hdfgroup.org/solutions/hdf5/ and https://unlimited.ethz.ch/spaces/JHDF/overview",
    "hictk - optional .hic conversion path - https://github.com/paulsengroup/hictk",
    "minimap2 and mm2-plus - optional FASTA self-alignment for dotplot generation - https://github.com/lh3/minimap2 and https://github.com/at-cg/mm2-plus",
    "NCBI BLAST+ - public-domain NCBI sequence search with separately licensed bundled dependencies.",
    "SeqKit - MIT-licensed sequence search.",
    "ModDotPlot and ntHash - MIT-licensed sequence identity estimation.",
    "Includes color specifications and designs developed by Cynthia Brewer (https://colorbrewer.org/), with Apache-2.0 and upstream attribution notices.",
    "HTSJDK and IGV BigWig - FASTA/sequence and genomic track support - https://github.com/samtools/htsjdk and https://github.com/igvteam/igv",
    "Apache Commons - JVM utilities - https://commons.apache.org/",
    "SLF4J, Logback and picocli - logging and command-line interface - https://www.slf4j.org/, https://logback.qos.ch/ and https://picocli.info/",
    "Vue, Pinia, Vite, TypeScript, Bootstrap, PrimeVue, OpenLayers, jsPDF and LiteGraph - WebUI framework, visualization and exports.",
    "Tauri and Electron - optional bundled WebUI browser runtimes - https://tauri.app/ and https://www.electronjs.org/",
    "Eclipse Temurin / OpenJDK - optional Java runtime in portable packages - https://adoptium.net/temurin/"
  );

  private AttributionInfo() {
  }

  public static @NotNull String authorsLine() {
    return AUTHORS_LINE;
  }

  public static @NotNull String licenseLine() {
    return LICENSE_LINE;
  }

  public static @NotNull String copyrightLine() {
    try (var resource = AttributionInfo.class.getResourceAsStream("/licenses/LICENSE")) {
      if (resource != null) {
        try (var reader = new BufferedReader(new InputStreamReader(resource, StandardCharsets.UTF_8))) {
          return reader.lines().filter(line -> line.startsWith("Copyright (c) ")).findFirst()
            .orElse("Copyright (c) 2021-2026 " + AUTHORS_LINE);
        }
      }
    } catch (IOException | java.io.UncheckedIOException unavailable) {
      // Direct development launches can use the shared author list.
    }
    return "Copyright (c) 2021-2026 " + AUTHORS_LINE;
  }

  public static @NotNull List<String> usedSoftwareLines() {
    return USED_SOFTWARE_LINES;
  }

  public static @NotNull List<String> startupBannerLines() {
    return List.of(
      "HiCT - Hi-C scaffolding and visualization workstation.",
      "Team: " + AUTHORS_LINE,
      "License: HiCT is distributed under the " + LICENSE_LINE + ".",
      "Core libraries: Eclipse Vert.x (Eclipse Foundation), HDF5/JHDF5 (The HDF Group and ETH Zurich/CISD), HTSJDK/IGV BigWig (Broad Institute/IGV team), Apache Commons, SLF4J/Logback and picocli.",
      "WebUI libraries: Vue, Vite, Pinia, Bootstrap, OpenLayers, PrimeVue, jsPDF, LiteGraph and contributors.",
      HICTK.heading(), HICTK.text(),
      "Dotplot alignment (minimap2 or mm2-plus)", MINIMAP2.text(), MM2_PLUS.text(),
      "Full third-party notices are kept in package metadata, portable licenses/, runtime/legal, and toolchains/<platform>/share when bundled."
    );
  }
}
