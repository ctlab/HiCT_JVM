package ru.itmo.ctlab.hict.hict_server.dto.response.fileop;

import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_server.dto.response.assembly.AssemblyInfoDTO;
import ru.itmo.ctlab.hict.hict_server.tracks.Track1DManager;
import ru.itmo.ctlab.hict.hict_library.trees.ContigTree;
import ru.itmo.ctlab.hict.hict_library.trees.ScaffoldTree;

import java.nio.charset.StandardCharsets;
import java.util.Comparator;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/** Server capture used to construct a portable session, not itself a saved session document. */
public record SessionSnapshotDTO(int snapshotVersion, boolean assemblyVerified, boolean filesFingerprinted, boolean tracksVerified, JsonObject primary, JsonObject secondary,
                                 String assemblySource, JsonObject renderPipeline, JsonArray tracks,
                                 JsonObject workspace, JsonObject visualizationOptions,
                                 @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_EMPTY)
                                 JsonArray layers) {
  public SessionSnapshotDTO(int snapshotVersion, boolean assemblyVerified, boolean filesFingerprinted,
                            boolean tracksVerified, JsonObject primary, JsonObject secondary,
                            String assemblySource, JsonObject renderPipeline, JsonArray tracks,
                            JsonObject workspace, JsonObject visualizationOptions) {
    this(snapshotVersion, assemblyVerified, filesFingerprinted, tracksVerified, primary, secondary,
      assemblySource, renderPipeline, tracks, workspace, visualizationOptions, new JsonArray());
  }

  public static JsonObject trackDefinition(Track1DManager.TrackSummary track) {
    final var definition = JsonObject.mapFrom(track);
    definition.remove("fileSizeBytes");
    definition.put("importWarnings", new JsonArray());
    return definition;
  }

  public static JsonObject source(ChunkedFile file, String filename, String fastaFilename) {
    return source(file, filename, fastaFilename, null);
  }

  public static JsonObject source(ChunkedFile file, String filename, String fastaFilename, JsonObject exampleProvenance) {
    return source(file.snapshotAssembly(), filename, fastaFilename, exampleProvenance);
  }

  public static JsonObject source(ChunkedFile.AssemblySnapshot root, String filename, String fastaFilename,
                                  JsonObject exampleProvenance) {
    return source(root, filename, fastaFilename, exampleProvenance, null);
  }

  public static JsonObject source(ChunkedFile.AssemblySnapshot root, String filename, String fastaFilename,
                                  JsonObject exampleProvenance, List<String> droppedNames) {
    var file = root.owner();
    var contigs = ContigTree.orderedContigs(root.contigs());
    var scaffolds = ScaffoldTree.orderedScaffolds(root.scaffolds().root());
    var contigNames = activeOverrides(root.contigNames().entries(), contigs.stream()
      .map(tuple -> tuple.descriptor().getContigId()).collect(Collectors.toSet()), "contig", droppedNames);
    var scaffoldNames = activeOverrides(root.scaffoldNames().entries(), scaffolds.stream()
      .map(tuple -> tuple.scaffoldDescriptor().scaffoldId()).collect(Collectors.toSet()), "scaffold", droppedNames);
    var agp = file.getAgpProcessor().assemblyRecords(contigs, scaffolds, contigNames, scaffoldNames, root.annotations()).stream()
      .map(Object::toString).collect(Collectors.joining("\n", "", "\n"));
    final String hash;
    try {
      hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
        .digest(agp.getBytes(StandardCharsets.UTF_8)));
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 is unavailable", impossible);
    }
    final var source = new JsonObject().put("filename", filename).put("fastaFilename", fastaFilename)
      .put("agp", agp).put("agpSha256", hash)
      .put("assemblyInfo", JsonObject.mapFrom(AssemblyInfoDTO.fromSnapshot(file, contigs, scaffolds, contigNames, scaffoldNames)))
      .put("contigNameOverrides", JsonObject.mapFrom(contigNames))
      .put("scaffoldNameOverrides", JsonObject.mapFrom(scaffoldNames))
      .put("capabilities", JsonObject.mapFrom(SourceCapabilitiesDTO.fromFile(file)));
    if (exampleProvenance != null) source.put("exampleProvenance", exampleProvenance.copy());
    final var splits = root.splits().entries().values().stream()
      .sorted(Comparator.comparingInt(ChunkedFile.SplitEdit::leftId)).toList();
    if (!splits.isEmpty()) {
      final var replay = new JsonArray();
      splits.forEach(split -> replay.add(JsonObject.mapFrom(split)));
      source.put("splitEdits", replay);
    }
    return source;
  }

  private static <K> Map<K, String> activeOverrides(Map<K, String> names, Set<K> ids, String kind,
                                                   List<String> droppedNames) {
    var active = new java.util.LinkedHashMap<K, String>();
    names.forEach((id, name) -> {
      if (ids.contains(id)) active.put(id, name);
      else if (droppedNames != null) droppedNames.add(describeNameOverride(kind, id, name));
    });
    return active;
  }

  public static String describeNameOverride(String kind, Object id, String name) {
    return kind + " “" + name + "” (ID " + id + ")";
  }

  public static String nameOverrideWarning(List<String> droppedNames) {
    return "Dropped names for components no longer in the assembly: "
      + droppedNames.stream().distinct().sorted().collect(Collectors.joining(", ")) + ".";
  }
}
