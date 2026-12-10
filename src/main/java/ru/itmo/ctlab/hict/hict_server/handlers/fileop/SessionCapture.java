package ru.itmo.ctlab.hict.hict_server.handlers.fileop;

import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_library.visualization.SimpleVisualizationOptions;
import ru.itmo.ctlab.hict.hict_server.dto.response.fileop.SessionSnapshotDTO;
import ru.itmo.ctlab.hict.hict_server.handlers.tiles.RenderPipelineConfig;
import ru.itmo.ctlab.hict.hict_server.tracks.Track1DManager;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

/** One view of the session, with assembly trees captured by reference. */
record SessionCapture(Source primary, Source secondary, String assemblySource,
    RenderPipelineConfig pipeline, List<Layer> layers, List<Track1DManager.TrackSummary> tracks,
    JsonObject workspace, SimpleVisualizationOptions visualization, Path dataDirectory) {

  record Source(ChunkedFile.AssemblySnapshot root, String filename, String fastaFilename,
                Path fastaPath, JsonObject example) {
    JsonObject serialize(boolean fingerprint, String algorithm, List<String> droppedNames) throws IOException {
      var snapshot = SessionSnapshotDTO.source(root, filename, fastaFilename, example, droppedNames);
      if (fingerprint) {
        snapshot.put("fileFingerprint", JsonObject.mapFrom(SessionFileFingerprint.compute(root.owner().getHdfFilePath(), algorithm)));
        if (fastaPath != null) {
          snapshot.put("fastaFingerprint", JsonObject.mapFrom(SessionFileFingerprint.compute(fastaPath, algorithm)));
        } else if (!fastaFilename.isBlank()) {
          throw new IOException("Linked FASTA resource is unavailable: " + fastaFilename);
        }
      }
      return snapshot;
    }
  }

  record Layer(JsonObject definition, SimpleVisualizationOptions visualization, Source source) {}

  SessionSnapshotDTO serialize(boolean verify, boolean fingerprint, boolean verifyTracks, String algorithm) throws IOException {
    return serialize(verify, fingerprint, verifyTracks, algorithm, null);
  }

  SessionSnapshotDTO serialize(boolean verify, boolean fingerprint, boolean verifyTracks, String algorithm,
                               List<String> droppedNames) throws IOException {
    var trackDefinitions = new JsonArray();
    for (var track : tracks) {
      var definition = SessionSnapshotDTO.trackDefinition(track);
      if (fingerprint) {
        var filename = track.getSourceFile();
        if ("COOLER_WEIGHTS".equals(definition.getString("type"))) {
          var source = Track1DManager.isSecondaryWeightsSource(filename) ? "SECONDARY" : "PRIMARY";
          if ("SECONDARY".equals(source) && secondary == null)
            throw new IllegalStateException("Secondary weights track has no attached source");
          definition.put("sourceReference", source);
        } else {
          var path = dataDirectory.resolve(filename).normalize();
          if (!path.startsWith(dataDirectory)) throw new IllegalArgumentException("Track resource is outside DATA_DIR");
          definition.put("fileFingerprint", JsonObject.mapFrom(SessionFileFingerprint.compute(path, algorithm)));
        }
      }
      trackDefinitions.add(definition);
    }
    var savedLayers = new JsonArray();
    for (var layer : layers) {
      var definition = layer.definition().copy();
      if (layer.visualization() != null) {
        definition.put("visualizationOptions", SessionVisualizationCodec.encode(layer.visualization()));
      }
      if (layer.source() != null) definition.put("source", layer.source().serialize(fingerprint, algorithm, droppedNames));
      savedLayers.add(definition);
    }
    var customLayers = layers.stream().map(layer -> layer.definition().getString("id"))
      .filter(pipeline::hasCustomLayerOutput).toList();
    return new SessionSnapshotDTO(2, verify, fingerprint, verifyTracks, primary.serialize(fingerprint, algorithm, droppedNames),
      secondary == null ? null : secondary.serialize(fingerprint, algorithm, droppedNames), assemblySource,
      pipeline.toJson(customLayers), trackDefinitions, workspace, SessionVisualizationCodec.encode(visualization), savedLayers);
  }
}
