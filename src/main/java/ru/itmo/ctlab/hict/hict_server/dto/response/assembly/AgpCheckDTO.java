package ru.itmo.ctlab.hict.hict_server.dto.response.assembly;

import ru.itmo.ctlab.hict.hict_library.assembly.AGPInput;
import ru.itmo.ctlab.hict.hict_library.assembly.AGPProcessor.ContigAGPRecord;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_library.domain.ContigDescriptor;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** A read-only check of the parsed input against the active map. */
public record AgpCheckDTO(String sha256, int rowsRead, int objectCount, int componentCount,
                          long warningCount, long errorCount, long problemLineCount,
                          int matchingComponents, int matchingObjects, int unknownNames,
                          boolean objectsAreMapContigs, List<String> objectNames, long finestResolutionBp,
                          long collapsedComponents, boolean canApply, String applyError,
                          List<AGPInput.Problem> problems) {
  public static AgpCheckDTO inspect(AGPInput.Checked input, ChunkedFile file, String sha256) {
    final var components = input.records().stream().filter(ContigAGPRecord.class::isInstance)
      .map(ContigAGPRecord.class::cast).toList();
    final var objectLengths = new LinkedHashMap<String, Long>();
    input.records().forEach(record -> objectLengths.merge(record.getScaffoldName(), record.getInterScaffoldEndIncl(), Math::max));

    final var resolved = new LinkedHashMap<String, Optional<ContigDescriptor>>();
    final var unknown = new LinkedHashSet<String>();
    final var intervals = new LinkedHashMap<String, List<ContigAGPRecord>>();
    int componentMatches = 0;
    String invalidInterval = null;
    for (final var component : components) {
      final String name = component.getContigName();
      final var descriptor = resolved.computeIfAbsent(name, key -> resolve(file, key)).orElse(null);
      if (descriptor == null) {
        unknown.add(name);
        continue;
      }
      componentMatches++;
      final long start = component.getIntraContigStartBpIncl() - 1, end = component.getIntraContigEndBpIncl();
      final long offset = descriptor.getOffsetInSourceFASTA();
      if (invalidInterval == null && (start < offset || end - offset > descriptor.getLengthBp())) {
        invalidInterval = "The interval for component '" + name + "' falls outside its source contig in the map.";
      }
      intervals.computeIfAbsent(descriptor.getContigNameInSourceFASTA(), ignored -> new ArrayList<>()).add(component);
    }

    final var mapObjects = new LinkedHashMap<String, ContigDescriptor>();
    file.getContigTree().getOrderedContigList().forEach(contig -> {
      final var descriptor = contig.descriptor();
      if (objectLengths.containsKey(descriptor.getContigName())) mapObjects.put(descriptor.getContigName(), descriptor);
    });
    final boolean objectsAreMapContigs = !objectLengths.isEmpty() && mapObjects.size() == objectLengths.size() && !unknown.isEmpty();
    final boolean exactObjectSpans = objectsAreMapContigs && mapObjects.entrySet().stream().allMatch(entry ->
      entry.getValue().getLengthBp() == objectLengths.get(entry.getKey()));
    final long finest = Arrays.stream(file.getResolutions()).filter(resolution -> resolution > 0).min().orElse(1L);
    final long collapsed = exactObjectSpans ? components.stream().filter(component -> {
      final long length = objectLengths.get(component.getScaffoldName());
      return rounded(component.getInterScaffoldStartIncl() - 1, length, finest)
        == rounded(component.getInterScaffoldEndIncl(), length, finest);
    }).count() : 0;

    String applyError = null;
    if (!input.hasConsistentLayout()) applyError = "The remaining rows do not describe a complete, consistent layout.";
    else if (objectsAreMapContigs) applyError = "The AGP objects are already contigs in the map. The components belong to an earlier assembly.";
    else if (!unknown.isEmpty()) applyError = "Some AGP component names do not match any contig in the map.";
    else if (invalidInterval != null) applyError = invalidInterval;
    else applyError = overlappingComponent(intervals);

    final long warnings = input.problems().stream().filter(issue -> !issue.isError()).map(AGPInput.Problem::kind).distinct().count();
    final long errors = input.problems().stream().filter(AGPInput.Problem::isError).count();
    final long lines = input.problems().stream().filter(AGPInput.Problem::isError).mapToInt(AGPInput.Problem::line).distinct().count();
    return new AgpCheckDTO(sha256, input.rowsRead(), objectLengths.size(), components.size(), warnings, errors, lines,
      componentMatches, mapObjects.size(), unknown.size(), objectsAreMapContigs, List.copyOf(mapObjects.keySet()),
      finest, collapsed, applyError == null, applyError, input.problems());
  }

  private static Optional<ContigDescriptor> resolve(ChunkedFile file, String name) {
    try { return Optional.of(file.resolveContigDescriptorByName(name)); }
    catch (IllegalArgumentException unknown) { return Optional.empty(); }
  }

  private static long rounded(long position, long length, long bin) {
    final long lower = position - position % bin;
    final long upper = lower + Math.min(bin, length - lower);
    return position - lower < upper - position ? lower : upper;
  }

  private static String overlappingComponent(Map<String, List<ContigAGPRecord>> intervals) {
    for (final var group : intervals.entrySet()) {
      group.getValue().sort(Comparator.comparingLong(ContigAGPRecord::getIntraContigStartBpIncl));
      long last = 0;
      for (var row : group.getValue()) {
        if (row.getIntraContigStartBpIncl() <= last) {
          return "AGP intervals for source contig '" + group.getKey() + "' overlap or are duplicated.";
        }
        last = row.getIntraContigEndBpIncl();
      }
    }
    return null;
  }
}
