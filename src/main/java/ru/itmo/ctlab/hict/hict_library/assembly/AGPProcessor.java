/*
 * MIT License
 *
 * Copyright (c) 2021-2026. Aleksandr Serdiukov, Anton Zamyatin, Aleksandr Sinitsyn, Vitalii Dravgelis and Computer Technologies Laboratory ITMO University team.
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

package ru.itmo.ctlab.hict.hict_library.assembly;

import lombok.AccessLevel;
import lombok.Getter;
import lombok.NonNull;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jetbrains.annotations.NotNull;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_library.domain.ContigDescriptor;
import ru.itmo.ctlab.hict.hict_library.domain.ContigDirection;
import ru.itmo.ctlab.hict.hict_library.domain.ScaffoldDescriptor;
import ru.itmo.ctlab.hict.hict_library.trees.ContigTree;
import ru.itmo.ctlab.hict.hict_library.trees.ScaffoldTree;

import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.stream.Stream;

/**
 * Following <a href="https://www.ncbi.nlm.nih.gov/assembly/agp/AGP_Specification/">AGP Specification v2.1</a>.
 */
@Slf4j
@RequiredArgsConstructor
public class AGPProcessor {
  private final @NotNull ChunkedFile chunkedFile;
  // Preserve gap annotations only while the corresponding oriented adjacency survives editing.
  private record Edge(int left, ContigDirection leftDirection, int right, ContigDirection rightDirection) {
    Edge reversed() { return new Edge(right, flip(rightDirection), left, flip(leftDirection)); }
    private static ContigDirection flip(ContigDirection d) { return d == ContigDirection.FORWARD ? ContigDirection.REVERSED : ContigDirection.FORWARD; }
  }
  private Map<Edge, List<GapAGPRecord>> importedGaps = Map.of();
  private Map<Integer, ContigAGPRecord> importedComponents = Map.of();
  public record Annotations(Map<Edge, List<GapAGPRecord>> gaps, Map<Integer, ContigAGPRecord> components) {}
  public Annotations snapshotAnnotations() { return new Annotations(importedGaps, importedComponents); }
  public void restoreAnnotations(Annotations state) {
    importedGaps = state.gaps(); importedComponents = state.components();
  }

  private static Edge edge(ContigTree.ContigTuple left, ContigTree.ContigTuple right) {
    return new Edge(left == null ? -1 : left.descriptor().getContigId(), left == null ? ContigDirection.FORWARD : left.direction(),
      right == null ? -1 : right.descriptor().getContigId(), right == null ? ContigDirection.FORWARD : right.direction());
  }
  private void rememberAnnotations(List<AGPFileRecord> records, List<ContigTree.ContigTuple> tuples) {
    var gaps = new HashMap<Edge, List<GapAGPRecord>>();
    var components = new HashMap<Integer, ContigAGPRecord>();
    var grouped = new LinkedHashMap<String, List<AGPFileRecord>>();
    for (var record : records) grouped.computeIfAbsent(record.scaffoldName, k -> new ArrayList<>()).add(record);
    int index = 0;
    for (var group : grouped.values()) {
      ContigTree.ContigTuple previous = null;
      var pending = new ArrayList<GapAGPRecord>();
      for (var record : group) {
        if (record instanceof GapAGPRecord gap) { pending.add(gap); continue; }
        var current = tuples.get(index++);
        components.put(current.descriptor().getContigId(), (ContigAGPRecord)record);
        gaps.put(edge(previous, current), List.copyOf(pending));
        pending.clear(); previous = current;
      }
      if (previous != null) gaps.put(edge(previous, null), List.copyOf(pending));
    }
    importedGaps = Map.copyOf(gaps); importedComponents = Map.copyOf(components);
  }
  private static List<GapAGPRecord> gapsBetween(Annotations annotations, ContigTree.ContigTuple left, ContigTree.ContigTuple right) {
    var key = edge(left, right);
    var found = annotations.gaps().get(key);
    if (found != null) return found;
    // Terminal sentinels have no orientation; normalize it when reversing the edge.
    var reversed = key.reversed();
    reversed = new Edge(reversed.left, reversed.left < 0 ? ContigDirection.FORWARD : reversed.leftDirection,
      reversed.right, reversed.right < 0 ? ContigDirection.FORWARD : reversed.rightDirection);
    found = annotations.gaps().get(reversed);
    return found == null ? null : found.reversed();
  }



  public List<AGPFileRecord> parseRecords(final @NotNull @NonNull Reader reader) throws IOException, NoSuchFieldException {
    return parseRecordsFromReader(reader);
  }

  public static @NotNull List<@NotNull AGPFileRecord> parseRecordsFromReader(final @NotNull @NonNull Reader reader) throws IOException, NoSuchFieldException {
    final var checked = AGPInput.read(reader);
    if (checked.hasErrors()) {
      final var issue = checked.problems().stream().filter(AGPInput.Problem::isError).findFirst().orElseThrow();
      throw new IllegalArgumentException(issue.summary());
    }
    return checked.records();
  }

  /** Reject ambiguous coordinates before they can reorder a tree or mix contact bins. */
  public static void validateLayout(final List<AGPFileRecord> records) {
    final var order = new LayoutOrder();
    for (int i = 0; i < records.size(); i++) {
      final var record = records.get(i);
      requireIdentifier(record.getScaffoldName(), "object", i + 1);
      final var position = order.check(record.getScaffoldName(), record.getInterScaffoldStartIncl(),
        record.getInterScaffoldEndIncl(), record.getPartNumber());
      if (position != null) throw new IllegalArgumentException("AGP record " + (i + 1) + ": " + position);
      final var fields = recordProblem(record);
      if (fields != null) throw new IllegalArgumentException("AGP record " + (i + 1) + ": " + fields);
    }
  }

  /** Advance from the declared coordinates so one wrong row does not implicate every later row. */
  static final class LayoutOrder {
    private final Set<String> completedObjects = new HashSet<>();
    private String object;
    private long previousEnd;
    private int previousPart;

    String check(String name, long begin, long end, int part) {
      boolean repeated = false;
      if (!name.equals(object)) {
        if (object != null) completedObjects.add(object);
        object = name;
        repeated = completedObjects.contains(object);
        previousEnd = 0L;
        previousPart = 0;
      }
      final long expectedStart = previousEnd + 1L;
      final int expectedPart = previousPart + 1;
      if (begin > 0 && end >= begin && part > 0) {
        previousEnd = end;
        previousPart = part;
      }
      if (repeated) return "Object '" + object + "' occurs in multiple non-contiguous groups.";
      if (begin < 1L || end < begin || begin != expectedStart || part != expectedPart) {
        return "For object '" + object + "': expected start " + expectedStart + " and part " + expectedPart
          + ", found start " + begin + " and part " + part
          + ". Object coordinates must be contiguous and non-overlapping.";
      }
      return null;
    }
  }

  static String recordProblem(final AGPFileRecord record) {
    final long length = record.getInterScaffoldEndIncl() - record.getInterScaffoldStartIncl() + 1L;
    if (record instanceof ContigAGPRecord contig) {
      final long start = contig.getIntraContigStartBpIncl(), end = contig.getIntraContigEndBpIncl();
      if (start < 1L || end < start || end - start + 1L != length) return "The component and object lengths differ.";
      if (contig.getContigName().isEmpty() || contig.getContigName().chars().anyMatch(Character::isWhitespace)) {
        return "The component name must not be empty or contain whitespace.";
      }
    }
    if (record instanceof GapAGPRecord gap) {
      if (gap.getGapLength() <= 0 || gap.getGapLength() != length) return "The gap length must match the object interval.";
      final var evidence = gap.getLinkageEvidence();
      final boolean invalidEvidence = gap.isLinkage() ? evidence.contains(LinkageEvidence.NA)
        : evidence.stream().anyMatch(value -> value != LinkageEvidence.NA && value != LinkageEvidence.OTHER);
      if (evidence.isEmpty() || invalidEvidence) {
        return "Use evidence na when linkage is no and linkage evidence when linkage is yes.";
      }
      final boolean invalidLinkage = switch (gap.getGapType()) {
        case SCAFFOLD, CONTAMINATION -> !gap.isLinkage();
        case CONTIG, CENTROMERE, SHORT_ARM, HETEROCHROMATIN, TELOMERE -> gap.isLinkage();
        case REPEAT, OTHER -> false;
      };
      if (invalidLinkage) return "The gap type does not agree with whether the gap is linked.";
    }
    return null;
  }

  private static void requireIdentifier(final String value, final String field, final int record) {
    if (value == null || value.isEmpty() || (field.equals("object") && value.startsWith("#"))
      || value.chars().anyMatch(Character::isWhitespace)) {
      throw new IllegalArgumentException("AGP record " + record + ": " + field + " identifier must be nonempty and contain no whitespace.");
    }
  }

  public static void writeRecordsAsAgp(final @NotNull List<@NotNull AGPFileRecord> records,
                                       final @NotNull Path outputPath) throws IOException {
    validateLayout(records);
    final var parent = outputPath.getParent();
    if (parent != null) {
      Files.createDirectories(parent);
    }
    try (final var writer = Files.newBufferedWriter(outputPath, StandardCharsets.UTF_8)) {
      for (final var record : records) {
        writer.write(record.toString());
        writer.newLine();
      }
    }
  }

  public AGPImportPlan.ImportReport importRecords(final List<AGPFileRecord> records,
      final AGPImportPlan.MissingComponentsPolicy policy) {
    return importRecords(records, policy, Map.of());
  }

  public AGPImportPlan.ImportReport importRecords(final List<AGPFileRecord> records,
      final AGPImportPlan.MissingComponentsPolicy policy, Map<AGPNames.Interval, String> importedNames) {
    return importRecords(records, policy, component ->
      chunkedFile.resolveContigDescriptorByName(component.getContigName()), false, importedNames);
  }

  private AGPImportPlan.ImportReport importRecords(List<AGPFileRecord> records,
      AGPImportPlan.MissingComponentsPolicy policy,
      java.util.function.Function<ContigAGPRecord, ContigDescriptor> resolveComponent) {
    return importRecords(records, policy, resolveComponent, false, Map.of());
  }

  public AGPImportPlan.ImportReport importRecordsWithSharedBins(List<AGPFileRecord> records,
      AGPImportPlan.MissingComponentsPolicy policy) {
    return importRecords(records, policy, component -> {
      final var named = chunkedFile.resolveContigDescriptorByName(component.getContigName());
      final long start = component.getIntraContigStartBpIncl() - 1, end = component.getIntraContigEndBpIncl();
      // Current aliases can resolve an older, start-owned slice. Use immutable
      // original ATUs so late attachment does not inherit that slice's omissions.
      return chunkedFile.getOriginalDescriptors().values().stream().filter(d ->
        d.getContigNameInSourceFASTA().equals(named.getContigNameInSourceFASTA())
          && start >= d.getOffsetInSourceFASTA() && end <= d.getOffsetInSourceFASTA() + d.getLengthBp())
        .findFirst().orElseThrow(() -> new IllegalArgumentException("No original bins cover the synchronized component"));
    }, true, Map.of());
  }

  private AGPImportPlan.ImportReport importRecords(List<AGPFileRecord> records,
      AGPImportPlan.MissingComponentsPolicy policy,
      java.util.function.Function<ContigAGPRecord, ContigDescriptor> resolveComponent, boolean sharedBins,
      Map<AGPNames.Interval, String> importedNames) {
    // ChunkedFile holds both write locks. No live changes until both trees are ready.
    final var tree = chunkedFile.getContigTree();
    int nextId = tree.getContigDescriptors().keySet().stream().mapToInt(Integer::intValue).max().orElse(-1) + 1;
    final var plan = sharedBins
      ? AGPImportPlan.prepareComponents(records, chunkedFile.getOriginalDescriptors().values(),
          resolveComponent, nextId, policy, (parent, from, to, id) -> ExactContigSlice.slice(chunkedFile, parent, from, to, id), true)
      : AGPImportPlan.prepareComponents(records, chunkedFile.getOriginalDescriptors().values(),
          resolveComponent, chunkedFile.getResolutions(), nextId, policy);
    if (plan.report().requiresChoice()) return plan.report();
    // Validate the entire AGP above, including excluded rows. Only the chosen
    // active records contribute contigs, scaffold coordinates or annotations.
    final var unscaffolded = AGPImportPlan.unscaffoldedObjects(records);
    final var activeRecords = policy == AGPImportPlan.MissingComponentsPolicy.SCAFFOLDED_ONLY
      ? records.stream().filter(r -> !unscaffolded.contains(r.getScaffoldName())).toList() : records;
    final var preparedContigs = new ContigTree();
    for (var contig : plan.selected()) preparedContigs.appendContig(contig.descriptor(), contig.direction());
    if (policy == AGPImportPlan.MissingComponentsPolicy.APPEND_UNPLACED)
      for (var contig : plan.omitted()) preparedContigs.appendContig(contig.descriptor(), contig.direction());
    long length = preparedContigs.getOrderedContigList().stream().mapToLong(c -> c.descriptor().getLengthBp()).sum();
    final var preparedScaffolds = new ScaffoldTree(length);
    final var grouped = new LinkedHashMap<String, List<AGPFileRecord>>();
    for (var record : activeRecords) grouped.computeIfAbsent(record.scaffoldName, k -> new ArrayList<>()).add(record);
    long position = 0;
    for (var entry : grouped.entrySet()) {
      long span = entry.getValue().stream().filter(r -> r instanceof ContigAGPRecord)
        .mapToLong(r -> ((ContigAGPRecord)r).intraContigEndBpIncl - ((ContigAGPRecord)r).intraContigStartBpIncl + 1).sum();
      if (span > 0 && !unscaffolded.contains(entry.getKey())) {
        long gap = entry.getValue().stream().filter(r -> r instanceof GapAGPRecord).mapToLong(r -> ((GapAGPRecord)r).gapLength).max().orElse(0);
        preparedScaffolds.rescaffold(position, position + span, id -> new ScaffoldDescriptor(id, entry.getKey(), gap));
      }
      position += span;
    }
    // AGP can create new IDs even when its intervals are identical to the old ones.
    // Carry names across by source interval while leaving the new bin geometry intact.
    final var overrides = chunkedFile.getContigNameOverrides();
    final var namesByInterval = new HashMap<AGPNames.Interval, String>();
    final var claimed = new HashSet<>(importedNames.values());
    for (var tuple : tree.getOrderedContigList()) {
      var contig = tuple.descriptor();
      var name = overrides.get(contig.getContigId());
      if (name != null && !claimed.contains(name)) namesByInterval.put(new AGPNames.Interval(contig), name);
    }
    namesByInterval.putAll(importedNames);
    final var activeNames = new HashMap<Integer, String>();
    for (var tuple : preparedContigs.getOrderedContigList()) {
      var contig = tuple.descriptor();
      var name = namesByInterval.get(new AGPNames.Interval(contig));
      if (name != null && !name.equals(contig.getContigName())) activeNames.put(contig.getContigId(), name);
    }
    rememberAnnotations(activeRecords, plan.selected());
    tree.getContigDescriptors().putAll(preparedContigs.getContigDescriptors());
    tree.commitRoot(preparedContigs.getRoot());
    chunkedFile.getScaffoldTree().replaceWith(preparedScaffolds);
    overrides.clear();
    overrides.putAll(activeNames);
    chunkedFile.getScaffoldNameOverrides().clear();
    return plan.report();
  }

  public ContigDescriptor resolveSessionComponent(int id, String sourceName, long start, long length) {
    return resolveSessionComponent(id, sourceName, start, length, false);
  }

  private ContigDescriptor resolveSessionComponent(int id, String sourceName, long start, long length, boolean sharedBins) {
    final var known = chunkedFile.getContigTree().getContigDescriptors().get(id);
    if (known != null) {
      if (!known.getContigNameInSourceFASTA().equals(sourceName)
        || known.getOffsetInSourceFASTA() != start || known.getLengthBp() != length) {
        throw new IllegalArgumentException("Session component ID refers to a different source interval");
      }
      if (!sharedBins || known.isSharedBinSlice()) return known;
    }
    final long end = Math.addExact(start, length);
    final var original = chunkedFile.getOriginalDescriptors().values().stream()
      .filter(contig -> contig.getContigNameInSourceFASTA().equals(sourceName)
        && start >= contig.getOffsetInSourceFASTA()
        && end <= contig.getOffsetInSourceFASTA() + contig.getLengthBp())
      .findFirst().orElseThrow(() -> new IllegalArgumentException("Session component is outside the original source interval"));
    final long origin = original.getOffsetInSourceFASTA();
    final var slice = sharedBins ? ExactContigSlice.slice(chunkedFile, original, start - origin, end - origin, id)
      : AGPImportPlan.slice(original, start - origin, end - origin, id, chunkedFile.getResolutions());
    if (slice.getContigId() != id) {
      throw new IllegalArgumentException("Session component does not preserve the original component ID");
    }
    return slice;
  }

  public void importSessionRecords(Reader input, List<Integer> componentIds) throws IOException, NoSuchFieldException {
    importSessionRecords(input, componentIds, Set.of());
  }

  public void importSessionRecords(Reader input, List<Integer> componentIds, Set<Integer> sharedBinIds) throws IOException, NoSuchFieldException {
    final var records = parseRecords(input);
    final var components = records.stream().filter(ContigAGPRecord.class::isInstance)
      .map(ContigAGPRecord.class::cast).toList();
    if (components.size() != componentIds.size()) {
      throw new IllegalArgumentException("Session AGP component count differs from the saved assembly");
    }
    final var ids = new IdentityHashMap<ContigAGPRecord, Integer>();
    for (int i = 0; i < components.size(); i++) ids.put(components.get(i), componentIds.get(i));
    final var contigLock = chunkedFile.getContigTree().getRootLock().writeLock();
    final var scaffoldLock = chunkedFile.getScaffoldTree().getRootLock().writeLock();
    contigLock.lock();
    scaffoldLock.lock();
    try {
      importRecords(records, AGPImportPlan.MissingComponentsPolicy.EXCLUDE, component -> {
        final long start = component.getIntraContigStartBpIncl() - 1;
        return resolveSessionComponent(ids.get(component), component.getContigName(), start,
          component.getIntraContigEndBpIncl() - start, sharedBinIds.contains(ids.get(component)));
      });
    } finally {
      scaffoldLock.unlock();
      contigLock.unlock();
    }
  }

  public Stream<String> getAGPStream(final long spacerLength) {
    return this.getAGPRecords(spacerLength).stream().map(r -> r + "\n");
  }

  public Stream<String> getAGPStream() {
    return getAGPStream(AssemblyExportSettings.gapLengthBp());
  }

  public @NotNull List<@NotNull AGPFileRecord> getAGPRecords(final long spacerLength) {
    return buildAGPRecords(AssemblyExportSettings.requireGapLength(spacerLength));
  }

  /** Internal synchronization must not apply the user's export-only gap override. */
  public @NotNull List<@NotNull AGPFileRecord> getAssemblyAGPRecords() {
    return buildAGPRecords(null);
  }

  private @NotNull List<@NotNull AGPFileRecord> buildAGPRecords(final Long outputGapLength) {
    var root = chunkedFile.snapshotAssembly();
    return buildAGPRecords(outputGapLength, ContigTree.orderedContigs(root.contigs()),
      ScaffoldTree.orderedScaffolds(root.scaffolds().root()), root.contigNames().entries(),
      root.scaffoldNames().entries(), root.annotations());
  }

  public record Export(List<String> header, List<AGPFileRecord> records,
                       Map<String, AGPNames.Interval> componentSequences) {}

  /** Capture one layout for the downloadable AGP and its optional matching FASTA. */
  public Export exportLayout(boolean preserveGaps, long spacerLength, boolean renamedComponents) {
    final var root = chunkedFile.snapshotAssembly();
    final var contigs = ContigTree.orderedContigs(root.contigs());
    final var names = root.contigNames().entries();
    final var originalRecords = buildAGPRecords(preserveGaps ? null : AssemblyExportSettings.requireGapLength(spacerLength),
      contigs, ScaffoldTree.orderedScaffolds(root.scaffolds().root()), names, root.scaffoldNames().entries(), root.annotations());
    final var header = new ArrayList<String>();
    final var exported = new ArrayList<AGPFileRecord>();
    final var sequences = new LinkedHashMap<String, AGPNames.Interval>();
    final var ordered = contigs.iterator();
    for (final var row : originalRecords) {
      if (!(row instanceof ContigAGPRecord component)) {
        exported.add(row);
        continue;
      }
      final var contig = ordered.next().descriptor();
      final String name = names.get(contig.getContigId());
      final var interval = new AGPNames.Interval(component);
      if (name != null && !name.equals(contig.getContigName())) {
        header.add(AGPNames.NAME + "\t" + interval.columns() + "\t" + name);
      }
      if (renamedComponents) {
        final String identifier = name == null ? contig.getContigName() : name;
        if (sequences.putIfAbsent(identifier, interval) != null) {
          throw new IllegalArgumentException("More than one contig is named '" + identifier + "'. Use unique names before exporting matching components.");
        }
        header.add(AGPNames.ALIAS + "\t" + identifier + "\t" + interval.columns());
        exported.add(new AGPNames.Interval(identifier, 1, interval.length()).inRow(component));
      } else {
        exported.add(row);
      }
    }
    if (!header.isEmpty()) header.addFirst(AGPNames.VERSION);
    return new Export(List.copyOf(header), List.copyOf(exported), Collections.unmodifiableMap(sequences));
  }

  public @NotNull List<@NotNull AGPFileRecord> assemblyRecords(
      List<ContigTree.ContigTuple> contigs, List<ScaffoldTree.ScaffoldTuple> scaffolds,
      Map<Integer, String> contigNames, Map<Long, String> scaffoldNames, Annotations annotations) {
    return buildAGPRecords(null, contigs, scaffolds, contigNames, scaffoldNames, annotations);
  }

  private @NotNull List<@NotNull AGPFileRecord> buildAGPRecords(Long outputGapLength,
      List<ContigTree.ContigTuple> contigs, List<ScaffoldTree.ScaffoldTuple> scaffolds,
      Map<Integer, String> contigNames, Map<Long, String> scaffoldNames, Annotations annotations) {
    final var result = new ArrayList<AGPFileRecord>();
  final var scaffoldedContigs = groupContigsIntoScaffolds(contigs, scaffolds);

  for (final var sc : scaffoldedContigs) {
    final var scaffold = sc.scaffoldTuple().scaffoldDescriptor();
    assert (scaffold != null || (sc.contigs().size() == 1)) : "Unscaffolded contig must always represent unique unscaffolded segment";
    final var scaffoldName = (scaffold != null) ? scaffoldNames.getOrDefault(scaffold.scaffoldId(), scaffold.scaffoldName()) : String.format(
      "unscaffolded_%s",
      contigNames.getOrDefault(sc.contigs().get(0).descriptor().getContigId(), sc.contigs().get(0).descriptor().getContigName())
    );

    final long spacerLength = outputGapLength != null ? outputGapLength : scaffold != null ? scaffold.spacerLength() : 0L;

    var positionBp = 1L;
    int partNumber = 1;

    for (int contigIndex = 0; contigIndex <= sc.contigs().size(); contigIndex++) {
      var previous = contigIndex == 0 ? null : sc.contigs().get(contigIndex - 1);
      var current = contigIndex == sc.contigs().size() ? null : sc.contigs().get(contigIndex);
      var gaps = outputGapLength == null ? gapsBetween(annotations, previous, current) : null;
      if (gaps != null) {
        for (var gap : gaps) {
          result.add(new GapAGPRecord(scaffoldName, positionBp, Math.addExact(positionBp, gap.gapLength - 1),
            partNumber++, gap.gapLength, gap.gapType, gap.linkage, gap.linkageEvidence, gap.componentType));
          positionBp = Math.addExact(positionBp, gap.gapLength);
        }
      } else if (previous != null && current != null && spacerLength > 0) {
        result.add(new GapAGPRecord(scaffoldName, positionBp, Math.addExact(positionBp, spacerLength - 1),
          partNumber++, spacerLength, AGPGapType.SCAFFOLD, true, LinkageEvidence.PROXIMITY_LIGATION));
        positionBp = Math.addExact(positionBp, spacerLength);
      }
      if (current == null) break;
      var descriptor = current.descriptor();
      var annotation = annotations.components().get(descriptor.getContigId());
      var orientation = current.direction() == ContigDirection.FORWARD ? AGPContigOrientation.PLUS : AGPContigOrientation.MINUS;
      if (annotation != null && current.direction() == ContigDirection.FORWARD &&
          (annotation.contigOrientation == AGPContigOrientation.UNKNOWN || annotation.contigOrientation == AGPContigOrientation.IRRELEVANT))
        orientation = annotation.contigOrientation;
      result.add(new ContigAGPRecord(scaffoldName, positionBp, Math.addExact(positionBp, descriptor.getLengthBp() - 1),
        partNumber++, descriptor.getContigNameInSourceFASTA(), 1L + descriptor.getOffsetInSourceFASTA(),
        Math.addExact(descriptor.getOffsetInSourceFASTA(), descriptor.getLengthBp()), orientation,
        annotation == null ? AGPComponentType.WGS_CONTIG : annotation.componentType));
      positionBp = Math.addExact(positionBp, descriptor.getLengthBp());
    }
  }

    validateLayout(result);
    return result;
  }

  protected @NotNull List<@NotNull ScaffoldedContigs> groupContigsIntoScaffolds(
    final @NotNull List<ContigTree.@NotNull ContigTuple> contigs,
    final List<ScaffoldTree.@NotNull ScaffoldTuple> scaffolds
  ) {
    var positionBp = 0L;
    var positionInScaffoldList = 0;

    final List<ScaffoldedContigs> scaffoldedContigs = new ArrayList<>();

    for (final var ctgTuple : contigs) {
      while (positionInScaffoldList < scaffolds.size() && scaffolds.get(positionInScaffoldList).scaffoldBordersBP().endBP() <= positionBp) {
        ++positionInScaffoldList;
      }

      if (
        (positionInScaffoldList < scaffolds.size())
          && (scaffolds.get(positionInScaffoldList).scaffoldDescriptor() != null)
          && (scaffolds.get(positionInScaffoldList).scaffoldBordersBP().startBP() <= positionBp)
          && (positionBp < scaffolds.get(positionInScaffoldList).scaffoldBordersBP().endBP())
      ) {
        final var currentScaffoldTuple = scaffolds.get(positionInScaffoldList);
        assert currentScaffoldTuple.scaffoldDescriptor() != null;
        if (scaffoldedContigs.size() > 0) {
          final var lastTuple = scaffoldedContigs.get(scaffoldedContigs.size() - 1);
          if (currentScaffoldTuple.scaffoldDescriptor().equals(lastTuple.scaffoldTuple().scaffoldDescriptor())) {
            lastTuple.contigs().add(ctgTuple);
            positionBp += ctgTuple.descriptor().getLengthBp();
          } else {
            scaffoldedContigs.add(new ScaffoldedContigs(currentScaffoldTuple, new ArrayList<>(List.of(ctgTuple))));
            positionBp += ctgTuple.descriptor().getLengthBp();
          }
        } else {
          scaffoldedContigs.add(new ScaffoldedContigs(currentScaffoldTuple, new ArrayList<>(List.of(ctgTuple))));
          positionBp += ctgTuple.descriptor().getLengthBp();
        }
      } else {
        scaffoldedContigs.add(new ScaffoldedContigs(
          new ScaffoldTree.ScaffoldTuple(
            null,
            new ScaffoldDescriptor.ScaffoldBordersBP(
              positionBp,
              positionBp + ctgTuple.descriptor().getLengthBp()
            )
          ),
          List.of(ctgTuple)
        ));
        positionBp += ctgTuple.descriptor().getLengthBp();
      }
    }

    return scaffoldedContigs;
  }

  public enum AGPComponentType {
    ACTIVE_FINISHING,
    DRAFT_HTG,
    FINISHED_HTG,
    WHOLE_GENOME_FINISHING,
    OTHER_SEQUENCE,
    PRE_DRAFT,
    WGS_CONTIG,
    GAP_WITH_SPECIFIED_SIZE,
    GAP_OF_UNKNOWN_SIZE
  }

  public enum AGPGapType {
    SCAFFOLD,
    //a gap between two sequence contigs in a scaffold (superscaffold or ultra-scaffold).
    CONTIG,
    //    an unspanned gap between two sequence contigs.
    CENTROMERE,
    //    a gap inserted for the centromere.
    SHORT_ARM,
    //    a gap inserted at the start of an acrocentric chromosome.
    HETEROCHROMATIN,
    //    a gap inserted for an especially large region of heterochromatic sequence (may also include the centromere).
    TELOMERE,
    //    a gap inserted for the telomere.
    REPEAT,
    //    an unresolvable repeat.
    CONTAMINATION,
    OTHER
  }


  public enum LinkageEvidence {
    NA,
    //    used when no linkage is being asserted (column 8b is 'no')
    PAIRED_ENDS,
    //    paired sequences from the two ends of a DNA fragment, mate-pairs and molecular-barcoding.
    ALIGN_GENUS,
    //    alignment to a reference genome within the same genus.
    ALIGN_XGENUS,
    //    alignment to a reference genome within another genus.
    ALIGN_TRNSCPT,
    //    alignment to a transcript from the same species.
    WITHIN_CLONE,
    //    sequence on both sides of the gap is derived from the same clone, but the gap is not spanned by paired-ends. The adjacent sequence contigs have unknown order and orientation.
    CLONE_CONTIG,
    //    linkage is provided by a clone contig in the tiling path (TPF). For example, a gap where there is a known clone, but there is not yet sequence for that clone.
    MAP,
    //    linkage asserted using a non-sequence based map such as RH, linkage, fingerprint or optical.
    PCR,
    //    PCR using primers on both sides of the gap.
    PROXIMITY_LIGATION,
    //    ligation of segments of DNA that were brought into proximity in chromatin (Hi-C and related technologies).
    STROBE,
    //    strobe sequencing.
    UNSPECIFIED,
    OTHER
  }

  public enum AGPContigOrientation {
    PLUS,
    MINUS,
    UNKNOWN,
    IRRELEVANT
  }

  protected record ScaffoldedContigs(
    @NotNull ScaffoldTree.ScaffoldTuple scaffoldTuple,
    @NotNull List<ContigTree.@NotNull ContigTuple> contigs
  ) {
  }

  @Getter
  @RequiredArgsConstructor(access = AccessLevel.PROTECTED)
  public static sealed class AGPFileRecord permits ContigAGPRecord, GapAGPRecord {
    private final @NotNull String scaffoldName;
    private final long interScaffoldStartIncl;
    private final long interScaffoldEndIncl;
    private final int partNumber;

    @Override
    public boolean equals(Object obj) {
      if (obj == this) return true;
      if (obj == null || obj.getClass() != this.getClass()) return false;
      var that = (AGPFileRecord) obj;
      return Objects.equals(this.scaffoldName, that.scaffoldName) &&
        this.interScaffoldStartIncl == that.interScaffoldStartIncl &&
        this.interScaffoldEndIncl == that.interScaffoldEndIncl &&
        this.partNumber == that.partNumber;
    }

    @Override
    public int hashCode() {
      return Objects.hash(scaffoldName, interScaffoldStartIncl, interScaffoldEndIncl, partNumber);
    }

    @Override
    public String toString() {
      return String.format(
        "%s\t%d\t%d\t%d",
        this.scaffoldName,
        this.interScaffoldStartIncl,
        this.interScaffoldEndIncl,
        this.partNumber
      );
    }
  }

  @Getter
  public static final class GapAGPRecord extends AGPFileRecord {
    private final long gapLength;
    private final @NotNull AGPGapType gapType;
    private final boolean linkage;
    private final @NotNull List<LinkageEvidence> linkageEvidence;
    private final @NotNull AGPComponentType componentType;

    public GapAGPRecord(
      final @NotNull String scaffoldName,
      final long interScaffoldStartIncl,
      final long interScaffoldEndIncl,
      final int partNumber,
      final long gapLength,
      final @NotNull AGPGapType gapType,
      final boolean linkage,
      final @NotNull LinkageEvidence linkageEvidence
    ) {
      this(scaffoldName, interScaffoldStartIncl, interScaffoldEndIncl, partNumber,
        gapLength, gapType, linkage, List.of(linkageEvidence), AGPComponentType.GAP_WITH_SPECIFIED_SIZE);
    }

    public GapAGPRecord(
      final String scaffoldName, final long interScaffoldStartIncl, final long interScaffoldEndIncl,
      final int partNumber, final long gapLength, final AGPGapType gapType, final boolean linkage,
      final List<LinkageEvidence> linkageEvidence, final AGPComponentType componentType
    ) {
      super(
        scaffoldName,
        interScaffoldStartIncl,
        interScaffoldEndIncl,
        partNumber
      );
      this.gapLength = gapLength;
      this.gapType = gapType;
      this.linkage = linkage;
      this.linkageEvidence = List.copyOf(linkageEvidence);
      if (componentType != AGPComponentType.GAP_WITH_SPECIFIED_SIZE && componentType != AGPComponentType.GAP_OF_UNKNOWN_SIZE) {
        throw new IllegalArgumentException("Gap component type must be N or U");
      }
      this.componentType = componentType;
    }

    @Override
    public boolean equals(Object obj) {
      if (obj == this) return true;
      if (obj == null || obj.getClass() != this.getClass()) return false;
      var that = (GapAGPRecord) obj;
      return super.equals(that) && this.componentType == that.componentType && this.gapLength == that.gapLength &&
        Objects.equals(this.gapType, that.gapType) &&
        this.linkage == that.linkage &&
        Objects.equals(this.linkageEvidence, that.linkageEvidence);
    }

    @Override
    public int hashCode() {
      return Objects.hash(super.hashCode(), componentType, gapLength, gapType, linkage, linkageEvidence);
    }

    @Override
    public String toString() {
      return String.format(
        "%s\t%s\t%d\t%s\t%s\t%s",
        super.toString(),
        this.componentType == AGPComponentType.GAP_OF_UNKNOWN_SIZE ? "U" : "N",
        this.gapLength,
        this.gapType.toString().toLowerCase(Locale.ROOT),
        this.linkage ? "yes" : "no",
        String.join(";", linkageEvidence.stream().map(e -> e == LinkageEvidence.PAIRED_ENDS
          ? "paired-ends" : e.name().toLowerCase(Locale.ROOT)).toList())
      );
    }
  }

  @Getter
  public static final class ContigAGPRecord extends AGPFileRecord {
    private final @NotNull String contigName;
    private final long intraContigStartBpIncl;
    private final long intraContigEndBpIncl;
    private final @NotNull AGPContigOrientation contigOrientation;
    private final @NotNull AGPComponentType componentType;

    public ContigAGPRecord(
      final @NotNull String scaffoldName,
      final long interScaffoldStartIncl,
      final long interScaffoldEndIncl,
      final int partNumber,
      final @NotNull String contigName,
      final long intraContigStartBpIncl,
      final long intraContigEndBpIncl,
      final @NotNull AGPContigOrientation contigOrientation
    ) {
      this(scaffoldName, interScaffoldStartIncl, interScaffoldEndIncl, partNumber, contigName,
        intraContigStartBpIncl, intraContigEndBpIncl, contigOrientation, AGPComponentType.WGS_CONTIG);
    }

    public ContigAGPRecord(
      final String scaffoldName, final long interScaffoldStartIncl, final long interScaffoldEndIncl,
      final int partNumber, final String contigName, final long intraContigStartBpIncl,
      final long intraContigEndBpIncl, final AGPContigOrientation contigOrientation,
      final AGPComponentType componentType
    ) {
      super(
        scaffoldName,
        interScaffoldStartIncl,
        interScaffoldEndIncl,
        partNumber
      );
      this.contigName = contigName;
      this.intraContigStartBpIncl = intraContigStartBpIncl;
      this.intraContigEndBpIncl = intraContigEndBpIncl;
      this.contigOrientation = contigOrientation;
      if (componentType == AGPComponentType.GAP_WITH_SPECIFIED_SIZE || componentType == AGPComponentType.GAP_OF_UNKNOWN_SIZE) {
        throw new IllegalArgumentException("Sequence component cannot have gap type N or U");
      }
      this.componentType = componentType;
    }

    @Override
    public boolean equals(Object obj) {
      if (obj == this) return true;
      if (obj == null || obj.getClass() != this.getClass()) return false;
      var that = (ContigAGPRecord) obj;
      return super.equals(that) && this.componentType == that.componentType && Objects.equals(this.contigName, that.contigName) &&
        this.intraContigStartBpIncl == that.intraContigStartBpIncl &&
        this.intraContigEndBpIncl == that.intraContigEndBpIncl &&
        Objects.equals(this.contigOrientation, that.contigOrientation);
    }

    @Override
    public int hashCode() {
      return Objects.hash(super.hashCode(), componentType, contigName, intraContigStartBpIncl, intraContigEndBpIncl, contigOrientation);
    }

    @Override
    public String toString() {
      return String.format(
        "%s\t%s\t%s\t%d\t%d\t%s",
        super.toString(),
        switch (this.componentType) {
          case ACTIVE_FINISHING -> "A";
          case DRAFT_HTG -> "D";
          case FINISHED_HTG -> "F";
          case WHOLE_GENOME_FINISHING -> "G";
          case OTHER_SEQUENCE -> "O";
          case PRE_DRAFT -> "P";
          case WGS_CONTIG -> "W";
          default -> throw new IllegalStateException("Not a sequence component type");
        },
        this.contigName,
        this.intraContigStartBpIncl,
        this.intraContigEndBpIncl,
        switch (this.contigOrientation) {
          case PLUS -> "+";
          case MINUS -> "-";
          case UNKNOWN -> "?";
          case IRRELEVANT -> "na";
        }
      );
    }
  }

}
