package ru.itmo.ctlab.hict.hict_server.tracks;

import org.junit.jupiter.api.Test;
import ru.itmo.ctlab.hict.hict_library.assembly.AssemblySequenceLayout;
import ru.itmo.ctlab.hict.hict_library.assembly.AssemblySequenceSnapshot;
import ru.itmo.ctlab.hict.hict_library.assembly.AssemblySequenceSnapshot.Fragment;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class Track1DManagerSearchWarningTest {
  private final Fragment a = new Fragment("a", 0, 100, false);
  private final Fragment b = new Fragment("b", 0, 100, false);
  private final Fragment c = new Fragment("c", 0, 100, false);
  private final AssemblySequenceLayout original = layout(a, b, c);
  private final AssemblySequenceLayout edited = layout(new Fragment("a", 0, 100, true), b, c);
  private final SequenceSearchGeneration generation = new SequenceSearchGeneration(original, 0, Map.of("motif", 7));
  private final long[] joins = SequenceSearchGeneration.editedJoins(original, edited);

  @Test void marksHitsWithinOneQueryLengthOfTheEditedJoin() {
    assertArrayEquals(new long[]{100}, joins);
    assertNull(warning(original.sequence().slice(30, 37)));
    assertNull(warning(original.sequence().slice(108, 115)));
    assertEquals("Next to an edited join: rerun the search to check for new matches",
      warning(original.sequence().slice(107, 114)));
    assertEquals("Next to an edited join: rerun the search to check for new matches",
      warning(original.sequence().slice(0, 7)));
    assertNull(warning(original.sequence().slice(200, 207)), "the b–c join is unchanged");
  }

  @Test void disruptedMatchTakesPriorityAndUndoClearsTheWarning() {
    var metadata = metadata(original.sequence().slice(97, 104));
    assertEquals("Part of this match was moved by an edit",
      Track1DManager.searchHitWarning(metadata, edited.sequence().project(metadata.path()), joins));
    assertNull(Track1DManager.searchHitWarning(metadata, original.sequence().project(metadata.path()),
      SequenceSearchGeneration.editedJoins(original, original)));
  }

  @Test void preservesTheSearchBaselineInABedHeader() {
    var decoded = SequenceSearchGeneration.decodeHeader(generation.encodeHeader());
    assertEquals(generation.fingerprint(), decoded.fingerprint());
    assertEquals(generation.queryLengths(), decoded.queryLengths());
    var splitWithoutGap = layout(new Fragment("a", 0, 30, false), new Fragment("a", 30, 100, false), b, c);
    assertArrayEquals(new long[0], SequenceSearchGeneration.editedJoins(original, splitWithoutGap));
    var padded = new AssemblySequenceLayout(original.sequence(), List.of(new AssemblySequenceLayout.Gap(100, 20)));
    assertArrayEquals(new long[]{100}, SequenceSearchGeneration.editedJoins(original, padded));
  }

  private String warning(AssemblySequenceSnapshot path) {
    return Track1DManager.searchHitWarning(metadata(path), edited.sequence().project(path), joins);
  }

  private SequenceSearchMetadata metadata(AssemblySequenceSnapshot path) {
    return new SequenceSearchMetadata("hit", "motif", "motif", "+", path, generation.fingerprint(),
      "220,38,38", "37,99,235", generation);
  }

  private static AssemblySequenceLayout layout(Fragment... fragments) {
    return new AssemblySequenceLayout(new AssemblySequenceSnapshot(List.of(fragments)), List.of());
  }
}
