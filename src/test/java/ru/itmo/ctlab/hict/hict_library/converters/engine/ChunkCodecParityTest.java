package ru.itmo.ctlab.hict.hict_library.converters.engine;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import ch.systemsx.cisd.hdf5.HDF5Factory;
import ch.systemsx.cisd.hdf5.HDF5FloatStorageFeatures;
import ch.systemsx.cisd.hdf5.HDF5IntStorageFeatures;
import ch.systemsx.cisd.hdf5.HDF5StorageLayout;
import ch.systemsx.cisd.hdf5.IHDF5Reader;
import ch.systemsx.cisd.hdf5.IHDF5Writer;
import hdf.hdf5lib.H5;
import hdf.hdf5lib.HDF5Constants;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class ChunkCodecParityTest {
  private static final int LENGTH = 19;
  private static final int CHUNK = 8;

  @TempDir
  Path temporary;

  @AfterEach
  void releaseCodecWorkspace() {
    ChunkCodec.releaseThreadBuffers();
  }

  @ParameterizedTest
  @MethodSource("cases")
  void readsJHdf5ChunksAndWritesBackThroughTheCodec(ValueKind kind, int level, boolean shuffle)
    throws Exception {
    final var io = directIo();
    final String label = kind.name().toLowerCase(java.util.Locale.ROOT) + "-" + level + "-" + shuffle;
    final var file = temporary.resolve(label + ".h5");
    try (var writer = HDF5Factory.open(file.toFile())) {
      create(writer, "/source", kind, level, shuffle);
      create(writer, "/destination", kind, level, shuffle);
      writeSource(writer, kind);
    }

    byte[] expected;
    try (var writer = HDF5Factory.open(file.toFile());
         var sourceHandle = writer.object().openDataSet("/source");
         var destinationHandle = writer.object().openDataSet("/destination")) {
      expected = values(writer, "/source", kind);
      final var source = io.dataset(sourceHandle);
      final var destination = io.dataset(destinationHandle);
      final var codec = source.codec().orElseThrow();
      assertEquals(source.filters(), destination.filters());
      assertEquals(3, source.numChunks());
      final var positions = new HashSet<Long>();
      for (long index = 0; index < source.numChunks(); index++) {
        final var info = source.chunkInfo(index);
        assertTrue(positions.add(info.offset()[0]));
        assertTrue(info.fileAddress() >= 0);
        final var stored = source.readChunk(info.offset());
        assertEquals(info.filterMask(), stored.filterMask());
        assertEquals(info.storedBytes(), stored.bytes().length);
        final var decoded = codec.decode(stored.bytes(), stored.filterMask(), CHUNK * kind.width, () -> false);
        final int start = Math.toIntExact(info.offset()[0]) * kind.width;
        final int end = Math.min(expected.length, start + decoded.length);
        assertArrayEquals(Arrays.copyOfRange(expected, start, end), Arrays.copyOf(decoded, end - start));
        final int mask = index == 0 ? (1 << source.filters().filters().size()) - 1 : 0;
        destination.writeChunk(info.offset(), mask, codec.encode(decoded, mask, () -> false));
      }
      assertEquals(new HashSet<>(List.of(0L, 8L, 16L)), positions);
    }

    try (var reader = HDF5Factory.openForReading(file.toFile())) {
      assertArrayEquals(expected, values(reader, "/destination", kind));
    }
    copyForIndependentRead(file);
  }

  private static Stream<Arguments> cases() {
    return Arrays.stream(ValueKind.values()).flatMap(kind -> IntStream.of(0, 1, 6, 9).boxed()
      .flatMap(level -> Stream.of(false, true).map(shuffle -> Arguments.of(kind, level, shuffle))));
  }

  private static void create(IHDF5Writer writer, String path, ValueKind kind, int level, boolean shuffle) {
    final byte deflation = (byte) level;
    final var integers = HDF5IntStorageFeatures.build().noScaling().deflateLevel(deflation)
      .shuffleBeforeDeflate(shuffle).storageLayout(HDF5StorageLayout.CHUNKED).features();
    final var floats = HDF5FloatStorageFeatures.build().noScaling().deflateLevel(deflation)
      .shuffleBeforeDeflate(shuffle).storageLayout(HDF5StorageLayout.CHUNKED).features();
    switch (kind) {
      case INT32 -> writer.int32().createArray(path, LENGTH, CHUNK, integers);
      case INT64 -> writer.int64().createArray(path, LENGTH, CHUNK, integers);
      case FLOAT64 -> writer.float64().createArray(path, LENGTH, CHUNK, floats);
    }
  }

  private static void writeSource(IHDF5Writer writer, ValueKind kind) {
    switch (kind) {
      case INT32 -> writer.int32().writeArrayBlockWithOffset("/source",
        IntStream.range(0, LENGTH).map(i -> i * 321 - 97).toArray(), LENGTH, 0);
      case INT64 -> writer.int64().writeArrayBlockWithOffset("/source",
        IntStream.range(0, LENGTH).mapToLong(i -> (1L << 42) - i * 191L).toArray(), LENGTH, 0);
      case FLOAT64 -> writer.float64().writeArrayBlockWithOffset("/source",
        IntStream.range(0, LENGTH).mapToDouble(i -> 0.125 - i * 1.5).toArray(), LENGTH, 0);
    }
  }

  private static byte[] values(IHDF5Reader reader, String path, ValueKind kind) {
    final var data = ByteBuffer.allocate(LENGTH * kind.width).order(ByteOrder.LITTLE_ENDIAN);
    switch (kind) {
      case INT32 -> IntStream.of(reader.int32().readArray(path)).forEach(data::putInt);
      case INT64 -> Arrays.stream(reader.int64().readArray(path)).forEach(data::putLong);
      case FLOAT64 -> Arrays.stream(reader.float64().readArray(path)).forEach(data::putDouble);
    }
    return data.array();
  }

  @Test
  void rejectsCrossThreadNativeCallsAndUsesNormalIoForContiguousDatasets() throws Exception {
    final var io = directIo();
    final var file = temporary.resolve("contiguous.h5").toFile();
    try (var writer = HDF5Factory.open(file)) {
      writer.int32().writeArray("/flat", new int[]{9, 3, 4}, HDF5IntStorageFeatures.INT_CONTIGUOUS);
      try (var handle = writer.object().openDataSet("/flat")) {
        final var dataset = io.dataset(handle);
        assertTrue(dataset.codec().isEmpty());
        final var request = new FutureTask<>(dataset::numChunks);
        Thread.ofPlatform().daemon().start(request);
        final var failure = assertThrows(ExecutionException.class, () -> request.get(2, TimeUnit.SECONDS));
        assertInstanceOf(IllegalStateException.class, failure.getCause());
      }
    }
  }

  @Test
  void usesNormalIoForUnsupportedFilters() throws Exception {
    final var io = directIo();
    final int[] values = {5, 9, 17, 2, 20, 0};
    try (var writer = HDF5Factory.open(temporary.resolve("scaled.h5").toFile())) {
      writer.int32().createArray("/scaled", values.length, 4, HDF5IntStorageFeatures.createIntegerScaling(0));
      writer.int32().writeArrayBlockWithOffset("/scaled", values, values.length, 0);
      try (var handle = writer.object().openDataSet("/scaled")) {
        final var dataset = io.dataset(handle);
        assertTrue(dataset.filters().chunked());
        assertTrue(dataset.filters().filters().stream()
          .anyMatch(filter -> filter.id() == HDF5Constants.H5Z_FILTER_SCALEOFFSET));
        assertTrue(dataset.codec().isEmpty());
        assertArrayEquals(values, writer.int32().readArray("/scaled"));
      }
    }
  }

  @Test
  void supportsFilterOrderMasksRemaindersAndCancellation() {
    final var bytes = new byte[4099];
    new Random(194).nextBytes(bytes);
    final var codec = new ChunkCodec(List.of(
      new ChunkCodec.Filter(ChunkCodec.Kind.DEFLATE, 0),
      new ChunkCodec.Filter(ChunkCodec.Kind.SHUFFLE, 8),
      new ChunkCodec.Filter(ChunkCodec.Kind.DEFLATE, 9)));
    for (int mask = 0; mask < 8; mask++) {
      final var stored = codec.encode(bytes, mask, () -> false);
      assertArrayEquals(bytes, codec.decode(stored, mask, bytes.length, () -> false));
    }
    assertThrows(CancellationException.class, () -> codec.encode(bytes, 0, () -> true));
    assertThrows(IllegalArgumentException.class, () -> codec.decode(new byte[]{1, 2}, 0, bytes.length, () -> false));
  }

  private static void copyForIndependentRead(Path file) throws IOException {
    final String output = System.getenv("HICT_CODEC_QA_OUTPUT_DIR");
    if (output != null && !output.isBlank()) {
      Files.copy(file, Files.createDirectories(Path.of(output)).resolve(file.getFileName()));
    }
  }

  private static H5ChunkIO directIo() throws Exception {
    final var io = H5ChunkIO.forCurrentThread(ignored -> {});
    final String packagedJar = System.getProperty("hict.test.packagedCodecJar");
    if (packagedJar != null) {
      assertTrue(io.isPresent(), "The portable package must expose JHDF5 chunk-io-v1");
      final var expected = Path.of(packagedJar).toRealPath();
      for (final var type : List.of(ChunkCodec.class, H5.class)) {
        final var loaded = Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI());
        assertEquals(expected, loaded.toRealPath(), type.getName());
      }
    }
    assumeTrue(io.isPresent(), "Requires JHDF5 chunk-io-v1");
    return io.orElseThrow();
  }

  private enum ValueKind {
    INT32(4), INT64(8), FLOAT64(8);

    private final int width;

    ValueKind(int width) {
      this.width = width;
    }
  }
}
