package ru.itmo.ctlab.hict.hict_library.converters.engine;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/** Packs disjoint ranges of 64-bit values into complete, encodable chunks. */
public final class ChunkAssembler {
  private final long length;
  private final int chunkElements;
  private final ByteOrder order;
  private final Map<Long, Pending> pending = new HashMap<>();
  private final Set<Long> completedAhead = new HashSet<>();
  private long completedThrough;

  public ChunkAssembler(long length, int chunkElements, ByteOrder order) {
    if (length < 0 || chunkElements < 1) {
      throw new IllegalArgumentException("Invalid output dataset or chunk length");
    }
    Math.multiplyExact(chunkElements, Long.BYTES);
    this.length = length;
    this.chunkElements = chunkElements;
    this.order = order;
  }

  public void append(long offset, long[] values, Consumer<Chunk> completed, BooleanSupplier cancelled) {
    place(offset, values.length, (chunk, start, count) -> chunk.asLongBuffer().put(values, start, count),
      completed, cancelled);
  }

  public void append(long offset, double[] values, Consumer<Chunk> completed, BooleanSupplier cancelled) {
    place(offset, values.length, (chunk, start, count) -> chunk.asDoubleBuffer().put(values, start, count),
      completed, cancelled);
  }

  private void place(long offset, int elements, ValueWriter put, Consumer<Chunk> completed,
                     BooleanSupplier cancelled) {
    if (offset < completedThrough || offset > length || elements > length - offset) {
      throw new IllegalArgumentException("Chunk values overlap completed output or exceed its length");
    }
    for (int source = 0; source < elements;) {
      if (cancelled.getAsBoolean()) {
        throw new CancellationException("Chunk assembly cancelled");
      }
      final long start = offset - offset % chunkElements;
      if (completedAhead.contains(start)) {
        throw new IllegalArgumentException("Chunk values overlap completed output");
      }
      final int first = (int) (offset - start);
      final int valid = (int) Math.min(chunkElements, length - start);
      final int amount = Math.min(elements - source, valid - first);
      if (amount == valid && !pending.containsKey(start)) {
        final var bytes = emptyChunk();
        put.write(bytes, source, amount);
        markComplete(start, valid);
        completed.accept(new Chunk(start, valid, bytes.array()));
      } else {
        final var buffer = pending.computeIfAbsent(start, ignored -> new Pending(emptyChunk(), new BitSet(valid)));
        final int limit = first + amount;
        final int overlap = buffer.written().nextSetBit(first);
        if (overlap >= 0 && overlap < limit) {
          throw new IllegalArgumentException("Chunk values overlap pending output");
        }
        buffer.bytes().position(first * Long.BYTES);
        put.write(buffer.bytes(), source, amount);
        buffer.written().set(first, limit);
        if (buffer.written().nextClearBit(0) == valid) {
          pending.remove(start);
          markComplete(start, valid);
          completed.accept(new Chunk(start, valid, buffer.bytes().array()));
        }
      }
      source += amount;
      offset += amount;
    }
  }

  private ByteBuffer emptyChunk() {
    return ByteBuffer.allocate(chunkElements * Long.BYTES).order(order);
  }

  private void markComplete(long start, int valid) {
    if (start != completedThrough) {
      completedAhead.add(start);
      return;
    }
    completedThrough += valid;
    while (completedAhead.remove(completedThrough)) {
      completedThrough += Math.min(chunkElements, length - completedThrough);
    }
  }

  public void verifyComplete() {
    if (completedThrough != length) {
      throw new IllegalStateException("Expected " + length + " output values but output has a gap at " + completedThrough);
    }
  }

  public record Chunk(long offset, int elements, byte[] bytes) {
  }

  private record Pending(ByteBuffer bytes, BitSet written) {
  }

  @FunctionalInterface
  private interface ValueWriter {
    void write(ByteBuffer chunk, int start, int length);
  }
}
