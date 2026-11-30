package ru.itmo.ctlab.hict.hict_library.converters.engine;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.HashMap;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ChunkAssemblerTest {
  @Test
  void preservesFloatingPointBitsWhileFillingDisjointRanges() {
    final long nan = 0x7ff8_0000_0000_0001L;
    final var order = ByteOrder.LITTLE_ENDIAN;
    final var chunks = new HashMap<Long, ChunkAssembler.Chunk>();
    final var assembler = new ChunkAssembler(5, 3, order);
    assembler.append(2, new double[]{Double.longBitsToDouble(nan), -0.0}, chunk -> chunks.put(chunk.offset(), chunk),
      () -> false);
    assembler.append(4, new double[]{1.25}, chunk -> chunks.put(chunk.offset(), chunk), () -> false);
    assembler.append(0, new double[]{0.0, -1.0}, chunk -> chunks.put(chunk.offset(), chunk), () -> false);
    assembler.verifyComplete();

    final var first = ByteBuffer.wrap(chunks.get(0L).bytes()).order(order);
    assertEquals(0, first.getLong());
    assertEquals(Double.doubleToRawLongBits(-1.0), first.getLong());
    assertEquals(nan, first.getLong());
    final var edge = chunks.get(3L);
    final var last = ByteBuffer.wrap(edge.bytes()).order(order);
    assertEquals(2, edge.elements());
    assertEquals(Double.doubleToRawLongBits(-0.0), last.getLong());
    assertEquals(Double.doubleToRawLongBits(1.25), last.getLong());
    assertEquals(0, last.getLong());
  }
}
