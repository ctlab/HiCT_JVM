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

package ru.itmo.ctlab.hict.hict_server.dto.response.assembly;

import org.jetbrains.annotations.NotNull;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.ChunkedFile;
import ru.itmo.ctlab.hict.hict_library.trees.ContigTree;

import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

public record ContigDescriptorDTO(
  int contigId,
  String contigName,
  String contigOriginalName,
  String contigSourceName,
  long contigOffsetInSource,
  int contigDirection,
  long contigLengthBp,
  Map<Long, Long> contigLengthBins,
  Map<Long, Integer> contigPresenceAtResolution,
  Map<Long, Long> contigBinOffsets,
  @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
  boolean contigSharedBinSlice
) {

  public static @NotNull ContigDescriptorDTO fromEntity(final @NotNull ContigTree.ContigTuple ctg, final @NotNull ChunkedFile chunkedFile) {
    return fromSnapshot(ctg, chunkedFile, chunkedFile.getContigNameOverrides());
  }

  static @NotNull ContigDescriptorDTO fromSnapshot(ContigTree.ContigTuple ctg, ChunkedFile chunkedFile,
                                                   java.util.Map<Integer, String> nameOverrides) {
    final var resolutions = chunkedFile.getResolutions();
    final var originalName = ctg.descriptor().getContigName();
    return new ContigDescriptorDTO(
      ctg.descriptor().getContigId(),
      nameOverrides.getOrDefault(ctg.descriptor().getContigId(), originalName),
      originalName,
      ctg.descriptor().getContigNameInSourceFASTA(),
      ctg.descriptor().getOffsetInSourceFASTA(),
      ctg.direction().ordinal(),
      ctg.descriptor().getLengthBp(),
      IntStream.range(1, resolutions.length).boxed().collect(Collectors.toMap(resIdx -> resolutions[resIdx], resIdx -> ctg.descriptor().getLengthBinsAtResolution()[resIdx])),
      IntStream.range(1, resolutions.length).boxed().collect(Collectors.toMap(resIdx -> resolutions[resIdx], resIdx -> ctg.descriptor().getPresenceAtResolution().get(resIdx).ordinal())),
      chunkedFile.firstOwnedBinOffsets(ctg.descriptor()), ctg.descriptor().isSharedBinSlice()
    );
  }

}
