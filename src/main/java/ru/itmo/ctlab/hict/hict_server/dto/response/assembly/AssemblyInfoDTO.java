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
import ru.itmo.ctlab.hict.hict_library.trees.ScaffoldTree;

import java.util.List;
import java.util.Map;

public record AssemblyInfoDTO(@NotNull List<@NotNull ContigDescriptorDTO> contigDescriptors,
                              @NotNull List<@NotNull ScaffoldDescriptorDTO> scaffoldDescriptors) {

  public static @NotNull AssemblyInfoDTO generateFromChunkedFile(final @NotNull ChunkedFile chunkedFile) {
    final @NotNull var assemblyInfo = chunkedFile.getAssemblyInfo();
    return new AssemblyInfoDTO(
      assemblyInfo.contigs().stream().map(ctg -> ContigDescriptorDTO.fromEntity(ctg, chunkedFile)).toList(),
      assemblyInfo.scaffolds().stream().map(scaffold -> ScaffoldDescriptorDTO.fromEntity(scaffold, chunkedFile)).toList()
    );
  }

  public static AssemblyInfoDTO fromSnapshot(ChunkedFile file, List<ContigTree.ContigTuple> contigs,
      List<ScaffoldTree.ScaffoldTuple> scaffolds, Map<Integer, String> contigNames, Map<Long, String> scaffoldNames) {
    return new AssemblyInfoDTO(
      contigs.stream().map(contig -> ContigDescriptorDTO.fromSnapshot(contig, file, contigNames)).toList(),
      scaffolds.stream().map(scaffold -> ScaffoldDescriptorDTO.fromSnapshot(scaffold, scaffoldNames)).toList()
    );
  }
}
