package ru.itmo.ctlab.hict.fixtures;

import ch.systemsx.cisd.hdf5.HDF5Factory;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.hdf5.HDF5LibraryInitializer;
import ru.itmo.ctlab.hict.hict_library.converters.ConversionOptions;
import ru.itmo.ctlab.hict.hict_library.converters.McoolToHictConverter;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.TreeMap;

/** Small real Cooler -> HiCT inputs. No downloaded data or native converter executable. */
public final class ReinforcementHdf5Fixture {
  public static final long LENGTH = 17;
  // Each row is one upper-triangle contact at source bp coordinates, then count.
  public static final long[][] CONTACTS = {{0, 0, 1}, {1, 5, 3}, {6, 9, 7}, {16, 16, 11}};

  private ReinforcementHdf5Fixture() { }

  public static Path create(Path directory, String name, List<Long> resolutions) throws Exception {
    return create(directory, name, resolutions, LENGTH, CONTACTS);
  }

  public static Path create(Path directory, String name, List<Long> resolutions, long length, long[][] contacts) throws Exception {
    Files.createDirectories(directory);
    var input = directory.resolve(name + ".mcool");
    var output = directory.resolve(name + ".hict.hdf5");
    if (Files.exists(input) || Files.exists(output))
      throw new IllegalArgumentException("Fixture output already exists: " + name);
    HDF5LibraryInitializer.initializeHDF5Library();
    try (var writer = HDF5Factory.open(input.toFile())) {
      writer.string().writeArray("/chroms/name", new String[]{"tiny"});
      writer.int64().writeArray("/chroms/length", new long[]{length});
      for (long resolution : resolutions) {
        int bins = Math.toIntExact(Math.ceilDiv(length, resolution));
        String root = "/resolutions/" + resolution + "/";
        long[] starts = new long[bins], ends = new long[bins], offsets = new long[bins + 1];
        var pixels = new TreeMap<Long, Long>();
        for (var contact : contacts) {
          long key = (contact[0] / resolution) * bins + contact[1] / resolution;
          pixels.merge(key, contact[2], Long::sum);
        }
        var rows = new ArrayList<Long>();
        var cols = new ArrayList<Long>();
        var counts = new ArrayList<Long>();
        for (int row = 0; row < bins; row++) {
          starts[row] = row * resolution;
          ends[row] = Math.min(length, starts[row] + resolution);
          offsets[row] = rows.size();
          for (var entry : pixels.subMap((long) row * bins, (long) (row + 1) * bins).entrySet()) {
            rows.add((long) row); cols.add(entry.getKey() % bins); counts.add(entry.getValue());
          }
        }
        offsets[bins] = rows.size();
        writer.int64().writeArray(root + "indexes/chrom_offset", new long[]{0, bins});
        writer.int64().writeArray(root + "indexes/bin1_offset", offsets);
        writer.int64().writeArray(root + "bins/chrom", new long[bins]);
        writer.int64().writeArray(root + "bins/start", starts);
        writer.int64().writeArray(root + "bins/end", ends);
        writer.int64().writeArray(root + "pixels/bin1_id", rows.stream().mapToLong(Long::longValue).toArray());
        writer.int64().writeArray(root + "pixels/bin2_id", cols.stream().mapToLong(Long::longValue).toArray());
        writer.int64().writeArray(root + "pixels/count", counts.stream().mapToLong(Long::longValue).toArray());
      }
    }
    new McoolToHictConverter().convert(new ConversionOptions(input, output, resolutions, 64, 1,
      ConversionOptions.CompressionAlgorithm.DEFLATE, ConversionOptions.NO_AGP, false, 1, false,
      ConversionOptions.ExportMode.INTERNAL), ignored -> { });
    return output;
  }

  public static Path zeroBin(Path directory) throws Exception {
    var levels = List.of(5000L, 25000L);
    long[] lengths = {25000, 25000, 30007, 22313};
    String[] names = {"chr1", "chr2", "chr3", "unplaced"};
    var path = create(directory, "zero-bin", levels, lengths[0] + lengths[1] + lengths[2],
      new long[][]{{0, 0, 7}, {24000, 25000, 31}, {40000, 50500, 19}, {80006, 80006, 11}});
    try (var file = HDF5Factory.open(path.toFile())) {
      for (var key : List.of("contig_name", "contig_length_bp", "ordered_contig_ids", "contig_direction", "contig_scaffold_id"))
        if (file.object().exists("/contig_info/" + key)) file.object().delete("/contig_info/" + key);
      file.string().writeArray("/contig_info/contig_name", names);
      file.int64().writeArray("/contig_info/contig_length_bp", lengths);
      file.int64().writeArray("/contig_info/ordered_contig_ids", new long[]{0, 1, 2, 3});
      file.int64().writeArray("/contig_info/contig_direction", new long[]{1, 1, 1, 1});
      file.int64().writeArray("/contig_info/contig_scaffold_id", new long[]{-1, -1, -1, -1});
      for (long bp : levels) {
        String root = "/resolutions/" + bp;
        long left = lengths[0] / bp, middle = lengths[1] / bp, right = Math.ceilDiv(lengths[2], bp);
        for (var key : List.of("/contigs/contig_length_bins", "/contigs/contig_hide_type", "/contigs/atl", "/atl/basis_atu"))
          file.object().delete(root + key);
        file.int64().writeArray(root + "/contigs/contig_length_bins", new long[]{left, middle, right, 0});
        file.int8().writeArray(root + "/contigs/contig_hide_type", new byte[]{1, 1, 1, 0});
        file.int64().writeMatrix(root + "/contigs/atl", new long[][]{{0, 0}, {1, 1}, {2, 2}});
        file.int64().writeMatrix(root + "/atl/basis_atu", new long[][]{
          {0, 0, left, 1}, {0, left, left + middle, 1}, {0, left + middle, left + middle + right, 1}});
      }
    }
    var random = new Random(20261203);
    var bases = new StringBuilder();
    for (int i = 0; i < 31000; i++) bases.append("ACGT".charAt(random.nextInt(4)));
    var fasta = new StringBuilder();
    for (int i = 0; i < names.length; i++) {
      fasta.append('>').append(names[i]).append('\n');
      String sequence = i == 3 ? "T".repeat((int) lengths[i]) : bases.substring(0, (int) lengths[i]);
      for (int start = 0; start < sequence.length(); start += 80)
        fasta.append(sequence, start, Math.min(start + 80, sequence.length())).append('\n');
    }
    Files.writeString(directory.resolve("zero-bin.fa"), fasta);
    Files.writeString(directory.resolve("zero-bin.bed"), "chr1\t1\t8\tleft landmark\nchr2\t12002\t12014\tacross cut\n"
      + "chr3\t30000\t30007\tright landmark\nunplaced\t5\t12\thidden landmark\n");
    return path;
  }

  public static void main(String[] args) throws Exception {
    if (args.length == 2 && args[0].equals("layer-half")) {
      var contacts = new ArrayList<long[]>();
      for (int row = 0; row < 1_280; row += 3) {
        for (int col = row; col < 1_280; col += 3) {
          contacts.add(new long[]{row * 1000L, col * 1000L, 2 + (row + col) % 17});
        }
      }
      create(Path.of(args[1]), "layer-half", List.of(1000L, 4000L), 1_280_000L, contacts.toArray(long[][]::new));
      return;
    }
    if (args.length == 2 && args[0].equals("zero-bin")) {
      zeroBin(Path.of(args[1]));
      return;
    }
    if (args.length == 2 && args[0].equals("statistics")) {
      create(Path.of(args[1]), "scan", List.of(4L), 2052,
        new long[][]{{0, 0, 2}, {2048, 2048, 8}, {0, 2048, 4}});
      return;
    }
    if (args.length == 2 && args[0].equals("long-offset")) {
      create(Path.of(args[1]), "long-source", List.of(1_000_000_000L, 2_000_000_000L), 3_000_000_017L,
        new long[][]{{0, 0, 1}, {2_500_000_001L, 3_000_000_016L, 7}, {3_000_000_016L, 3_000_000_016L, 11}});
      return;
    }
    if (args.length == 2 && args[0].equals("mixed-pyramids")) {
      final var directory = Path.of(args[1]);
      final long[][] landmarks = {{101, 211, 500}, {420, 537, 700}, {960, 1001, 900}, {12016, 12016, 1100}};
      create(directory, "mixed-primary", List.of(4L, 10L), 12017, landmarks);
      create(directory, "mixed-fine", List.of(1L), 12017, landmarks);
      create(directory, "mixed-coarse", List.of(25L), 12017, landmarks);
      create(directory, "mixed-disjoint", List.of(3L, 7L), 12017, landmarks);
      create(directory, "mixed-interleaved", List.of(2L, 4L, 6L, 10L, 15L), 12017, landmarks);
      return;
    }
    if (args.length != 1) throw new IllegalArgumentException("Supply a fresh fixture output directory");
    Path directory = Path.of(args[0]);
    create(directory, "tiny-primary", List.of(4L, 10L));
    create(directory, "tiny-extrema", List.of(4L), LENGTH, new long[][]{{0, 4, 17}, {16, 16, 83}});
    create(directory, "tiny-disjoint", List.of(3L, 7L));
    create(directory, "tiny-unrelated", List.of(3L, 7L), LENGTH + 1, CONTACTS);
    create(directory, "tiny-fine", List.of(1L));
    create(directory, "tiny-coarse", List.of(25L));
    Files.writeString(directory.resolve("tiny.fa"), ">tiny synthetic 17 bp fixture\nACGTRYMKSWBDHVNAC\n");
    Files.writeString(directory.resolve("tiny-two-scaffolds.agp"), """
      first\t1\t8\t1\tW\ttiny\t1\t8\t+
      second\t1\t9\t1\tW\ttiny\t9\t17\t+
      """);
  }
}
