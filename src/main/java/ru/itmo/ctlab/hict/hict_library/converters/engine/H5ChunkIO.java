package ru.itmo.ctlab.hict.hict_library.converters.engine;

import ch.systemsx.cisd.hdf5.HDF5DataSet;
import hdf.hdf5lib.H5;
import hdf.hdf5lib.HDF5Constants;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.hdf5.HDF5LibraryInitializer;

/** Direct chunk access confined to the conversion's HDF5 I/O thread. */
public final class H5ChunkIO {
  private final Thread owner = Thread.currentThread();
  private final Bindings bindings;
  private final Consumer<String> log;

  private H5ChunkIO(Bindings bindings, Consumer<String> log) {
    this.bindings = bindings;
    this.log = log;
  }

  public static Optional<H5ChunkIO> forCurrentThread(Consumer<String> log) {
    if (!HDF5LibraryInitializer.hasJhdf5Feature("chunk-io-v1")) {
      log.accept("HICT_ENGINE using normal HDF5 I/O because JHDF5 lacks chunk-io-v1");
      return Optional.empty();
    }
    try {
      return Optional.of(new H5ChunkIO(Bindings.load(), log));
    } catch (NoSuchMethodException failure) {
      log.accept("HICT_ENGINE using normal HDF5 I/O because the chunk API is incomplete: " + failure.getMessage());
      return Optional.empty();
    }
  }

  /** Borrows the identifier for as long as the owning JHDF5 dataset stays open. */
  public Dataset dataset(HDF5DataSet dataset) {
    assertOwner();
    return new Dataset((long) invoke(bindings.datasetId(), dataset), dataset.getDataSetPath());
  }

  private static FilterPipeline filterPipeline(long datasetId) {
    final long plist = H5.H5Dget_create_plist(datasetId);
    try {
      if (H5.H5Pget_layout(plist) != HDF5Constants.H5D_CHUNKED) {
        return new FilterPipeline(false, List.of());
      }
      final int count = H5.H5Pget_nfilters(plist);
      final var filters = new ArrayList<Filter>(count);
      for (int index = 0; index < count; index++) {
        final var values = new int[32];
        final var size = new long[]{values.length};
        final var name = new String[1];
        final int id = H5.H5Pget_filter(plist, index, new int[1], size, values, 128, name, new int[1]);
        filters.add(new Filter(id, size[0] == 0 ? -1 : values[0], name[0]));
      }
      return new FilterPipeline(true, filters);
    } finally {
      H5.H5Pclose(plist);
    }
  }

  private void assertOwner() {
    if (Thread.currentThread() != owner) {
      throw new IllegalStateException("HDF5 chunk I/O must run on its owning I/O thread");
    }
  }

  private static Object invoke(Method method, Object target, Object... arguments) {
    try {
      return method.invoke(target, arguments);
    } catch (IllegalAccessException error) {
      throw new IllegalStateException("Cannot access the JHDF5 chunk API", error);
    } catch (InvocationTargetException error) {
      final Throwable cause = error.getCause();
      if (cause instanceof RuntimeException runtime) {
        throw runtime;
      }
      if (cause instanceof Error fatal) {
        throw fatal;
      }
      throw new IllegalStateException("The JHDF5 chunk API failed", cause);
    }
  }

  public record Filter(int id, int parameter, String name) {
  }

  public record FilterPipeline(boolean chunked, List<Filter> filters) {
    public FilterPipeline {
      filters = List.copyOf(filters);
    }
  }

  public record StoredChunk(int filterMask, byte[] bytes) {
  }

  public record ChunkInfo(long[] offset, int filterMask, long fileAddress, long storedBytes) {
  }

  public record NumericFormat(int width, ByteOrder order, boolean floatingPoint) {
  }

  public final class Dataset {
    private final long id;
    private final int rank;
    private final FilterPipeline filters;
    private final Optional<ChunkCodec> codec;

    private Dataset(long id, String path) {
      this.id = id;
      final long space = H5.H5Dget_space(id);
      try {
        rank = H5.H5Sget_simple_extent_ndims(space);
      } finally {
        H5.H5Sclose(space);
      }
      filters = filterPipeline(id);
      codec = codecFor(path, filters);
    }

    public FilterPipeline filters() {
      assertOwner();
      return filters;
    }

    public Optional<ChunkCodec> codec() {
      return codec;
    }

    public void extendVector(long length) {
      assertOwner();
      if (rank != 1 || length < 0) {
        throw new IllegalArgumentException("Expected a one-dimensional dataset and a nonnegative extent");
      }
      H5.H5Dset_extent(id, new long[]{length});
    }

    public Optional<NumericFormat> numericFormat() {
      assertOwner();
      final long type = H5.H5Dget_type(id);
      try {
        final int order = H5.H5Tget_order(type);
        final boolean bigEndian = order == HDF5Constants.H5T_ORDER_BE;
        final long width = H5.H5Tget_size(type);
        final int typeClass = H5.H5Tget_class(type);
        final long canonical;
        if (typeClass == HDF5Constants.H5T_INTEGER) {
          canonical = switch ((int) width) {
            case 1 -> bigEndian ? HDF5Constants.H5T_STD_I8BE : HDF5Constants.H5T_STD_I8LE;
            case 2 -> bigEndian ? HDF5Constants.H5T_STD_I16BE : HDF5Constants.H5T_STD_I16LE;
            case 4 -> bigEndian ? HDF5Constants.H5T_STD_I32BE : HDF5Constants.H5T_STD_I32LE;
            case 8 -> bigEndian ? HDF5Constants.H5T_STD_I64BE : HDF5Constants.H5T_STD_I64LE;
            default -> -1;
          };
        } else if (typeClass == HDF5Constants.H5T_FLOAT && width == Double.BYTES) {
          canonical = bigEndian ? HDF5Constants.H5T_IEEE_F64BE : HDF5Constants.H5T_IEEE_F64LE;
        } else {
          return Optional.empty();
        }
        if (canonical < 0 || !H5.H5Tequal(type, canonical)) {
          return Optional.empty();
        }
        return Optional.of(new NumericFormat((int) width, bigEndian ? ByteOrder.BIG_ENDIAN : ByteOrder.LITTLE_ENDIAN,
          typeClass == HDF5Constants.H5T_FLOAT));
      } finally {
        H5.H5Tclose(type);
      }
    }

    public long numChunks() {
      assertOwner();
      return (long) invoke(bindings.count(), null, id, HDF5Constants.H5S_ALL);
    }

    public ChunkInfo chunkInfo(long index) {
      assertOwner();
      final var offset = new long[rank];
      final var mask = new int[1];
      final var addressAndSize = new long[2];
      invoke(bindings.info(), null, id, HDF5Constants.H5S_ALL, index, offset, mask, addressAndSize);
      return new ChunkInfo(offset, mask[0], addressAndSize[0], addressAndSize[1]);
    }

    public StoredChunk readChunk(long[] offset) {
      assertOwner();
      final long storedBytes = (long) invoke(bindings.size(), null, id, offset);
      if (storedBytes == 0) {
        throw new IllegalArgumentException("No stored chunk at the requested offset");
      }
      final var bytes = new byte[Math.toIntExact(storedBytes)];
      final var mask = new int[1];
      invoke(bindings.read(), null, id, HDF5Constants.H5P_DEFAULT, offset, mask, bytes);
      return new StoredChunk(mask[0], bytes);
    }

    public void writeChunk(long[] offset, int filterMask, byte[] bytes) {
      assertOwner();
      invoke(bindings.write(), null, id, HDF5Constants.H5P_DEFAULT, filterMask, offset, bytes);
    }
  }

  private Optional<ChunkCodec> codecFor(String path, FilterPipeline pipeline) {
    if (!pipeline.chunked()) {
      log.accept("HICT_ENGINE using normal HDF5 I/O for " + path + " because it is not chunked");
      return Optional.empty();
    }
    final var filters = new ArrayList<ChunkCodec.Filter>(pipeline.filters().size());
    for (final var filter : pipeline.filters()) {
      final int argument = filter.parameter();
      if (filter.id() == HDF5Constants.H5Z_FILTER_SHUFFLE && argument > 0) {
        filters.add(new ChunkCodec.Filter(ChunkCodec.Kind.SHUFFLE, argument));
      } else if (filter.id() == HDF5Constants.H5Z_FILTER_DEFLATE && argument >= 0 && argument <= 9) {
        filters.add(new ChunkCodec.Filter(ChunkCodec.Kind.DEFLATE, argument));
      } else {
        log.accept("HICT_ENGINE using normal HDF5 I/O for " + path + " because the filter "
          + filter.name() + " (" + filter.id() + ") is unsupported");
        return Optional.empty();
      }
    }
    return Optional.of(new ChunkCodec(filters));
  }

  // Resolve the extensions at runtime so the frozen JHDF5 tag still builds.
  private record Bindings(Method datasetId, Method count, Method info, Method size, Method read, Method write) {
    static Bindings load() throws NoSuchMethodException {
      return new Bindings(
        HDF5DataSet.class.getMethod("getDataSetId"),
        H5.class.getMethod("H5Dget_num_chunks", long.class, long.class),
        H5.class.getMethod("H5Dget_chunk_info", long.class, long.class, long.class,
          long[].class, int[].class, long[].class),
        H5.class.getMethod("H5Dget_chunk_storage_size", long.class, long[].class),
        H5.class.getMethod("H5Dread_chunk", long.class, long.class, long[].class, int[].class, byte[].class),
        H5.class.getMethod("H5Dwrite_chunk", long.class, long.class, int.class, long[].class, byte[].class));
    }
  }
}
