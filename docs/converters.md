# Matrix converters

HiCT imports Cooler matrices into `.hict.hdf5` and exports stored matrices to `.mcool` or `.cool`. Server jobs run the same converter entry points in a child JVM. The server reads progress and log messages from the child, then publishes the completed output atomically. Cancel stops the child's process tree and removes its staging files.

## Export methods

- **All resolutions from this map** writes the stored levels in the selected assembly order. A `.mcool` includes all stored levels. A `.cool` holds one level and defaults to the finest. The CLI accepts `--resolutions` to select a subset. Direct preserves genuine source weights and can optionally run hictk ICE after export.
- **Rebuild with hictk** exports the chosen stored base as a temporary Cooler and coarsens it into the requested levels. Targets must be multiples of the base. Choose ICE, SCALE, VC or no balancing. This method requires integer contact counts and an available hictk installation.

For example, `hict convert hict-to-mcool --input=source.hict.hdf5 --output=output.mcool --export-mode=hictk --base-resolution=1000 --resolutions=1000,5000,10000 --balance=ice`.

## Engine and compatibility

One conversion thread owns the HDF5 handles and the write order. Workers share a memory-governed queue across resolutions and run decode, mapping and encoding tasks. Import plans work in source row ranges. Direct integer export remaps contacts into output row bands, spills when needed, then sorts and combines duplicates before writing Cooler pixels and indexes. Floating-point and approximate exports use parallel decode with ordered replay through their existing accumulation algorithms.

The converter compatibility check compares object paths, dataset types, dimensions, bit-exact values, chunk dimensions, filters and attribute types and values. Compressed bytes and physical HDF5 layout can vary. Exported Cooler pixel arrays can have unlimited maximum dimensions, as in Cooler. Worker count and supported memory budgets must preserve the logical result.

The normal engine uses raw HDF5 chunk I/O when the runtime exposes `chunk-io-v1` and the dataset supports a recognized codec and layout. Ordinary HDF5 reads and writes handle other datasets and runtimes without direct chunk support. Use `--converter-engine legacy` or `HICT_CONVERTER_ENGINE=legacy` to run the previous converter. The default is `auto`.

## Threads and memory

The **Threads** and **Memory limit for this conversion** fields are under **Advanced**. Automatic threads use `HICT_CONVERSION_THREADS` and respect the available CPU allocation, including Slurm. Leaving memory at its default uses the server configuration supplied by the Launcher. Batch overrides apply per file.

| Setting | Purpose |
| --- | --- |
| `HICT_CONVERSION_THREADS` | Default matrix conversion worker allocation. |
| `HICT_CONVERSION_MAX_MEMORY_BYTES` | Shared default when no import- or export-specific memory setting is present. |
| `HICT_IMPORT_MAX_MEMORY_BYTES` | Default import budget. |
| `HICT_EXPORT_MAX_MEMORY_BYTES` | Default export budget. |
| `HICT_EXPORT_TMPDIR` | Location for temporary export runs, useful when the default temporary filesystem has limited space. |
| `HICT_CONVERTER_ENGINE` | Engine selection, `auto` or `legacy`. |

Import and export default to 16 GiB when the relevant settings are unset. The child JVM reserves additional heap for runtime overhead and the engine limits its actual budget to usable heap. The job's memory line shows the latest task reservations and effective budget. Process RSS also includes JVM and native allocations.

## Converter timings

Shared desktop host, representative, not for publication.

The following medians come from alternating runs on an orangutan map with 24 workers requested. Time includes the conversion stages named in each row. The import pipeline includes hictk zoomify and balancing.

| Operation | 2.0.543 | Parallel engine | Speedup |
| --- | ---: | ---: | ---: |
| Import Java stage | 234.70 s | 24.97 s | 9.40× |
| Import including hictk preparation | 671.82 s | 364.43 s | 1.84× |
| Direct export of all 13 resolutions | 308.00 s | 73.59 s | 4.19× |
