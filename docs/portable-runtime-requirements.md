# Linux portable runtime requirements

On x86-64 the Linux runfile header uses POSIX sh built-ins and the `dd`, `chmod`, `mkdir` and `rm` commands. It runs the static `hict-unpack` embedded in the download. No system `xz` or `tar` is needed. The runfile contains a block-aligned shell header, a block-aligned extractor, a CRC64-protected xz stream and a 4096-byte trailer. The trailer records the byte ranges, release version, expanded size and SHA-256. The extractor checks the compressed payload while unpacking and publishes the directory after verification. The standalone extractor is also published as `hict-unpack-linux-x86_64`.

The extracted `bin/hict` uses Bash and the following commands.

| Purpose | Commands |
| --- | --- |
| Find the package and working directory | `dirname`, `readlink`, `mkdir` |
| Find and clean up a temporary directory that permits execution | `chmod`, `mkdir`, `rm`, `/bin/sh` |
| Locate the optional JHDF5 native archive | `find`, `sort`, `tail` |
| Check availability of the optional Tauri WebKitGTK runtime | `grep`, `find`, `ldconfig` when available, `cat` |
| Start HiCT | `runtime/bin/java` from the package |

The Java runtime and headless server use glibc 2.17 or later. Desktop browser dependencies depend on the selected browser. The Launcher can fall back to the system browser if a bundled browser cannot start.

## Embedded source

- [XZ Embedded](https://github.com/tukaani-project/xz-embedded/tree/e8ab5c05a6e0799a96e7022114a96dd46452128a) by Lasse Collin and Igor Pavlov, public-domain revision `e8ab5c05a6e0799a96e7022114a96dd46452128a`. The build enables CRC64 and x86 BCJ decoding.
- [SHA-256](https://github.com/B-Con/crypto-algorithms/tree/cfbde48414baacf51fc7c74f275190881f037d32) by Brad Conte, public-domain revision `cfbde48414baacf51fc7c74f275190881f037d32`.
