# HiCT release versions

GitHub Actions computes package numbers from published tags and the major number in `version-series.txt`. HiCT 3 begins with Development `3.0.<run>` and Stable `3.1.0`.

| Channel | Version | Examples |
| --- | --- | --- |
| Development from `jvm-sfx-native` | `X.Y.<run>-ci1-<sha>` uses the newest Stable minor of major `X`, or zero before its first Stable release | `3.0.612-ci1-ab12cd3`, then `3.1.690-ci1-a1b2c3d` after Stable 3.1.0 |
| Stable from `master` | `X.(Y+1).0` advances the newest Stable minor of the major | `3.1.0`, `3.2.0`, `3.3.0` |
| Next major | Raise `version-series.txt` to begin the next series | Development `4.0.<run>`, first Stable `4.1.0` |

GitHub's workflow run number is the Development patch number. Stable versions always use patch zero and have permanent `v<version>` release tags. The `latest-master` release links to the current Stable packages. Each platform in a workflow run uses the same computed number. A retry on an already-tagged commit retains the version.

The publishing job checks existing tags and releases before writing to GitHub. It compares major, minor and patch numerically across both channels and ignores provenance suffixes. A retry may reuse its own tag and commit. Stable releases run serially so successive builds can see the latest published tag.

`version.txt` is the local build counter. Published packages retain the JVM and WebUI source revisions in their build provenance.
