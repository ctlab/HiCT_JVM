# HiCT_JVM and JHDF5

HiCT release builds use the JHDF5 tag and SHA-256 pins recorded in `build.gradle.kts`. Gradle verifies both downloaded and cached artifacts. The slim JAR and separate native archive supply the normal runtime. The full JAR has its own pin for fallback. To choose another supported release, set `HICT_JHDF5_RELEASE_TAG` to a tag in the pin table.

## Verify a release build

After checkout and Java setup, run the following from the project root.

Linux and macOS

```bash
./scripts/ci/resolve_jhdf5_jar.sh
./gradlew -PHICT_REQUIRE_BUNDLED_JHDF5=1 verifyBundledJhdf5Payload
```

Windows PowerShell

```powershell
.\scripts\ci\resolve_jhdf5_jar.ps1
.\gradlew.bat '-PHICT_REQUIRE_BUNDLED_JHDF5=1' verifyBundledJhdf5Payload
```

Both wrappers call `verifyJhdf5Pins` in release mode. `verifyBundledJhdf5Payload` builds the fat JAR and checks the native payload for the selected platforms.

## Test a local JHDF5 build

For development, set `HICT_JHDF5_SOURCE_MODE=local` and `HICT_JHDF5_LOCAL_JAR` to the JAR you built. If the JAR uses split natives, also set `HICT_JHDF5_NATIVES_ARCHIVE` to the associated archive. This mode uses unpinned development files. A release build requires the recorded hashes.
