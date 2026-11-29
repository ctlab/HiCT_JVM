$ErrorActionPreference = 'Stop'
Push-Location (Join-Path $PSScriptRoot '../..')
try {
  & .\gradlew.bat '-PHICT_JHDF5_SOURCE_MODE=release' '-PHICT_USE_MAVEN_JHDF5=false' '-PHICT_REQUIRE_BUNDLED_JHDF5=1' verifyJhdf5Pins
  if ($LASTEXITCODE -ne 0) { throw "JHDF5 pin verification failed with exit code $LASTEXITCODE" }
} finally {
  Pop-Location
}
