param(
  [switch]$SkipGradle,
  [switch]$CreateSelfExtractingExe,
  [ValidateSet("custom", "7zip-sfx")]
  [string]$WindowsExeMode = $(if ($env:HICT_WINDOWS_EXE_MODE) { $env:HICT_WINDOWS_EXE_MODE } else { "custom" }),
  [string]$RuntimeModules = $(if ($env:HICT_RUNTIME_MODULES) { $env:HICT_RUNTIME_MODULES } else { "java.se,jdk.charsets,jdk.crypto.ec,jdk.crypto.mscapi,jdk.localedata,jdk.management,jdk.unsupported,jdk.zipfs" }),
  [string]$DistRoot = $(if ($env:HICT_PORTABLE_DIST_DIR) { $env:HICT_PORTABLE_DIST_DIR } else { (Join-Path $PSScriptRoot "..\..\build\portable") }),
  [string]$SevenZipRoot = $(if ($env:SEVENZIP_ROOT) { $env:SEVENZIP_ROOT } else { "C:\Program Files\7-Zip" }),
  [string]$SevenZipSdkUrl = $(if ($env:SEVENZIP_SDK_URL) { $env:SEVENZIP_SDK_URL } else { "https://github.com/ip7z/7zip/releases/download/26.01/lzma2601.7z" }),
  [string]$SevenZipSdkSha256 = $(if ($env:SEVENZIP_SDK_SHA256) { $env:SEVENZIP_SDK_SHA256 } else { "b860f17f9df3c0524dd2ef2c639ab5e43ad0006b77b8f7bb6d191bf528536885" }),
  [string]$SevenZipSdkCacheDir = $(if ($env:HICT_LZMA_SDK_CACHE_DIR) { $env:HICT_LZMA_SDK_CACHE_DIR } else { (Join-Path $PSScriptRoot "..\..\.cache\lzma-sdk") })
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
. (Join-Path $PSScriptRoot "download_verified.ps1")

function Require-Command {
  param([Parameter(Mandatory = $true)][string]$Name)
  if (-not (Get-Command $Name -ErrorAction SilentlyContinue)) {
    throw "Missing required command: $Name"
  }
}

function Invoke-Native {
  param(
    [Parameter(Mandatory = $true)][string]$FilePath,
    [string[]]$Arguments = @()
  )
  & $FilePath @Arguments 2>&1 | ForEach-Object { Write-Host $_ }
  if ($LASTEXITCODE -ne 0) {
    throw "Native command failed with exit code ${LASTEXITCODE}: $FilePath $($Arguments -join ' ')"
  }
}

function Invoke-PortableSmoke {
  param(
    [Parameter(Mandatory = $true)][string]$Label,
    [Parameter(Mandatory = $true)][string]$FilePath,
    [string[]]$Arguments = @()
  )

  if (-not (Test-Path $FilePath)) {
    throw "Portable smoke test target is missing: $FilePath"
  }

  $root = Join-Path ([System.IO.Path]::GetTempPath()) ("hict-portable-smoke-" + [System.Guid]::NewGuid().ToString("N"))
  $dataDir = Join-Path $root "data"
  $cacheDir = Join-Path $root "cache"
  $tmpDir = Join-Path $root "tmp"
  New-Item -ItemType Directory -Force -Path $dataDir, $cacheDir, $tmpDir | Out-Null

  try {
    Write-Host "Testing ${Label}: $FilePath $($Arguments -join ' ')"
    $psi = [System.Diagnostics.ProcessStartInfo]::new()
    if ($FilePath.EndsWith(".cmd", [System.StringComparison]::OrdinalIgnoreCase) -or
        $FilePath.EndsWith(".bat", [System.StringComparison]::OrdinalIgnoreCase)) {
      $psi.FileName = "$env:ComSpec"
      [void]$psi.ArgumentList.Add("/d")
      [void]$psi.ArgumentList.Add("/c")
      [void]$psi.ArgumentList.Add("call")
      [void]$psi.ArgumentList.Add($FilePath)
    } else {
      $psi.FileName = $FilePath
    }
    foreach ($argument in $Arguments) {
      [void]$psi.ArgumentList.Add($argument)
    }
    $psi.UseShellExecute = $false
    $psi.RedirectStandardOutput = $false
    $psi.RedirectStandardError = $false
    $psi.Environment["DATA_DIR"] = $dataDir
    $psi.Environment["HICT_PORTABLE_DATA_DIR"] = $dataDir
    $psi.Environment["XDG_CACHE_HOME"] = $cacheDir
    $psi.Environment["TEMP"] = $tmpDir
    $psi.Environment["TMP"] = $tmpDir
    $psi.Environment["HICT_LAUNCHER_MODE"] = "cli"

    $process = [System.Diagnostics.Process]::Start($psi)
    if (-not $process.WaitForExit(600000)) {
      try {
        $process.Kill($true)
      } catch {
        $process.Kill()
      }
      throw "Portable smoke test timed out after 600 seconds: $Label"
    }
    
    if ($process.ExitCode -ne 0) {
      throw "Portable smoke test failed with exit code $($process.ExitCode): $Label"
    }
  }
  finally {
    Remove-Item -Recurse -Force $root -ErrorAction SilentlyContinue
  }
}

function Get-JdkTool {
  param([Parameter(Mandatory = $true)][string]$Name)
  if ($env:JAVA_HOME) {
    $candidate = Join-Path $env:JAVA_HOME "bin\$Name"
    if (Test-Path $candidate) {
      return $candidate
    }
  }
  $cmd = Get-Command $Name -ErrorAction SilentlyContinue
  if ($cmd) {
    return $cmd.Source
  }
  throw "Missing $Name. Use a full JDK, not a JRE."
}

function Find-SfxModules {
  param([Parameter(Mandatory = $true)][AllowEmptyString()][string[]]$Roots)

  # Prefer the progress-capable official installer SFX modules. The small
  # console modules are kept as a fallback for environments where the installer
  # SFX is unavailable.
  $preferredNames = @("7zSD.sfx", "7zS.sfx", "7zS2con.sfx", "7zS2.sfx")
  $found = New-Object 'System.Collections.Generic.List[string]'

  foreach ($root in $Roots) {
    if ([string]::IsNullOrWhiteSpace($root)) {
      continue
    }
    if (-not (Test-Path $root)) {
      continue
    }

    Get-ChildItem -Path $root -Recurse -File -ErrorAction SilentlyContinue |
      Where-Object { $preferredNames -contains $_.Name } |
      ForEach-Object { $found.Add($_.FullName) }
  }

  return $found |
    Sort-Object {
      $name = Split-Path -Leaf $_
      $preferredNames.IndexOf($name)
    }, { $_ }
}

function Find-StandaloneSevenZipExtractors {
  param([Parameter(Mandatory = $true)][AllowEmptyString()][string[]]$Roots)

  $found = New-Object 'System.Collections.Generic.List[string]'
  foreach ($root in $Roots) {
    if ([string]::IsNullOrWhiteSpace($root)) {
      continue
    }
    if (-not (Test-Path $root)) {
      continue
    }
    Get-ChildItem -Path $root -Recurse -File -Filter "7zr.exe" -ErrorAction SilentlyContinue |
      ForEach-Object { $found.Add($_.FullName) }
  }
  return $found | Sort-Object { $_ }
}

function Expand-LzmaSdk {
  param(
    [Parameter(Mandatory = $true)][string]$SevenZipExe,
    [Parameter(Mandatory = $true)][string]$BuildDir,
    [Parameter(Mandatory = $true)][string]$NoticeTarget
  )

  $urls = @($SevenZipSdkUrl)
  # Mirrors are interchangeable only for this exact pinned official release.
  if ($SevenZipSdkSha256 -eq "b860f17f9df3c0524dd2ef2c639ab5e43ad0006b77b8f7bb6d191bf528536885") {
    $urls += "https://github.com/ip7z/7zip/releases/download/26.01/lzma2601.7z"
    $urls += "https://www.7-zip.org/a/lzma2601.7z"
  }
  $sdkArchive = Get-VerifiedDownload -Urls $urls -Sha256 $SevenZipSdkSha256 -CacheDirectory $SevenZipSdkCacheDir
  # Never treat a partially extracted directory from a failed run as a valid SDK.
  $sdkDir = Join-Path $BuildDir ("lzma-sdk-" + [guid]::NewGuid().ToString("N"))
  Invoke-Native -FilePath $SevenZipExe -Arguments @("x", $sdkArchive, "-o$sdkDir", "-y")
  foreach ($required in @("DOC/lzma-sdk.txt", "bin/7zr.exe")) {
    if (-not (Test-Path (Join-Path $sdkDir $required) -PathType Leaf)) {
      throw "LZMA SDK extraction is incomplete: missing $required"
    }
  }
  Copy-Item -Force (Join-Path $sdkDir "DOC/lzma-sdk.txt") $NoticeTarget
  return $sdkDir
}

function Get-LittleEndianUInt64Bytes {
  param([Parameter(Mandatory = $true)][UInt64]$Value)
  return [BitConverter]::GetBytes($Value)
}

function Build-WindowsLauncher {
  param(
    [Parameter(Mandatory = $true)][string]$Output,
    [switch]$Extracted,
    [switch]$InstalledStarter
  )
  $clExe = Get-Command "cl.exe" -ErrorAction SilentlyContinue
  $rcExe = Get-Command "rc.exe" -ErrorAction Stop
  if (-not $clExe) {
    throw "cl.exe is required for Windows portable packaging. Run from a Visual Studio Developer shell or configure MSVC in CI."
  }
  $launcherSource = Join-Path $PSScriptRoot $(if ($InstalledStarter) {
    "windows_launcher\HiCTInstalledStarter.cpp"
  } else { "windows_launcher\HiCTPortableLauncher.cpp" })
  $defines = @("/DUNICODE", "/D_UNICODE", "/D_WIN32_WINNT=0x0601")
  if ($Extracted) {
    $defines += "/DHICT_EXTRACTED_LAUNCHER"
  }
  $resourceFile = "$Output.res"
  Push-Location (Split-Path -Parent $launcherSource)
  try {
    Invoke-Native -FilePath $rcExe.Source -Arguments @("/nologo", "/fo", $resourceFile, "HiCTLauncher.rc")
  } finally {
    Pop-Location
  }
  Invoke-Native -FilePath $clExe.Source -Arguments (@(
    "/nologo", "/std:c++17", "/O2", "/MT", "/EHsc"
  ) + $defines + @(
    "/Fo:$Output.obj", "/Fe:$Output", $launcherSource, $resourceFile,
    "shell32.lib", "ole32.lib", "user32.lib", "gdi32.lib", "comctl32.lib", "advapi32.lib", "uuid.lib",
    "/link", "/SUBSYSTEM:WINDOWS,6.01", "/ENTRY:wmainCRTStartup"
  ))
  Remove-Item -LiteralPath "$Output.obj", $resourceFile
}

function Build-WindowsLauncherShell([string]$Output, [string]$JdkBin) {
  $clExe = Get-Command "cl.exe" -ErrorAction Stop
  $include = Join-Path (Split-Path -Parent $JdkBin) "include"
  $source = Join-Path $PSScriptRoot "windows_launcher\HiCTLauncherShell.cpp"
  Invoke-Native -FilePath $clExe.Source -Arguments @(
    "/nologo", "/std:c++17", "/O2", "/MT", "/EHsc", "/LD", "/DUNICODE", "/D_UNICODE",
    "/I$include", "/I$(Join-Path $include 'win32')", "/Fo:$Output.obj", "/Fe:$Output", $source,
    "shell32.lib", "ole32.lib", "propsys.lib", "shlwapi.lib", "uuid.lib", "advapi32.lib",
    "/link", "/IMPLIB:$Output.lib", "/PDB:$Output.pdb"
  )
  Remove-Item -LiteralPath "$Output.obj", "$Output.lib", "$Output.exp", "$Output.pdb" -ErrorAction SilentlyContinue
}

function Build-CustomPortableExe {
  param(
    [Parameter(Mandatory = $true)][string]$SevenZipExe,
    [Parameter(Mandatory = $true)][string]$BuildDir,
    [Parameter(Mandatory = $true)][string]$ExePath,
    [Parameter(Mandatory = $true)][string]$AppDirectory,
    [Parameter(Mandatory = $true)][string]$DistDirectory,
    [Parameter(Mandatory = $true)][string]$AppDirectoryName
  )

  $archivePath = Join-Path $BuildDir "payload.7z"
  $launcherStub = Join-Path $BuildDir "HiCTPortableLauncher.stub.exe"
  $lzmaNoticeTarget = Join-Path $AppDirectory "licenses\LZMA_SDK_NOTICE.txt"

  $extractorCandidates = @(Find-StandaloneSevenZipExtractors -Roots @($SevenZipRoot, $BuildDir))
  if (-not $extractorCandidates) {
    $sdkDir = Expand-LzmaSdk -SevenZipExe $SevenZipExe -BuildDir $BuildDir -NoticeTarget $lzmaNoticeTarget
    $extractorCandidates = @(Find-StandaloneSevenZipExtractors -Roots @($sdkDir))
  }
  if (-not $extractorCandidates) {
    throw "No official standalone 7zr.exe was found in 7-Zip or the LZMA SDK."
  }
  $extractorPath = $extractorCandidates[0]

  Invoke-Native -FilePath "python" -Arguments @(
    (Join-Path $PSScriptRoot "write_install_inventory.py"), "--root", $AppDirectory, "--version", $version
  )
  Push-Location $DistDirectory
  try {
    Invoke-Native -FilePath $SevenZipExe -Arguments @("a", "-t7z", "-mx=9", "-mmt=on", "-ms=on", $archivePath, ".\$AppDirectoryName")
  }
  finally {
    Pop-Location
  }

  Build-WindowsLauncher -Output $launcherStub

  $launcherManifest = Join-Path $BuildDir "HiCTPortableLauncher.manifest"
  @'
<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<assembly xmlns="urn:schemas-microsoft-com:asm.v1" manifestVersion="1.0">
  <assemblyIdentity version="1.0.0.0" processorArchitecture="amd64" name="HiCT.PortableLauncher" type="win32"/>
  <description>HiCT portable launcher</description>
  <dependency>
    <dependentAssembly>
      <assemblyIdentity type="win32" name="Microsoft.Windows.Common-Controls" version="6.0.0.0" processorArchitecture="*" publicKeyToken="6595b64144ccf1df" language="*"/>
    </dependentAssembly>
  </dependency>
  <trustInfo xmlns="urn:schemas-microsoft-com:asm.v3">
    <security>
      <requestedPrivileges>
        <requestedExecutionLevel level="asInvoker" uiAccess="false"/>
      </requestedPrivileges>
    </security>
  </trustInfo>
</assembly>
'@ | Set-Content -Encoding UTF8 $launcherManifest
  $mtExe = Get-Command "mt.exe" -ErrorAction SilentlyContinue
  if ($mtExe) {
    Invoke-Native -FilePath $mtExe.Source -Arguments @("-nologo", "-manifest", $launcherManifest, "-outputresource:$launcherStub;1")
  } else {
    Write-Warning "mt.exe was not found; custom launcher will be built without an embedded asInvoker manifest."
  }

  $stubBytes = [System.IO.File]::ReadAllBytes($launcherStub)
  $extractorBytes = [System.IO.File]::ReadAllBytes($extractorPath)
  $payloadBytes = [System.IO.File]::ReadAllBytes($archivePath)
  $extractorOffset = [UInt64]$stubBytes.Length
  $payloadOffset = [UInt64]($stubBytes.Length + $extractorBytes.Length)
  $payloadHash = (Get-FileHash -Algorithm SHA256 $archivePath).Hash.ToLowerInvariant()
  $extractorHash = (Get-FileHash -Algorithm SHA256 $extractorPath).Hash.ToLowerInvariant()
  $manifest = [ordered]@{
    format = "hict-portable-launcher-v1"
    appDirName = $AppDirectoryName
    payloadSha256 = $payloadHash
    extractorSha256 = $extractorHash
    extractorOffset = $extractorOffset
    extractorSize = [UInt64]$extractorBytes.Length
    payloadOffset = $payloadOffset
    payloadSize = [UInt64]$payloadBytes.Length
  }
  $manifestJson = $manifest | ConvertTo-Json -Depth 4 -Compress
  $manifestBytes = [System.Text.UTF8Encoding]::new($false).GetBytes($manifestJson)
  $manifestLengthBytes = Get-LittleEndianUInt64Bytes -Value ([UInt64]$manifestBytes.Length)
  $magicBytes = [System.Text.Encoding]::ASCII.GetBytes("HICT-PORTABLE-LAUNCHER-V1")

  if (Test-Path $ExePath) {
    Remove-Item -Force $ExePath
  }
  $out = [System.IO.File]::Create($ExePath)
  try {
    foreach ($bytes in @($stubBytes, $extractorBytes, $payloadBytes)) {
      $out.Write($bytes, 0, $bytes.Length)
    }
    # SignTool can append the PE certificate table directly after the footer.
    $end = $out.Position + $manifestBytes.Length + $manifestLengthBytes.Length + $magicBytes.Length
    $padding = [byte[]]::new([int]((8 - ($end % 8)) % 8))
    $out.Write($padding, 0, $padding.Length)
    foreach ($bytes in @($manifestBytes, $manifestLengthBytes, $magicBytes)) {
      $out.Write($bytes, 0, $bytes.Length)
    }
  }
  finally {
    $out.Dispose()
  }
  Write-Host "Built custom portable EXE with content-addressed cache support: $ExePath"
}

$projectDir = Resolve-Path (Join-Path $PSScriptRoot "..\..")
$artifactDir = Join-Path $projectDir "build\distributions"
$jlink = Get-JdkTool "jlink.exe"
$jarTool = Get-JdkTool "jar.exe"

Require-Command "powershell"

if (-not $SkipGradle) {
  Push-Location $projectDir
  try {
    if ([string]::IsNullOrWhiteSpace($env:HICT_JHDF5_RUNTIME_PLATFORMS)) {
      $env:HICT_JHDF5_RUNTIME_PLATFORMS = "amd64-Windows"
    }
    if ([string]::IsNullOrWhiteSpace($env:HICT_VERIFY_BUNDLED_JHDF5_SCOPE)) {
      $env:HICT_VERIFY_BUNDLED_JHDF5_SCOPE = "runtime"
    }
    & .\gradlew.bat -PrequireBundledWebUI=true verifyBundledJhdf5Payload shadowJar
    if ($LASTEXITCODE -ne 0) {
      throw "Gradle shadowJar failed with exit code $LASTEXITCODE"
    }
  }
  finally {
    Pop-Location
  }
}

$version = (Get-Content (Join-Path $projectDir "build\resources\main\version.txt") -Raw).Trim()
$platform = "windows-x86_64"
$appName = "HiCT"
$appDir = Join-Path $DistRoot "$appName-$version-$platform"
$fatJarPath = Join-Path $projectDir "build\libs\hict_server-$version-fat.jar"
if (-not (Test-Path -LiteralPath $fatJarPath -PathType Leaf)) {
  throw "The current version fat JAR was not found: $fatJarPath. Build shadowJar before packaging."
}
$fatJar = Get-Item -LiteralPath $fatJarPath
$jarEntries = & $jarTool tf $fatJar.FullName
if ($LASTEXITCODE -ne 0) {
  throw "Failed to inspect $($fatJar.FullName)"
}
if (-not ($jarEntries -contains "webui/index.html")) {
  throw "Fat JAR does not contain webui/index.html; portable packages require a baked-in HiCT_WebUI build."
}
$hasPreparedWindowsToolchain = Test-Path (Join-Path $projectDir "toolchains-dist\windows_x86_64\manifest.json")
if ($hasPreparedWindowsToolchain -and -not ($jarEntries -contains "toolchains/windows_x86_64/manifest.json")) {
  throw "toolchains-dist\windows_x86_64 exists, but the fat JAR does not contain the bundled Windows hictk manifest."
}

& python (Join-Path $PSScriptRoot "verify_package_inputs.py") $fatJar.FullName windows_x86_64
if ($LASTEXITCODE -ne 0) {
  throw "Portable Windows package input verification failed."
}

if (Test-Path $appDir) {
  Remove-Item -Recurse -Force $appDir
}
New-Item -ItemType Directory -Force -Path $appDir | Out-Null
New-Item -ItemType Directory -Force -Path (Join-Path $appDir "bin") | Out-Null
New-Item -ItemType Directory -Force -Path (Join-Path $appDir "lib") | Out-Null
New-Item -ItemType Directory -Force -Path (Join-Path $appDir "licenses") | Out-Null
New-Item -ItemType Directory -Force -Path $artifactDir | Out-Null

Copy-Item -Force $fatJar.FullName (Join-Path $appDir "lib\hict.jar")

# Load the packaged DLLs from a stable location independent of the user's
# working and data folders. Keep the embedded archive as a fallback.
$jhdf5ArchiveEntry = @($jarEntries | Where-Object { $_ -match '^libs/sis-jhdf5-[^/]+-natives\.tar\.gz$' })
if ($jhdf5ArchiveEntry.Count -ne 1) {
  throw "Expected one packaged JHDF5 native archive in the fat JAR."
}
$jhdf5Root = Join-Path $appDir "lib"
Push-Location $jhdf5Root
try {
  Invoke-Native -FilePath $jarTool -Arguments @("xf", $fatJar.FullName, $jhdf5ArchiveEntry[0])
  Invoke-Native -FilePath "tar" -Arguments @("-xzf", $jhdf5ArchiveEntry[0], "native/jhdf5/amd64-Windows/")
  Remove-Item -LiteralPath (Join-Path $jhdf5Root "libs") -Recurse -Force
}
finally {
  Pop-Location
}
foreach ($dependency in @("hdf5.dll", "jhdf5.dll")) {
  if (-not (Test-Path -LiteralPath (Join-Path $jhdf5Root "native\jhdf5\amd64-Windows\$dependency"))) {
    throw "The packaged JHDF5 DLL $dependency is missing."
  }
}
Copy-Item -Force (Join-Path $projectDir "LICENSE") (Join-Path $appDir "licenses\HiCT_JVM_LICENSE")
Copy-Item -Force (Join-Path $projectDir "THIRD_PARTY_LICENSES.md") (Join-Path $appDir "licenses\THIRD_PARTY_LICENSES.md")
$webUiLicense = Join-Path $projectDir "..\HiCT_WebUI\LICENSE"
if (Test-Path $webUiLicense) {
  Copy-Item -Force $webUiLicense (Join-Path $appDir "licenses\HiCT_WebUI_LICENSE")
}

Push-Location $appDir
try {
  Invoke-Native -FilePath $jarTool -Arguments @("xf", (Join-Path $appDir "lib\hict.jar"), "webui", "toolchains")
}
finally {
  Pop-Location
}
if ($hasPreparedWindowsToolchain) {
  $toolchainManifest = Join-Path $projectDir "toolchains-dist\windows_x86_64\manifest.json"
  if ((Test-Path $toolchainManifest) -and ((Get-Content -Raw $toolchainManifest) -match '"hictk"')) {
    $bundledHictk = Join-Path $appDir "toolchains\windows_x86_64\bin\hictk.exe"
    if (-not (Test-Path $bundledHictk)) {
      throw "Portable package is missing bundled hictk at toolchains\windows_x86_64\bin\hictk.exe."
    }
    Invoke-Native -FilePath $bundledHictk -Arguments @("--version")
  }
  if ((Test-Path $toolchainManifest) -and ((Get-Content -Raw $toolchainManifest) -match '"minimap2"')) {
    $bundledMinimap2 = Join-Path $appDir "toolchains\windows_x86_64\bin\minimap2.exe"
    if (-not (Test-Path $bundledMinimap2)) {
      throw "Portable package is missing bundled minimap2 at toolchains\windows_x86_64\bin\minimap2.exe."
    }
    Invoke-Native -FilePath $bundledMinimap2 -Arguments @("--version")
  }
  if ((Test-Path $toolchainManifest) -and ((Get-Content -Raw $toolchainManifest) -match '"mm2plus_avx2"')) {
    $bundledMm2PlusAvx2 = Join-Path $appDir "toolchains\windows_x86_64\bin\mm2plus-avx2.exe"
    if (-not (Test-Path $bundledMm2PlusAvx2)) {
      throw "Portable package is missing bundled mm2-plus AVX2 at toolchains\windows_x86_64\bin\mm2plus-avx2.exe."
    }
    Invoke-Native -FilePath $bundledMm2PlusAvx2 -Arguments @("--version")
  }
  if ((Test-Path $toolchainManifest) -and ((Get-Content -Raw $toolchainManifest) -match '"mm2plus_avx512"')) {
    $bundledMm2PlusAvx512 = Join-Path $appDir "toolchains\windows_x86_64\bin\mm2plus-avx512.exe"
    if (-not (Test-Path $bundledMm2PlusAvx512)) {
      throw "Portable package is missing bundled mm2-plus AVX-512 at toolchains\windows_x86_64\bin\mm2plus-avx512.exe."
    }
  }
}

$browserSource = Join-Path $projectDir "browsers-dist\windows_x86_64"
$browserManifests = @()
if (Test-Path $browserSource) {
  $browserManifests = @(Get-ChildItem -Path $browserSource -Recurse -Filter "manifest.json" -File -ErrorAction SilentlyContinue)
}
if ($browserManifests.Count -gt 0) {
  $browserTargetRoot = Join-Path $appDir "browsers"
  $browserTarget = Join-Path $browserTargetRoot "windows_x86_64"
  New-Item -ItemType Directory -Force -Path $browserTargetRoot | Out-Null
  Copy-Item -Recurse -Force $browserSource $browserTargetRoot
  $rootBrowserManifest = Join-Path $browserTarget "manifest.json"
  $childBrowserManifests = @(Get-ChildItem -Path $browserTarget -Recurse -Filter "manifest.json" -File |
    Where-Object { $_.FullName -ne $rootBrowserManifest })
  if ((Test-Path $rootBrowserManifest) -and $childBrowserManifests.Count -gt 0) {
    Remove-Item -Force $rootBrowserManifest
    Remove-Item -Recurse -Force -ErrorAction SilentlyContinue (Join-Path $browserTarget "app")
  }
  foreach ($browserManifestPath in Get-ChildItem -Path $browserTarget -Recurse -Filter "manifest.json" -File) {
    $browserManifest = Get-Content -Raw $browserManifestPath.FullName | ConvertFrom-Json
    if (-not $browserManifest.command) {
      throw "$($browserManifestPath.FullName) must contain a command field."
    }
    $browserCommand = [string]$browserManifest.command
    $browserExecutable = Join-Path $browserManifestPath.DirectoryName ($browserCommand -replace '/', '\')
    if (-not (Test-Path $browserExecutable)) {
      throw "Bundled browser command path does not exist: $browserExecutable"
    }
  }
}

@'
HiCT portable distribution notice
=================================

This package is assembled from:

  - HiCT_JVM and HiCT_WebUI, redistributed under their bundled MIT licenses.
  - The HiCT_JVM fat JAR, which contains Java dependencies and preserves the
    upstream META-INF license/notice files included in those dependency JARs.
  - A jlink runtime image created from the release JDK. The runtime\legal
    directory is intentionally kept intact and must remain with redistributed
    packages. For Eclipse Temurin/OpenJDK runtimes this includes GPLv2 with
    Classpath Exception notices and third-party runtime notices.
  - Optional bundled hictk resources inside hict.jar when toolchains-dist was
    prepared before packaging. Portable packages also extract the platform
    hictk payload under toolchains\ and set HICT_TOOLCHAIN_DIR at launch time.
    hictk is redistributed under its MIT license and should be cited when .hic
    conversion is used.
  - Optional bundled browser resources under browsers\ when browsers-dist was
    prepared before packaging. HiCT does not download browser binaries during
    packaging; browser payloads must be curated with their upstream license,
    trademark, and update requirements before redistribution.
  - Optional single-file Windows EXE packaging when -CreateSelfExtractingExe is
    used. The default EXE mode is a small HiCT launcher that embeds an official
    7-Zip runtime extractor and reuses a content-addressed cache next to the
    EXE.
    Legacy official 7-Zip/LZMA SDK SFX packaging can be selected explicitly.
    Keep the 7-Zip notice with redistributed artifacts.

The portable Windows ZIP remains the most transparent artifact. The optional
EXE is a single double-clickable launcher without MSI installation.
'@ | Set-Content -Encoding UTF8 (Join-Path $appDir "licenses\PORTABLE_DISTRIBUTION_NOTICE.txt")

@'
7-Zip/LZMA SDK notice
=====================

Single-file Windows EXE artifacts use official 7-Zip/LZMA SDK components when
requested by the release workflow. The default custom launcher embeds the
standalone 7zr.exe extractor and a .7z payload; the legacy mode assembles an
official 7-Zip/LZMA SDK SFX module. The build first checks the local 7-Zip
installation and then downloads the official LZMA SDK when needed.

7-Zip is distributed under LGPL terms with additional components noted by the
upstream project. LZMA SDK is public domain. Keep this notice with redistributed
portable packages and refer to the official 7-Zip license and SDK pages for the
exact license text of the component used by the build runner.
'@ | Set-Content -Encoding UTF8 (Join-Path $appDir "licenses\SevenZip_NOTICE.txt")

& $jlink `
  --add-modules $RuntimeModules `
  --strip-debug `
  --no-header-files `
  --no-man-pages `
  --compress=zip-6 `
  --output (Join-Path $appDir "runtime")
if ($LASTEXITCODE -ne 0) { throw "jlink failed with exit code $LASTEXITCODE." }
if (-not (Test-Path -LiteralPath (Join-Path $appDir "runtime\bin\javaw.exe") -PathType Leaf)) {
  throw "The Windows runtime image is missing javaw.exe."
}

# Both HDF5 and its filter DLLs import this runtime. Keep that dependency
# next to the bundled Java executable, where the Windows loader can find it.
$runtimeBin = Join-Path $appDir "runtime\bin"
$crt = Join-Path $runtimeBin "vcruntime140.dll"
if (-not (Test-Path -LiteralPath $crt)) {
  $jdkCrt = Join-Path (Split-Path -Parent $jlink) "vcruntime140.dll"
  if (-not (Test-Path -LiteralPath $jdkCrt)) {
    throw "The release JDK did not provide the app-local vcruntime140.dll required by HDF5."
  }
  Copy-Item -LiteralPath $jdkCrt -Destination $crt
}

Build-WindowsLauncher -Output (Join-Path $appDir "bin\hict-cli.exe") -Extracted
Build-WindowsLauncher -Output (Join-Path $appDir "bin\HiCT-starter.exe") -InstalledStarter
Build-WindowsLauncherShell -Output (Join-Path $appDir "bin\hict-launcher-shell.dll") -JdkBin (Split-Path -Parent $jlink)

@'
@echo off
setlocal
set "SCRIPT_DIR=%~dp0"
for %%I in ("%SCRIPT_DIR%..") do set "APP_HOME=%%~fI"

if not defined DATA_DIR (
  set "DATA_DIR=%APP_HOME%"
  set "HICT_LAUNCHER_DEFAULT_DATA_DIR=1"
)
set "HICT_APP_HOME=%APP_HOME%"
set "HICT_JAR_PATH=%APP_HOME%\lib\hict.jar"
if not defined HICT_JHDF5_NATIVES_ARCHIVE (
  for %%I in ("%APP_HOME%\lib\sis-jhdf5-*-natives.tar.gz") do if exist "%%~fI" set "HICT_JHDF5_NATIVES_ARCHIVE=%%~fI"
)
if not defined WEBUI_ROOT (
  if exist "%APP_HOME%\webui\index.html" set "WEBUI_ROOT=%APP_HOME%\webui"
)
if not defined HICT_TOOLCHAIN_DIR (
  if exist "%APP_HOME%\toolchains\windows_x86_64\manifest.json" set "HICT_TOOLCHAIN_DIR=%APP_HOME%\toolchains\windows_x86_64"
)
if not defined HICT_BROWSER_DIR (
  if exist "%APP_HOME%\browsers\windows_x86_64" set "HICT_BROWSER_DIR=%APP_HOME%\browsers\windows_x86_64"
)
if not defined HICT_BIND_HOST (
  set "HICT_BIND_HOST=127.0.0.1"
)

if "%~1"=="--version" goto :Version
if "%~1"=="" if not defined HICT_LAUNCHER_MODE set "HICT_LAUNCHER_MODE=gui"
if "%~1"=="" if "%HICT_LAUNCHER_MODE%"=="gui" goto :Version
if "%~1"=="launcher" goto :Version
for %%G in (install --install uninstall --uninstall use-version list-versions install-status) do if "%~1"=="%%G" goto :Version
call :WarnWebView2IfNeeded

if not exist "%DATA_DIR%" mkdir "%DATA_DIR%" >nul 2>nul
pushd "%DATA_DIR%" >nul 2>nul
if errorlevel 1 (
  echo Failed to enter DATA_DIR "%DATA_DIR%".
  exit /b 1
)

"%APP_HOME%\bin\hict-cli.exe" %*
set "HICT_EXIT_CODE=%ERRORLEVEL%"
popd >nul 2>nul
exit /b %HICT_EXIT_CODE%

:Version
"%APP_HOME%\bin\hict-cli.exe" %*
exit /b %ERRORLEVEL%

:WarnWebView2IfNeeded
if not exist "%APP_HOME%\browsers\windows_x86_64" exit /b 0
findstr /S /I /C:"tauri-system-webview" "%APP_HOME%\browsers\windows_x86_64\manifest.json" "%APP_HOME%\browsers\windows_x86_64\*\manifest.json" >nul 2>nul
if errorlevel 1 exit /b 0
reg query "HKCU\Software\Microsoft\EdgeUpdate\Clients\{F3017226-FE2A-4295-8BDF-00C3A9A7E4C5}" /v pv >nul 2>nul
if not errorlevel 1 exit /b 0
reg query "HKLM\SOFTWARE\Microsoft\EdgeUpdate\Clients\{F3017226-FE2A-4295-8BDF-00C3A9A7E4C5}" /v pv >nul 2>nul
if not errorlevel 1 exit /b 0
reg query "HKLM\SOFTWARE\WOW6432Node\Microsoft\EdgeUpdate\Clients\{F3017226-FE2A-4295-8BDF-00C3A9A7E4C5}" /v pv >nul 2>nul
if not errorlevel 1 exit /b 0
if exist "%ProgramFiles%\Microsoft\EdgeWebView\Application\*\msedgewebview2.exe" exit /b 0
if exist "%ProgramFiles(x86)%\Microsoft\EdgeWebView\Application\*\msedgewebview2.exe" exit /b 0
echo WARNING: HiCT includes the small Tauri WebView browser, but Microsoft Edge WebView2 Runtime was not detected.
echo The launcher will try Tauri first and then fall back to Electron or the system browser if available.
echo Install Microsoft Edge WebView2 Runtime if the bundled Tauri browser does not open:
echo   https://developer.microsoft.com/microsoft-edge/webview2/
exit /b 0
'@ | Set-Content -Encoding ASCII (Join-Path $appDir "bin\hict.cmd")

@'
@echo off
setlocal
set "HICT_URL=%~1"
if "%HICT_PORT%"=="" set "HICT_PORT=8080"
if "%HICT_URL%"=="" set "HICT_URL=http://localhost:%HICT_PORT%/"
for /l %%i in (1,1,90) do (
  powershell -NoProfile -ExecutionPolicy Bypass -Command "try { $r = Invoke-WebRequest -UseBasicParsing -TimeoutSec 1 '%HICT_URL%'; if ($r.StatusCode -ge 200) { exit 0 } } catch { exit 1 }" >nul 2>nul
  if not errorlevel 1 (
    powershell -NoProfile -ExecutionPolicy Bypass -Command "try { Start-Process -FilePath '%HICT_URL%'; exit 0 } catch { exit 1 }" >nul 2>nul
    exit /b 0
  )
  timeout /t 1 /nobreak >nul
)
exit /b 1
'@ | Set-Content -Encoding ASCII (Join-Path $appDir "bin\open-browser-when-ready.cmd")

@'
@echo off
call "%~dp0bin\hict.cmd" %*
'@ | Set-Content -Encoding ASCII (Join-Path $appDir "HiCT.cmd")

@'
@echo off
call "%~dp0HiCT-SFX.cmd" %*
set "HICT_EXIT_CODE=%ERRORLEVEL%"
exit /b %HICT_EXIT_CODE%
'@ | Set-Content -Encoding ASCII (Join-Path $appDir "run.cmd")

@'
@echo off
setlocal
set "SCRIPT_DIR=%~dp0"
for %%I in ("%SCRIPT_DIR%.") do set "APP_HOME=%%~fI"
for %%G in (install --install uninstall --uninstall use-version list-versions install-status) do if "%~1"=="%%G" goto :Launch
if not defined DATA_DIR (
  set "HICT_LAUNCHER_DEFAULT_DATA_DIR=1"
  for /f "usebackq delims=" %%I in (`powershell -NoProfile -ExecutionPolicy Bypass -Command "$skip = @('cmd.exe','powershell.exe','pwsh.exe','conhost.exe'); $current = $PID; for ($i = 0; $i -lt 10; $i++) { $self = Get-CimInstance Win32_Process -Filter ('ProcessId=' + $current); if (-not $self -or -not $self.ParentProcessId) { break }; $parent = Get-CimInstance Win32_Process -Filter ('ProcessId=' + $self.ParentProcessId); if (-not $parent) { break }; $path = $parent.ExecutablePath; if ($path) { $name = [IO.Path]::GetFileName($path).ToLowerInvariant(); if (($skip -notcontains $name) -and $name.StartsWith('hict') -and $name.EndsWith('.exe')) { Split-Path -Parent $path; break } }; $current = $parent.ProcessId }" 2^>nul`) do set "DATA_DIR=%%I"
)
if defined DATA_DIR (
  if not exist "%DATA_DIR%\" set "DATA_DIR="
)
if not defined DATA_DIR (
  set "DATA_DIR=%APP_HOME%"
)
:Launch
if not exist "%APP_HOME%\HiCT.cmd" (
  echo HiCT portable payload is incomplete: "%APP_HOME%\HiCT.cmd" was not found.
  exit /b 1
)
call "%APP_HOME%\HiCT.cmd" %*
'@ | Set-Content -Encoding ASCII (Join-Path $appDir "HiCT-SFX.cmd")

@"
HiCT portable Windows package
=============================

Run:
  HiCT.cmd
  HiCT.cmd launcher
  HiCT.cmd --help
  HiCT.cmd start-server
  HiCT.cmd convert --help
  HiCT.cmd install --data "C:\path\to\maps"
  HiCT.cmd install-status --json
  HiCT.cmd uninstall --yes

The portable EXE also accepts --install. A per-user install can add Start
menu and Desktop shortcuts. Uninstall keeps your data folder.

Signed releases also offer install-hict.ps1 for a verified PowerShell install.
See docs/install.md in the HiCT repository for the command and the release-key fingerprint check.

The package includes:
  - HiCT_JVM fat JAR, including the built HiCT_WebUI resources
  - optional split JHDF5 native archive under lib\ when the release uses the
    slim JHDF5 jar packaging
  - extracted HiCT_WebUI assets used as WEBUI_ROOT for robust portable serving
  - extracted bundled hictk payload under toolchains\ when release packaging
    was built with .hic conversion support
  - optional bundled browser payload under browsers\ when browsers-dist was
    prepared before packaging
  - a jlink runtime built from the JDK used by the release runner
  - HiCT license files
  - the runtime\legal directory generated by jlink

With no arguments, HiCT.cmd opens the graphical launcher. Explicit CLI
subcommands keep the traditional command-line behavior.

DATA_DIR defaults to this extracted portable directory when running HiCT.cmd
directly. The optional single-file EXE wrapper sets DATA_DIR to the directory
containing the EXE when possible. The launcher enters DATA_DIR before Java
starts so file dialogs and relative paths begin from the portable data location.
Explicit DATA_DIR always wins.

HICT_BIND_HOST defaults to 127.0.0.1 in this portable launcher. Set
HICT_BIND_HOST=0.0.0.0 explicitly if remote machines must connect to this HiCT
server.

Java runtime notices:
  The embedded runtime keeps its jlink-generated legal\ directory intact. For
  Temurin/OpenJDK builds this includes the OpenJDK GPLv2 + Classpath Exception
  notices and third-party notices shipped with the runtime.

Windows single-file note:
  The ZIP is the transparent portable artifact. If the release also contains a
  .exe, that EXE is a portable launcher around the same app, not an MSI
installer. The default custom EXE reuses a content-addressed cache next to the EXE;
the legacy 7-Zip SFX mode can be selected at build time.
"@ | Set-Content -Encoding UTF8 (Join-Path $appDir "README_PORTABLE.txt")

$zipPath = Join-Path $artifactDir "$appName-$version-$platform-portable.zip"
if (Test-Path $zipPath) {
  Remove-Item -Force $zipPath
}
Invoke-Native -FilePath "python" -Arguments @(
  (Join-Path $PSScriptRoot "write_install_inventory.py"), "--root", $appDir, "--version", $version
)
Add-Type -AssemblyName System.IO.Compression.FileSystem
# Include hidden files so the ZIP contains the entire checked inventory.
[IO.Compression.ZipFile]::CreateFromDirectory(
  $appDir, $zipPath, [IO.Compression.CompressionLevel]::Optimal, $true
)

Invoke-PortableSmoke `
  -Label "portable ZIP run.cmd" `
  -FilePath (Join-Path $appDir "run.cmd") `
  -Arguments @("check-toolchains", "--require-hdf5-native", "--check-available-natives", "--quiet")
if ($env:GITHUB_ACTIONS -eq "true") {
  Invoke-Native -FilePath "python" -Arguments @(
    (Join-Path $PSScriptRoot "check_packaged_server.py"), (Join-Path $appDir "run.cmd"), $version
  )
}

$shaPath = Join-Path $artifactDir "$appName-$version-$platform.sha256"
$hashLines = @()
$hashLines += "$((Get-FileHash -Algorithm SHA256 $zipPath).Hash.ToLowerInvariant())  $(Split-Path -Leaf $zipPath)"

if ($CreateSelfExtractingExe) {
  $sevenZipExe = Join-Path $SevenZipRoot "7z.exe"
  if (-not (Test-Path $sevenZipExe)) {
    $sevenZipCommand = Get-Command "7z.exe" -ErrorAction SilentlyContinue
    if ($sevenZipCommand) {
      $sevenZipExe = $sevenZipCommand.Source
    }
  }
  if (-not (Test-Path $sevenZipExe)) {
    throw "7z.exe is required for -CreateSelfExtractingExe. Install official 7-Zip or set SEVENZIP_ROOT."
  }

  $sfxBuildDir = Join-Path $DistRoot "windows-exe"
  if (Test-Path $sfxBuildDir) {
    Remove-Item -Recurse -Force $sfxBuildDir
  }
  New-Item -ItemType Directory -Force -Path $sfxBuildDir | Out-Null

  $exePath = Join-Path $artifactDir "$appName-$version-$platform.exe"

  if ($WindowsExeMode -eq "custom") {
    Build-CustomPortableExe `
      -SevenZipExe $sevenZipExe `
      -BuildDir $sfxBuildDir `
      -ExePath $exePath `
      -AppDirectory $appDir `
      -DistDirectory $DistRoot `
      -AppDirectoryName "$appName-$version-$platform"
  } else {
    $sfxCandidates = @(Find-SfxModules -Roots @($SevenZipRoot))

    $hasProgressSfx = @(($sfxCandidates | Where-Object {
      $name = Split-Path -Leaf $_
      $name -in @("7zSD.sfx", "7zS.sfx")
    })).Count -gt 0

    if (-not $sfxCandidates -or -not $hasProgressSfx) {
      $sdkDir = Expand-LzmaSdk -SevenZipExe $sevenZipExe -BuildDir $sfxBuildDir -NoticeTarget (Join-Path $appDir "licenses\LZMA_SDK_NOTICE.txt")
      $sdkSfxCandidates = @(Find-SfxModules -Roots @($sdkDir))
      $sfxCandidates = @($sdkSfxCandidates + $sfxCandidates)
    }
    if (-not $sfxCandidates) {
      throw "No official 7-Zip/LZMA SDK SFX module (7zSD.sfx, 7zS.sfx, 7zS2con.sfx, or 7zS2.sfx) was found."
    }
    $sfxModule = $sfxCandidates[0]
    $sfxModuleName = (Split-Path -Leaf $sfxModule)
    $sfxUsesInstallerConfig = $sfxModuleName -notin @("7zS2con.sfx", "7zS2.sfx")
    Write-Host "Using official SFX module $sfxModule"

    $archivePath = Join-Path $sfxBuildDir "payload.7z"
    $configPath = Join-Path $sfxBuildDir "config.txt"

    Invoke-Native -FilePath "python" -Arguments @(
      (Join-Path $PSScriptRoot "write_install_inventory.py"), "--root", $appDir, "--version", $version
    )
    Push-Location $appDir
    try {
      Invoke-Native -FilePath $sevenZipExe -Arguments @("a", "-t7z", "-mx=9", "-mmt=on", "-ms=on", $archivePath, ".\*")
    }
    finally {
      Pop-Location
    }

    if ($sfxUsesInstallerConfig) {
      @'
;!@Install@!UTF-8!
Title="HiCT Portable"
Progress="yes"
Directory=""
RunProgram="cmd.exe /d /c call run.cmd"
;!@InstallEnd@!
'@ | Set-Content -Encoding UTF8 $configPath
    }

    if (Test-Path $exePath) {
      Remove-Item -Force $exePath
    }
    $out = [System.IO.File]::Create($exePath)
    try {
      $sfxParts = if ($sfxUsesInstallerConfig) {
        @($sfxModule, $configPath, $archivePath)
      } else {
        @($sfxModule, $archivePath)
      }
      foreach ($part in $sfxParts) {
        $bytes = [System.IO.File]::ReadAllBytes($part)
        $out.Write($bytes, 0, $bytes.Length)
      }
    }
    finally {
      $out.Dispose()
    }
  }
  $hashLines += "$((Get-FileHash -Algorithm SHA256 $exePath).Hash.ToLowerInvariant())  $(Split-Path -Leaf $exePath)"
}

$hashLines | Set-Content -Encoding ASCII $shaPath

Write-Host "Built $zipPath"
if ($CreateSelfExtractingExe) {
  Write-Host "Built optional portable $WindowsExeMode EXE in $artifactDir"
}
if ($CreateSelfExtractingExe -and (Test-Path $exePath)) {
  if ($WindowsExeMode -eq "custom") {
    Invoke-PortableSmoke `
      -Label "portable EXE" `
      -FilePath $exePath `
      -Arguments @("check-toolchains", "--require-hdf5-native", "--check-available-natives", "--quiet")
    if ($env:GITHUB_ACTIONS -eq "true") {
      Invoke-Native -FilePath "python" -Arguments @(
        (Join-Path $PSScriptRoot "check_packaged_server.py"), $exePath, $version
      )
    }
  } else {
    Invoke-Native -FilePath $exePath -Arguments @("--help")
  }
}
Write-Host "Wrote $shaPath"
