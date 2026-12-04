param(
  [Parameter(Mandatory)][string]$PreviousTag,
  [Parameter(Mandatory)][string]$NextTag,
  [Parameter(Mandatory)][string]$Workspace
)

$ErrorActionPreference = 'Stop'
if ($env:GITHUB_ACTIONS -ne 'true' -or $env:RUNNER_OS -ne 'Windows') {
  throw 'Run the published updater proof on a dedicated Windows CI runner.'
}
foreach ($tag in @($PreviousTag, $NextTag)) {
  if ($tag -cnotmatch '^jvm-sfx-native-3\.0\.[0-9]+-ci1-[0-9a-f]{7}$') {
    throw "Invalid Development release tag: $tag"
  }
}
if ($PreviousTag -eq $NextTag) { throw 'The proof requires two different published builds.' }
$previous = $PreviousTag.Substring('jvm-sfx-native-'.Length)
$next = $NextTag.Substring('jvm-sfx-native-'.Length)

function Invoke-HiCT([string]$Launcher, [string[]]$Arguments) {
  $global:LASTEXITCODE = $null
  $lines = & $Launcher @Arguments | ForEach-Object { $_ }
  $status = $LASTEXITCODE ?? 1
  $lines | ForEach-Object { Write-Host $_ }
  if ($status -ne 0) { throw "$Launcher returned exit $status for $Arguments." }
  return $lines
}

function Assert-Version($Launcher, $Version) {
  if ("HiCT $Version" -notin (Invoke-HiCT $Launcher @('--version'))) {
    throw "Expected HiCT $Version from $Launcher."
  }
}

function Read-Update($Launcher, $ApplyVersion) {
  $arguments = @('check-update', '--channel', 'DEVELOPMENT')
  if ($ApplyVersion) { $arguments += @('--apply-version', $ApplyVersion) }
  $json = Invoke-HiCT $Launcher $arguments | Where-Object { $_ -match '^\{"current":' } | Select-Object -Last 1
  if (-not $json) { throw 'The packaged updater returned no status.' }
  return $json | ConvertFrom-Json
}

function Assert-Offer($Launcher, $Mode, $Asset) {
  for ($attempt = 0; $attempt -lt 12; $attempt += 1) {
    $check = Read-Update $Launcher
    if ($check.current -ne $previous -or $check.mode -ne $Mode) {
      throw "The updater proof did not run release $previous in $Mode mode."
    }
    if ($check.state -eq 'AVAILABLE' -and $check.version -eq $next -and
        $check.asset -eq $Asset -and $check.keyId -eq 'hict3-dev-A') { return }
    if ($check.state -ne 'CURRENT') { throw "Unexpected signed update for ${Mode}: $($check | ConvertTo-Json -Compress)" }
    Start-Sleep -Seconds 5
  }
  throw "GitHub did not list the signed $next update before the deadline."
}

New-Item -Path $Workspace -ItemType Directory | Out-Null
$workspace = (Resolve-Path -LiteralPath $Workspace).Path
$portable = New-Item -Path (Join-Path $workspace 'portable') -ItemType Directory
$env:USERPROFILE = (New-Item -Path (Join-Path $workspace 'home') -ItemType Directory).FullName
$env:APPDATA = Join-Path $env:USERPROFILE 'AppData/Roaming'
$env:LOCALAPPDATA = Join-Path $env:USERPROFILE 'AppData/Local'
$env:DATA_DIR = (New-Item -Path (Join-Path $workspace 'maps') -ItemType Directory).FullName
$env:HICT_PORTABLE_CACHE_ROOT = Join-Path $workspace 'payloads'
$env:HICT_LAUNCHER_NO_FIRST_RUN = '1'
$env:HICT_UPDATE_DISABLE = '1'
$env:HICT_BIND_HOST = '127.0.0.1'
$env:HICT_PORT = '18774'
$env:AUTO_OPEN_BROWSER = 'false'
$env:HICT_JAVA_OPTS = '-Xmx1g'
Remove-Item Env:HICT_UPDATE_BASE_URL, Env:HICT_PORTABLE_PACKAGE_PATH, Env:HICT_PORTABLE_EXE_PATH -ErrorAction SilentlyContinue
$dataSentinel = Join-Path $env:DATA_DIR 'retain.txt'
Set-Content -LiteralPath $dataSentinel -Value 'Keep this data across update and rollback.'
$dataHash = (Get-FileHash -LiteralPath $dataSentinel).Hash
$exeName = "HiCT-$previous-windows-x86_64.exe"
gh release download $PreviousTag --repo ctlab/HiCT_JVM --dir $portable.FullName --pattern $exeName --pattern "$exeName.sig"
if ($LASTEXITCODE -ne 0) { throw "Could not download published release $PreviousTag." }

$exe = Join-Path $portable.FullName $exeName
$previousHash = (Get-FileHash -LiteralPath $exe).Hash
$null = Invoke-HiCT $exe @('verify-update-keyring')
$null = Invoke-HiCT $exe @('verify-signature', '--file', $exe, '--signature', "$exe.sig",
  '--channel', 'DEVELOPMENT', '--major', '3', '--key-id', 'hict3-dev-A')

Assert-Offer $exe 'portable-exe' "HiCT-$next-windows-x86_64.exe"
$updatedExe = Join-Path $portable.FullName "HiCT-$next-windows-x86_64.exe"
$update = Read-Update $exe $next
if ($update.saved -ne $updatedExe -or -not (Test-Path -LiteralPath "$updatedExe.sig")) {
  throw 'The verified next EXE and its signature must be saved beside the original.'
}
Assert-Version $updatedExe $next
Assert-Version $exe $previous
if ((Get-FileHash -LiteralPath $exe).Hash -ne $previousHash) { throw 'The portable update changed the old EXE.' }
Write-Host "Portable EXE updated $previous -> $next and returned to the original intact EXE."

$null = Invoke-HiCT $exe @('--install', '--data', $env:DATA_DIR, '--no-desktop', '--no-menu')
$root = Join-Path $env:LOCALAPPDATA 'Programs/HiCT'
$starter = Join-Path $root 'HiCT.exe'
Assert-Version $starter $previous
Assert-Offer $starter 'installed' "HiCT-$next-windows-x86_64-portable.zip"
$update = Read-Update $starter $next
if ($update.applied -ne $next) { throw 'The installed update was not staged.' }

$nextProcess = Start-Process -FilePath $starter -ArgumentList 'launcher' -PassThru
try {
  $receipt = Join-Path $root 'last-update.json'
  $pending = Join-Path $root 'pending.json'
  $deadline = [DateTime]::UtcNow.AddSeconds(120)
  do {
    if ($nextProcess.HasExited) { throw "The updated Launcher exited with code $($nextProcess.ExitCode)." }
    if ((Test-Path -LiteralPath $receipt) -and -not (Test-Path -LiteralPath $pending)) { break }
    Start-Sleep -Milliseconds 500
  } while ([DateTime]::UtcNow -lt $deadline)
  if (-not (Test-Path -LiteralPath $receipt) -or (Test-Path -LiteralPath $pending)) {
    throw 'The updated Launcher did not acknowledge its server before the deadline.'
  }
  $result = Get-Content -LiteralPath $receipt -Raw | ConvertFrom-Json
  $server = Invoke-RestMethod "http://127.0.0.1:$env:HICT_PORT/version" -TimeoutSec 5
  if ($result.status -ne 'installed' -or $result.previous -ne $previous -or
      $result.version -ne $next -or $server.version -ne $next) {
    throw 'The updated Launcher receipt and its running server did not confirm the expected versions.'
  }
  $result | ConvertTo-Json -Compress | Write-Host
} finally {
  if (-not $nextProcess.HasExited) {
    $nextProcess.Kill($true)
    $nextProcess.WaitForExit()
  }
  $nextProcess.Dispose()
}

# Use the same installed version switch as the Launcher's Go back action.
$null = Invoke-HiCT $starter @('use-version', $previous)
Assert-Version $starter $previous
if ((Get-FileHash -LiteralPath $dataSentinel).Hash -ne $dataHash) { throw 'The update changed the data folder.' }
Write-Host "Installed Launcher updated $previous -> $next, started its server and went back to $previous."
