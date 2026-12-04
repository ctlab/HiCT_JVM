param(
  [Parameter(Mandatory)][string]$Workspace,
  [Parameter(Mandatory)][string]$ZipLauncher,
  [Parameter(Mandatory)][string]$Exe,
  [Parameter(Mandatory)][string]$Version
)

$ErrorActionPreference = "Stop"
if ($env:GITHUB_ACTIONS -ne "true" -or $env:RUNNER_OS -ne "Windows") {
  throw "Run the disposable-user check on a dedicated Windows CI runner."
}

$stamp = [guid]::NewGuid().ToString("N").Substring(0, 12)
$name = "hictqa-$stamp"
$password = ConvertTo-SecureString ("HictQA!9" + [guid]::NewGuid().ToString("N")) -AsPlainText -Force
$account = New-LocalUser -Name $name -Password $password -Description "Disposable HiCT Windows qualification user"

function Set-TestAccess($path, $permissions, $mode) {
  $acl = Get-Acl -LiteralPath $path
  $rule = [System.Security.AccessControl.FileSystemAccessRule]::new(
    $account.SID, $permissions, "ContainerInherit, ObjectInherit", "None", $mode
  )
  $acl.AddAccessRule($rule)
  Set-Acl -LiteralPath $path -AclObject $acl
}

try {
  $users = [System.Security.Principal.SecurityIdentifier]::new("S-1-5-32-545")
  if (-not (Get-LocalGroupMember -SID $users | Where-Object { $_.SID -eq $account.SID })) {
    Add-LocalGroupMember -SID $users -Member $account
  }

  $work = Join-Path $Workspace "standard user output"
  $localExe = Join-Path $Workspace "HiCT standard-user check.exe"
  Copy-Item -LiteralPath $Exe -Destination $localExe
  New-Item -ItemType Directory -Path $work | Out-Null
  Set-TestAccess $Workspace "ReadAndExecute" "Allow"
  Set-TestAccess $work "Modify" "Allow"
  Set-TestAccess (Join-Path $Workspace "data") "WriteData, AppendData, DeleteSubdirectoriesAndFiles" "Deny"

  $run = Join-Path $Workspace "standard-user.ps1"
  $configuration = Join-Path $Workspace "standard-user.json"
  $openssl = Get-Command openssl.exe -ErrorAction SilentlyContinue
  $opensslPath = if ($openssl) { $openssl.Source } else { Join-Path $env:ProgramFiles "Git/usr/bin/openssl.exe" }
  $installerTest = (Resolve-Path (Join-Path $PSScriptRoot "../../tests/install/test_installers.py")).Path
  @{ Sid = $account.SID.Value; Work = $work; Data = (Join-Path $Workspace "data")
    Exe = $localExe; Zip = $ZipLauncher; Version = $Version; InstallerTest = $installerTest
    Python = (Get-Command python.exe).Source; OpenSsl = $opensslPath } |
    ConvertTo-Json | Set-Content -LiteralPath $configuration -Encoding utf8

  @'
param([string]$Configuration)
$ErrorActionPreference = "Stop"
$config = Get-Content -LiteralPath $Configuration -Raw | ConvertFrom-Json
Start-Transcript -Path (Join-Path $config.Work "qualification.log")
try {
  $identity = [System.Security.Principal.WindowsIdentity]::GetCurrent()
  $principal = [System.Security.Principal.WindowsPrincipal]::new($identity)
  if ($identity.User.Value -ne $config.Sid -or $principal.IsInRole([System.Security.Principal.WindowsBuiltInRole]::Administrator)) {
    throw "The test process must run under the disposable account without admin privileges."
  }
  $env:DATA_DIR = $config.Data
  $env:PROCESSED_DIR = Join-Path $config.Work "processed"
  $env:HICT_PORTABLE_CACHE_ROOT = Join-Path $config.Work "portable cache"
  $env:USERPROFILE = [Environment]::GetFolderPath("UserProfile")
  if (-not $env:USERPROFILE) { throw "The standard user's Windows profile was not loaded." }
  $blocked = Join-Path $config.Work "unavailable redirected folder"
  Set-Content -LiteralPath $blocked -Value "The application must choose another folder."
  $env:APPDATA = $env:LOCALAPPDATA = $env:TEMP = $env:TMP = $env:HICT_TEMP_DIR = $blocked

  $writeProbe = Join-Path $config.Data "write-probe"
  try { [System.IO.File]::WriteAllText($writeProbe, "test") } catch [UnauthorizedAccessException] {}
  if (Test-Path -LiteralPath $writeProbe) { throw "The input data directory must be read-only for this test user." }
  $inputMap = Join-Path $config.Data "tiny-primary.mcool"
  $startHash = (Get-FileHash -LiteralPath $inputMap -Algorithm SHA256).Hash
  # A Windows GUI-subsystem command at the end of a pipeline can run in the background.
  # Pipe each Launcher command so its exit status and output belong to this invocation.
  foreach ($package in @(@{ Name = "EXE"; Path = $config.Exe }, @{ Name = "ZIP"; Path = $config.Zip })) {
    $launcher = $package.Path
    $version = & $launcher --version | ForEach-Object { $_ }
    if ($LASTEXITCODE -ne 0 -or "HiCT $($config.Version)" -notin $version) { throw "Unexpected $($package.Name) version." }
    & $launcher check-toolchains --require-hdf5-native 2>&1 | Tee-Object -Variable nativeLog
    if ($LASTEXITCODE -ne 0) { throw "HDF5 failed under the standard account." }
    if (-not ($nativeLog -match "Using installed JHDF5 native library")) {
      throw "The $($package.Name) launcher did not load the installed JHDF5 DLLs under the standard account."
    }
    $outputMap = Join-Path $config.Work "$($package.Name) matrix Δ.hict.hdf5"
    & $launcher convert mcool-to-hict --input $inputMap --output $outputMap --no-build-resolution-pyramid --no-balance-input-coolers --chunk-size 64 --parallelism 1 | Write-Host
    if ($LASTEXITCODE -ne 0 -or -not (Test-Path -LiteralPath $outputMap -PathType Leaf)) {
      throw "$($package.Name) failed to create the exact Unicode output path under the standard account."
    }
    $reopened = Join-Path $config.Work "$($package.Name) reopened.mcool"
    & $launcher convert hict-to-mcool --input $outputMap --output $reopened --export-mode INTERNAL --chunk-size 64 --parallelism 1 | Write-Host
    if ($LASTEXITCODE -ne 0 -or -not (Test-Path -LiteralPath $reopened)) { throw "Cannot reopen the converted matrix." }
    if ((Get-FileHash -LiteralPath $inputMap -Algorithm SHA256).Hash -ne $startHash) { throw "Input matrix changed." }
  }

  $env:LOCALAPPDATA = Join-Path $config.Work "installed local app data"
  $env:APPDATA = Join-Path $config.Work "installed roaming app data"
  $env:TEMP = $env:TMP = Join-Path $config.Work "installed temp"
  New-Item -ItemType Directory -Force -Path $env:TEMP | Out-Null
  Remove-Item Env:HICT_TEMP_DIR -ErrorAction SilentlyContinue
  $desktop = Join-Path ([Environment]::GetFolderPath("DesktopDirectory", "DoNotVerify")) "HiCT.lnk"
  $startMenu = Join-Path ([Environment]::GetFolderPath("Programs", "DoNotVerify")) "HiCT.lnk"
  Write-Host "Expecting standard-user shortcuts at $desktop and $startMenu."
  $dataFilesBefore = @(Get-ChildItem -LiteralPath $config.Data -Recurse -Force | Select-Object -ExpandProperty FullName)
  & $config.Exe --install --data $config.Data | Write-Host
  if ($LASTEXITCODE -ne 0) { throw "Standard-user installation failed." }
  $root = Join-Path $env:LOCALAPPDATA "Programs\HiCT"
  $starter = Join-Path $root "HiCT.exe"
  foreach ($mode in @(@{ Name = "portable-exe"; Path = $config.Exe; Suffix = "-windows-x86_64.exe" },
                       @{ Name = "installed"; Path = $starter; Suffix = "-windows-x86_64-portable.zip" })) {
    $lines = & $mode.Path check-update --channel DEVELOPMENT | ForEach-Object { $_ }
    $exitCode = $LASTEXITCODE
    $lines | Write-Host
    $status = $lines | Where-Object { $_ -match '^\{"current":' } | Select-Object -Last 1 | ConvertFrom-Json
    if ($exitCode -ne 0 -or $status.mode -ne $mode.Name -or $status.current -ne $config.Version -or
        $status.state -notin @("AVAILABLE", "CURRENT")) {
      throw "The packaged $($mode.Name) updater could not check the real GitHub release channel."
    }
    if ($status.state -eq "AVAILABLE" -and $status.asset -ne "HiCT-$($status.version)$($mode.Suffix)") {
      throw "The packaged $($mode.Name) updater offered $($status.asset)."
    }
  }
  $registry = "HKCU:\Software\Microsoft\Windows\CurrentVersion\Uninstall\HiCT"
  $entry = Get-ItemProperty -LiteralPath $registry
  if ($entry.InstallLocation -ne $root -or $entry.DisplayVersion -ne $config.Version -or $entry.EstimatedSize -le 0) {
    throw "The Windows Apps entry does not identify the installed package."
  }
  $shell = New-Object -ComObject WScript.Shell
  $explorer = New-Object -ComObject Shell.Application
  foreach ($shortcut in @($desktop, $startMenu)) {
    if (!(Test-Path -LiteralPath $shortcut -PathType Leaf) -or $shell.CreateShortcut($shortcut).TargetPath -ne $starter) {
      throw "The expected shortcut does not resolve to the installed starter at $shortcut."
    }
    $icon = $shell.CreateShortcut($shortcut).IconLocation
    if ($icon -ne "$starter,0" -and $icon -ne "$starter, 0") { throw "Unexpected shortcut icon at ${shortcut}: $icon" }
    $item = $explorer.Namespace((Split-Path -Parent $shortcut)).ParseName((Split-Path -Leaf $shortcut))
    if ($item.ExtendedProperty("System.AppUserModel.ID") -cne "ru.itmo.ctlab.HiCT") {
      throw "The expected HiCT taskbar identity is missing from $shortcut."
    }
  }
  $resolved = & $starter --dry-run | ForEach-Object { $_ }
  if ($LASTEXITCODE -ne 0 -or $resolved -ne (Join-Path $root "versions\$($config.Version)\bin\hict-cli.exe")) {
    throw "The installed starter did not resolve the current version."
  }
  $longProbe = '\\?\' + (Join-Path $root ("updates\" + ("deep-" * 33) + "\uninstall-probe.txt"))
  [IO.Directory]::CreateDirectory([IO.Path]::GetDirectoryName($longProbe)) | Out-Null
  [IO.File]::WriteAllText($longProbe, "This disposable cache entry must be removed.")
  if ($longProbe.Length -le 260 -or -not [IO.File]::Exists($longProbe)) {
    throw "The long Windows cleanup path was not created."
  }
  & $starter uninstall --yes | Write-Host
  if ($LASTEXITCODE -ne 0) { throw "Standard-user uninstall failed." }
  $deadline = [DateTime]::UtcNow.AddSeconds(20)
  while ((Test-Path -LiteralPath $root) -and [DateTime]::UtcNow -lt $deadline) { Start-Sleep -Milliseconds 200 }
  if (Test-Path -LiteralPath $root) {
    Get-ChildItem -LiteralPath $root -Force | Select-Object Name, Attributes | Format-Table | Out-String | Write-Host
    $diagnostic = Join-Path $root ".uninstall-error.log"
    if (Test-Path -LiteralPath $diagnostic) { Get-Content -LiteralPath $diagnostic | Write-Host }
  }
  foreach ($item in @($root, $registry, $desktop, $startMenu)) {
    if (Test-Path -LiteralPath $item) { throw "Uninstall left $item behind." }
  }
  if ((Get-FileHash -LiteralPath $inputMap -Algorithm SHA256).Hash -ne $startHash -or
      (Compare-Object $dataFilesBefore @(Get-ChildItem -LiteralPath $config.Data -Recurse -Force | Select-Object -ExpandProperty FullName))) {
    throw "Installation or uninstall changed the data directory."
  }
  Write-Host "Standard-user installation, starter, shortcuts, HKCU and data preservation passed."
  $powershell51 = Join-Path $env:SystemRoot "System32/WindowsPowerShell/v1.0/powershell.exe"
  & $config.Python $config.InstallerTest --powershell $powershell51 --openssl $config.OpenSsl --scratch $config.Work
  if ($LASTEXITCODE -ne 0) { throw "One-line installer verification failed under Windows PowerShell 5.1." }
}
catch {
  Write-Host $_.ToString()
  Write-Host $_.ScriptStackTrace
  throw
}
finally {
  Stop-Transcript
}
'@ | Set-Content -LiteralPath $run -Encoding utf8

  $start = [System.Diagnostics.ProcessStartInfo]::new()
  $start.FileName = (Get-Process -Id $PID).Path
  $start.UseShellExecute = $false
  $start.Domain = $env:COMPUTERNAME
  $start.UserName = $account.Name
  $start.Password = $password
  $start.LoadUserProfile = $true
  $start.WorkingDirectory = $Workspace
  foreach ($argument in @("-NoProfile", "-NonInteractive", "-ExecutionPolicy", "RemoteSigned", "-File", $run, $configuration)) {
    $start.ArgumentList.Add($argument)
  }
  $process = [System.Diagnostics.Process]::Start($start)
  try {
    if (-not $process.WaitForExit(720000)) {
      $process.Kill($true)
      $process.WaitForExit()
      throw "The standard-user qualification did not finish before its deadline."
    }
    if ($process.ExitCode -ne 0) { throw "The standard-user qualification failed with exit $($process.ExitCode)." }
  }
  finally {
    $process.Dispose()
  }
}
finally {
  $log = Join-Path $Workspace "standard user output\qualification.log"
  if (Test-Path -LiteralPath $log) { Get-Content -LiteralPath $log | Write-Host }
  Remove-LocalUser -SID $account.SID
  $password.Dispose()
}
