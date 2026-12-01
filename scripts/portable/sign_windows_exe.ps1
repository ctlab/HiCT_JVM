param(
  [Parameter(Mandatory)][string]$Path,
  [string]$Checksums,
  [switch]$DryRun
)

$ErrorActionPreference = "Stop"
$package = (Resolve-Path -LiteralPath $Path).Path
$name = [IO.Path]::GetFileName($package)
$certificate = $env:HICT_WINDOWS_AUTHENTICODE_PFX_BASE64
$password = $env:HICT_WINDOWS_AUTHENTICODE_PFX_PASSWORD
if (-not $certificate -and -not $password) {
  Write-Host "Authenticode skipped: no signing credentials configured."
  return
}
if (-not $certificate -or -not $password) {
  throw "Configure both Authenticode signing credentials together."
}
if ($DryRun) {
  Write-Host "Authenticode dry run: would sign and verify $name."
  return
}

$signTool = (Get-Command signtool.exe -ErrorAction SilentlyContinue).Source
if (-not $signTool) {
  $sdkBin = Join-Path ${env:ProgramFiles(x86)} "Windows Kits/10/bin"
  $signTool = (Get-ChildItem -Path "$sdkBin/*/x64/signtool.exe" -File |
    Sort-Object { [version]$_.Directory.Parent.Name } -Descending | Select-Object -First 1).FullName
}
if (-not $signTool) { throw "The Windows SDK SignTool was not found." }
$sums = (Resolve-Path -LiteralPath $Checksums).Path
$entries = @(Get-Content -LiteralPath $sums)
$pattern = "^[a-f0-9]{64}  $([regex]::Escape($name))$"
if (@($entries -match $pattern).Count -ne 1) { throw "The package checksum listing does not identify $name." }

Remove-Item Env:HICT_WINDOWS_AUTHENTICODE_PFX_BASE64, Env:HICT_WINDOWS_AUTHENTICODE_PFX_PASSWORD
$work = Join-Path ([IO.Path]::GetTempPath()) ("hict-authenticode-" + [Guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Path $work | Out-Null
$pfx = Join-Path $work "certificate.pfx"
$imported = @()
$existing = @(Get-ChildItem Cert:\CurrentUser\My | ForEach-Object Thumbprint)
$secure = ConvertTo-SecureString $password -AsPlainText -Force
try {
  try {
    [IO.File]::WriteAllBytes($pfx, [Convert]::FromBase64String($certificate))
    $imported = @(Import-PfxCertificate -FilePath $pfx -Password $secure -CertStoreLocation Cert:\CurrentUser\My)
  } catch {
    throw "Could not import the configured Windows Authenticode certificate."
  }
  $signers = @($imported | Where-Object {
    $usage = $_.Extensions | Where-Object { $_ -is [Security.Cryptography.X509Certificates.X509EnhancedKeyUsageExtension] }
    $_.HasPrivateKey -and "1.3.6.1.5.5.7.3.3" -in $usage.EnhancedKeyUsages.Value
  })
  if ($signers.Count -ne 1) { throw "The Authenticode credential must contain one code-signing certificate." }
  & $signTool sign /sha1 $signers[0].Thumbprint /fd SHA256 /tr https://timestamp.digicert.com /td SHA256 $package
  if ($LASTEXITCODE -ne 0) { throw "Authenticode signing failed." }
  & $signTool verify /pa $package
  if ($LASTEXITCODE -ne 0) { throw "Authenticode signature verification failed." }
  $digest = (Get-FileHash -LiteralPath $package -Algorithm SHA256).Hash.ToLowerInvariant()
  $entries -replace $pattern, "$digest  $name" | Set-Content -LiteralPath $sums -Encoding ASCII
} finally {
  foreach ($item in $imported) {
    if ($item.Thumbprint -notin $existing) {
      Remove-Item -LiteralPath "Cert:\CurrentUser\My\$($item.Thumbprint)" -DeleteKey
    }
  }
  $secure.Dispose()
  Remove-Item -LiteralPath $work -Recurse -Force
}
