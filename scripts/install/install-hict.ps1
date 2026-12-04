# SPDX-License-Identifier: MIT
param(
    [string]$Channel,
    [string]$Version, [string]$Portable, [string]$Data,
    [switch]$NoDock, [switch]$NoDesktop, [switch]$NoMenu, [switch]$NoStart,
    [switch]$List, [switch]$Uninstall,
    [string]$BaseUrl, [string]$CaCert, [switch]$Help
)

if ($ExecutionContext.SessionState.LanguageMode -ne 'FullLanguage') {
    Write-Error 'This computer only allows approved scripts. Download the HiCT .exe from the release page instead.' -ErrorAction Continue
    Write-Error 'Technical detail: Check PowerShell language mode exited with code 6. Command: install-hict.ps1. Path: current folder.' -ErrorAction Continue
    exit 6
}
Set-StrictMode -Version 2
$ErrorActionPreference = 'Stop'
[Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12

# HICT_VERIFIER_LIBRARY

function Stop-HiCTInstaller {
    param([int]$Code, [string]$Message, [string]$Detail)
    [Console]::Error.WriteLine($Message)
    [Console]::Error.WriteLine("Technical detail: $step exited with code $Code. Command: $commandDetail. Path: $pathDetail. $Detail".TrimEnd())
    exit $Code
}

$step = 'Read options'
$commandDetail = 'install-hict.ps1'
$pathDetail = $PWD.Path
trap {
    Stop-HiCTInstaller 4 'Could not finish the installer step. Check the technical detail below and try again.' $_.Exception.Message
}

if ($Help) {
    [Console]::WriteLine('Usage: install-hict.ps1 [-Channel stable|development] [-Version VERSION] [-Portable DIR] [-Data DIR] [-NoStart] [-NoDock] [-NoDesktop] [-NoMenu] [-List | -Uninstall]')
    [Console]::WriteLine('Portable mode creates DIR if needed and unpacks HiCT into a versioned folder inside it.')
    return
}

function Get-HiCTHome {
    if ($env:OS -ceq 'Windows_NT' -and $env:USERPROFILE) { return $env:USERPROFILE }
    if ($env:HOME) { return $env:HOME }
    return $HOME
}

function Resolve-HiCTLocalPath {
    param([string]$Folder)
    if ($Folder -eq '~') { $Folder = Get-HiCTHome }
    if ($Folder -match '^~[/\\]') { $Folder = Join-Path (Get-HiCTHome) $Folder.Substring(2) }
    return $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($Folder)
}

function Get-HiCTAvailableSpace {
    param([string]$Folder)
    return [IO.DriveInfo]::new([IO.Path]::GetPathRoot($Folder)).AvailableFreeSpace
}

function Save-HiCTVerifiedPackage {
    param([string]$Zip, [string]$Destination)
    $kept = $Zip
    foreach ($folder in @($Destination, (Join-Path (Get-HiCTHome) 'Downloads'))) {
        if (-not $folder) { continue }
        $partial = $null
        try {
            $null = [IO.Directory]::CreateDirectory($folder)
            $copy = Join-Path $folder ([IO.Path]::GetFileName($Zip))
            $partial = Join-Path $folder ('.hict-package-' + [Guid]::NewGuid().ToString('N'))
            [IO.File]::Copy($Zip, $partial)
            [IO.File]::Move($partial, $copy)
            $kept = $copy
            break
        } catch {
            if ($partial -and [IO.File]::Exists($partial)) {
                Remove-Item -LiteralPath $partial -Force -ErrorAction SilentlyContinue
            }
        }
    }
    if ($kept -eq $Zip) { $script:keepScratch = $true }
    if (-not $Destination) { $Destination = Join-Path (Get-HiCTHome) 'Downloads' }
    [Console]::Error.WriteLine("The verified package was kept at $kept.")
    $quotedZip = $kept.Replace("'", "''")
    $quotedTarget = $Destination.Replace("'", "''")
    [Console]::Error.WriteLine("To unpack it manually, run Expand-Archive -LiteralPath '$quotedZip' -DestinationPath '$quotedTarget'.")
}

function Stop-HiCTDownload {
    param($Failure, [string]$Message)
    $detail = $Failure.Exception.GetBaseException()
    if ($detail -is [Net.WebException] -and $detail.Response) {
        $Message = 'GitHub refused the download. Check the release address and try again.'
    }
    Stop-HiCTInstaller 7 $Message $detail.Message
}

function Use-HiCTTestCA {
    param([string]$Certificate)
    Add-Type -IgnoreWarnings @'
using System;
using System.IO;
using System.Net.Security;
using System.Security.Cryptography.X509Certificates;
using System.Text.RegularExpressions;
public static class HiCTInstallerTestTrust {
    public static RemoteCertificateValidationCallback FromFile(string path) {
        string pem = File.ReadAllText(path);
        var match = Regex.Match(pem, "-----BEGIN CERTIFICATE-----([A-Za-z0-9+/=\\r\\n]+)-----END CERTIFICATE-----");
        if (!match.Success) throw new InvalidDataException("Expected a PEM test CA");
        var root = new X509Certificate2(Convert.FromBase64String(match.Groups[1].Value));
        return delegate(object sender, X509Certificate leaf, X509Chain unused, SslPolicyErrors errors) {
            if (leaf == null || (errors & (SslPolicyErrors.RemoteCertificateNameMismatch |
                SslPolicyErrors.RemoteCertificateNotAvailable)) != 0) return false;
            using (var chain = new X509Chain())
            using (var cert = new X509Certificate2(leaf)) {
                chain.ChainPolicy.ExtraStore.Add(root);
                chain.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;
                chain.ChainPolicy.VerificationFlags = X509VerificationFlags.AllowUnknownCertificateAuthority;
                return chain.Build(cert) && chain.ChainElements.Count > 1 &&
                    chain.ChainElements[chain.ChainElements.Count - 1].Certificate.Thumbprint == root.Thumbprint;
            }
        };
    }
}
'@
    return [HiCTInstallerTestTrust]::FromFile((Resolve-Path -LiteralPath $Certificate).Path)
}

function Save-HiCTDownload {
    param([Uri]$Uri, [string]$File, [long]$Maximum)
    for ($redirect = 0; $redirect -le 5; $redirect++) {
        if (-not $Uri.IsAbsoluteUri -or $Uri.Scheme -cne 'https' -or $Uri.UserInfo) {
            throw 'The download address must use HTTPS.'
        }
        $request = [Net.HttpWebRequest]::Create($Uri)
        $request.AllowAutoRedirect = $false
        $request.Timeout = 30000
        $request.ReadWriteTimeout = 30000
        $request.UserAgent = 'HiCT-Installer/1'
        if ($testTrust) { $request.ServerCertificateValidationCallback = $testTrust }
        $response = $request.GetResponse()
        try {
            $status = [int]$response.StatusCode
            if ($status -ge 300 -and $status -lt 400 -and $response.Headers['Location']) {
                $Uri = [Uri]::new($Uri, $response.Headers['Location'])
                continue
            }
            if ($status -ne 200) { throw "GitHub returned HTTP $status." }
            if ($response.ContentLength -gt $Maximum) {
                throw [IO.InvalidDataException]::new('The download exceeds its declared size.')
            }
            $inputStream = $response.GetResponseStream()
            try {
                $outputStream = [IO.File]::Open($File, [IO.FileMode]::Create)
                try {
                    $buffer = New-Object byte[] 65536
                    [long]$count = 0
                    while (($read = $inputStream.Read($buffer, 0, $buffer.Length)) -ne 0) {
                        $count += $read
                        if ($count -gt $Maximum) {
                            throw [IO.InvalidDataException]::new('The download exceeds its declared size.')
                        }
                        $outputStream.Write($buffer, 0, $read)
                    }
                    if ($response.ContentLength -ge 0 -and $count -ne $response.ContentLength) {
                        throw [IO.EndOfStreamException]::new('The download ended before its HTTP content length.')
                    }
                } finally { $outputStream.Dispose() }
            } finally { $inputStream.Dispose() }
            return
        } finally { $response.Dispose() }
    }
    throw 'The download exceeded the redirect limit.'
}

function Get-HiCTSafeVersion {
    param([string]$Value)
    if ($Value.Length -gt 120 -or $Value -cnotmatch '^([0-9]+\.[0-9]+\.[0-9]+)([-.+][A-Za-z0-9_.+-]+)?$') {
        throw 'Invalid HiCT version.'
    }
    return [Version]$Matches[1]
}

function Read-HiCTManifest {
    param([string]$SelectedChannel, [string]$Tag)
    $manifestFile = Join-Path $scratch 'manifest.json'
    $signatureFile = Join-Path $scratch 'manifest.sig'
    $url = "$downloads/$Tag/hict-update-$SelectedChannel.json"
    $step = 'Download release manifest'
    $commandDetail = 'HTTPS GET'
    $pathDetail = $url
    try {
        Save-HiCTDownload $url $manifestFile 65536
        Save-HiCTDownload "$url.sig" $signatureFile 73
    } catch {
        Stop-HiCTDownload $_ 'Could not connect to GitHub to download HiCT release information. Check your connection and run the command again.'
    }
    $failed = 'Signature check failed: the update information is not signed by the HiCT release key. Nothing was installed.'
    $step = 'Verify release manifest'
    $commandDetail = 'verify P-256 release signature'
    $pathDetail = $manifestFile
    try {
        $raw = Get-Content -LiteralPath $manifestFile -Raw -Encoding UTF8
        $body = $raw | ConvertFrom-Json
        $major = (Get-HiCTSafeVersion $body.version).Major
        if ($body.keyId -cnotmatch '^hict[0-9]+-(release-[A-Z]+|dev-[A-Z]+|recovery)$') { throw $failed }
    } catch {
        Stop-HiCTInstaller 3 $failed
    }
    $signatureResult = Get-HiCTReleaseSignatureResult $manifestFile $signatureFile $SelectedChannel $major $body.keyId
    if ($signatureResult -cne 'VERIFIED') { Stop-HiCTInstaller 3 $failed }
    if ($body.schema -ne 1 -or $body.product -cne 'HiCT' -or $body.channel -cne $SelectedChannel -or
        $body.tag -cnotmatch '^[A-Za-z0-9][A-Za-z0-9._+-]{0,119}$' -or
        ($body.tag -cne $Tag -and ($Tag -cne 'latest-master' -or $SelectedChannel -cne 'stable'))) {
        Stop-HiCTInstaller 8 'The HiCT release information does not match the requested release.'
    }
    return $body
}

function Find-HiCTManifest {
    if (-not $List -and -not $Version -and $defaultTag -and
        (-not $explicitChannel -or ($Channel -ceq 'development' -and $defaultChannel -ceq 'development'))) {
        return Read-HiCTManifest $Channel $defaultTag
    }
    if (-not $List -and -not $Version -and $Channel -ceq 'stable') {
        return Read-HiCTManifest 'stable' 'latest-master'
    }
    $pages = if ($List -or $Version) { 3 } else { 1 }
    $found = $false
    for ($page = 1; $page -le $pages; $page++) {
        $releasesFile = Join-Path $scratch 'releases.json'
        try {
            Save-HiCTDownload "$($api)?per_page=30&page=$page" $releasesFile 4194304
            $releases = @(Get-Content -LiteralPath $releasesFile -Raw -Encoding UTF8 | ConvertFrom-Json |
                ForEach-Object { $_ })
        } catch {
            Stop-HiCTDownload $_ 'Could not connect to GitHub to download HiCT release information. Check your connection and run the command again.'
        }
        if (-not $releases) { break }
        foreach ($release in $releases) {
            $tag = $release.tag_name
            if ($tag -cnotmatch '^[A-Za-z0-9][A-Za-z0-9._+-]{0,119}$') { continue }
            $candidate = if ($release.prerelease -and $tag.StartsWith('jvm-sfx-native-')) { 'development' }
                elseif (-not $release.prerelease) { 'stable' } else { '' }
            if (-not $candidate -or (($explicitChannel -or (-not $Version -and -not $List)) -and $candidate -cne $Channel)) {
                continue
            }
            if ($Version -and -not ($tag -ceq "v$Version" -or $tag.EndsWith("-$Version") -or $tag.Contains("-$Version-"))) { continue }
            if (-not ($release.assets | Where-Object { $_.name -ceq "hict-update-$candidate.json" })) { continue }
            $manifest = Read-HiCTManifest $candidate $tag
            if ($List) {
                if ([long]$manifest.expiresEpoch -le [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()) { continue }
                [Console]::WriteLine("$candidate  $($manifest.version)  $tag")
                $found = $true
            } elseif (-not $Version -or $Version -ceq $manifest.version) {
                return $manifest
            }
        }
    }
    if (-not $found) { Stop-HiCTInstaller 7 'No signed HiCT release matched the requested version.' }
}

function Show-HiCTKey {
    param([string]$Id)
    foreach ($key in $keys) {
        $keyId, $role, $scope, $state, $spki = $key -csplit '\|', 5
        if ($keyId -cne $Id -or $state -cne 'active') { continue }
        $sha = [Security.Cryptography.SHA256]::Create()
        try {
            $hex = [BitConverter]::ToString($sha.ComputeHash([Convert]::FromBase64String($spki))).Replace('-', '')
        } finally { $sha.Dispose() }
        $groups = [Regex]::Replace($hex, '(.{4})(?!$)', '$1 ')
        [Console]::WriteLine([Environment]::NewLine + "HiCT release key  $groups" + [Environment]::NewLine)
        break
    }
}

function Install-HiCTPackage {
    param($Manifest)
    if ([long]$Manifest.expiresEpoch -le [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()) {
        Stop-HiCTInstaller 8 'This HiCT release information has expired.'
    }
    $current = Join-Path $installRoot 'current'
    if (-not $Portable -and -not $Version -and (Test-Path -LiteralPath $current -PathType Leaf)) {
        $installed = (Get-Content -LiteralPath $current -Raw).Trim()
        if ((Get-HiCTSafeVersion $Manifest.version) -lt (Get-HiCTSafeVersion $installed)) {
            Stop-HiCTInstaller 8 'A newer HiCT is installed. Use -Version to choose an older release.'
        }
    }
    $assets = @($Manifest.assets | Where-Object { $_.platform -ceq 'windows-x86_64' })
    if ($assets.Count -ne 1) { Stop-HiCTInstaller 6 'This release has no package for this platform.' }
    $asset = $assets[0]
    if ($asset.name -cne "HiCT-$($Manifest.version)-windows-x86_64-portable.zip" -or
        $asset.size -lt 1 -or $asset.size -gt 4294967296 -or $asset.sha256 -cnotmatch '^[0-9a-f]{64}$') {
        Stop-HiCTInstaller 8 'The release package name, size or checksum is invalid.'
    }
    Show-HiCTKey $Manifest.keyId
    $check = [char]0x2713
    $label = if ($Manifest.channel -ceq 'stable') { 'Stable' } else { 'Development' }
    [Console]::WriteLine("$check $label channel: HiCT $($Manifest.version), signed by HiCT release key $($Manifest.keyId)")
    $zip = Join-Path $scratch $asset.name
    $part = "$zip.part"
    $interrupted = 'The download was interrupted. Run the command again.'
    $tooLarge = 'The download exceeds the signed package size. Run the command again.'
    $step = 'Check download space'
    $commandDetail = 'DriveInfo.AvailableFreeSpace'
    $pathDetail = $scratch
    if ((Get-HiCTAvailableSpace $scratch) -lt $asset.size) {
        Stop-HiCTInstaller 4 "There is not enough free space to download HiCT. Free $($asset.size) bytes in $scratch and try again."
    }
    $step = 'Download package'
    $commandDetail = 'HTTPS GET'
    $pathDetail = "$downloads/$($Manifest.tag)/$($asset.name)"
    [Console]::WriteLine("Downloading HiCT $($Manifest.version) ($([Math]::Round($asset.size / 1000000, 1)) MB)$([char]0x2026)")
    try {
        Save-HiCTDownload "$downloads/$($Manifest.tag)/$($asset.name)" $part $asset.size
    } catch [IO.EndOfStreamException] {
        Stop-HiCTInstaller 7 $interrupted
    } catch [IO.InvalidDataException] {
        Stop-HiCTInstaller 7 $tooLarge
    } catch {
        if ((Test-Path -LiteralPath $part -PathType Leaf) -and (Get-Item -LiteralPath $part).Length -lt $asset.size) {
            Stop-HiCTInstaller 7 $interrupted
        }
        Stop-HiCTDownload $_ 'Could not connect to GitHub to download HiCT. Check your connection and run the command again.'
    }
    $step = 'Verify package'
    $commandDetail = 'Get-Item and Get-FileHash -Algorithm SHA256'
    $pathDetail = $part
    [Console]::WriteLine("Verifying the downloaded package$([char]0x2026)")
    $downloadedBytes = (Get-Item -LiteralPath $part).Length
    if ($downloadedBytes -lt $asset.size) { Stop-HiCTInstaller 7 $interrupted }
    if ($downloadedBytes -gt $asset.size) { Stop-HiCTInstaller 7 $tooLarge }
    if ((Get-FileHash -LiteralPath $part -Algorithm SHA256).Hash.ToLowerInvariant() -cne $asset.sha256) {
        Stop-HiCTInstaller 2 'The download is damaged (SHA-256 mismatch). Run the command again.'
    }
    Move-Item -LiteralPath $part -Destination $zip
    [Console]::WriteLine("$check Downloaded $($asset.name) ($([Math]::Round($asset.size / 1000000)) MB)")
    [Console]::WriteLine("$check Size and SHA-256 match the signed manifest")
    $destination = Join-Path $scratch 'extracted'
    $packageName = "HiCT-$($Manifest.version)-windows-x86_64"
    $staging = $null
    $step = 'Open destination'
    $commandDetail = 'CreateDirectory'
    $pathDetail = $Portable
    try {
        if ($Portable) { $destination = Resolve-HiCTLocalPath $Portable }
        $pathDetail = $destination
        $null = [IO.Directory]::CreateDirectory($destination)
        $package = Join-Path $destination $packageName
        $command = Join-Path $package 'bin/hict.cmd'
        if (Test-Path -LiteralPath $package) {
            Save-HiCTVerifiedPackage $zip $destination
            Stop-HiCTInstaller 4 "HiCT $($Manifest.version) is already unpacked in $package. Start it with `"$command`" or remove that folder."
        }
        $staging = Join-Path $destination ("$packageName.$([Guid]::NewGuid().ToString('N')).partial")
        $step = 'Unpack package'
        $commandDetail = 'Expand-Archive'
        [Console]::WriteLine("Unpacking HiCT into $destination$([char]0x2026)")
        $zone = $null
        if ($env:OS -ceq 'Windows_NT') { $zone = Get-Item -LiteralPath $zip -Stream Zone.Identifier -ErrorAction SilentlyContinue }
        [Console]::WriteLine("Zone.Identifier on downloaded package: $([bool]$zone)")
        if ($zone) { Unblock-File -LiteralPath $zip }
        $commandDetail = 'ZipFile.OpenRead and DriveInfo.AvailableFreeSpace'
        Add-Type -AssemblyName System.IO.Compression.FileSystem
        $archive = [IO.Compression.ZipFile]::OpenRead($zip)
        try {
            [long]$expandedBytes = 0
            foreach ($entry in $archive.Entries) { $expandedBytes += $entry.Length }
        } finally { $archive.Dispose() }
        if ((Get-HiCTAvailableSpace $destination) -lt $expandedBytes) {
            $keepDestination = if ($Portable) { $destination } else { '' }
            Save-HiCTVerifiedPackage $zip $keepDestination
            Stop-HiCTInstaller 3 "There is not enough free space to unpack HiCT. Free $expandedBytes bytes in $destination and try again."
        }
        $step = 'Create partial folder'
        $commandDetail = 'Directory.CreateDirectory'
        $null = [IO.Directory]::CreateDirectory($staging)
        $step = 'Unpack package'
        $commandDetail = 'Expand-Archive'
        Expand-Archive -LiteralPath $zip -DestinationPath $staging
        $unpacked = Join-Path $staging $packageName
        if (-not (Test-Path -LiteralPath (Join-Path $unpacked 'bin/hict.cmd') -PathType Leaf)) {
            throw [IO.InvalidDataException]::new('The unpacked HiCT package is incomplete.')
        }
        if ($env:OS -ceq 'Windows_NT') {
            Get-ChildItem -LiteralPath $unpacked -Recurse -File | ForEach-Object {
                if (Get-Item -LiteralPath $_.FullName -Stream Zone.Identifier -ErrorAction SilentlyContinue) {
                    Unblock-File -LiteralPath $_.FullName
                }
            }
        }
        $commandDetail = 'Directory.Move'
        [IO.Directory]::Move($unpacked, $package)
    } catch {
        $unpackFailure = $_
        $keepDestination = if ($Portable -and $destination -ne (Join-Path $scratch 'extracted')) { $destination } else { '' }
        Save-HiCTVerifiedPackage $zip $keepDestination
        if ($step -cin @('Open destination', 'Create partial folder') -or
            $unpackFailure.Exception.GetBaseException() -is [UnauthorizedAccessException]) {
            Stop-HiCTInstaller 4 'Could not create the portable folder. Check that you can write there and try again.' $unpackFailure.Exception.Message
        }
        Stop-HiCTInstaller 4 'Could not unpack the verified HiCT package. Check that the destination has enough space and that you can write there, then try again.' $unpackFailure.Exception.Message
    } finally {
        if ($staging) { Remove-Item -LiteralPath $staging -Recurse -Force -ErrorAction SilentlyContinue }
    }
    if ($Portable) {
        [Console]::WriteLine("HiCT $($Manifest.version) is ready in $package.")
        return
    }
    $options = @('install', '--from', $package, '--yes')
    if ($Data) { $options += @('--data', $Data) }
    if ($NoDock) { $options += '--no-dock' }
    if ($NoDesktop) { $options += '--no-desktop' }
    if ($NoMenu) { $options += '--no-menu' }
    $step = 'Install package'
    $commandDetail = "$command install"
    $pathDetail = $installRoot
    & $command @options
    if ($LASTEXITCODE -ne 0) {
        Stop-HiCTInstaller $LASTEXITCODE 'HiCT could not finish installing. Check that you can write to the installation folder and try again.'
    }
    [Console]::WriteLine("HiCT $($Manifest.version) is ready in $installRoot.")
    if (-not $NoStart) {
        [Console]::WriteLine("Starting HiCT$([char]0x2026)")
        $step = 'Start HiCT'
        $commandDetail = 'Start-Process'
        $pathDetail = Join-Path $installRoot 'HiCT.exe'
        try { Start-Process -FilePath $pathDetail } catch {
            Stop-HiCTInstaller 4 'HiCT was installed but could not start. Open HiCT from the application menu or start it from the terminal.' $_.Exception.Message
        }
    }
}

$defaultTag = '@HICT_INSTALL_TAG@'
if ($defaultTag.StartsWith('@')) { $defaultTag = '' }
$defaultChannel = if ($defaultTag.StartsWith('jvm-sfx-native-')) { 'development' } else { 'stable' }
$explicitChannel = [bool]$PSBoundParameters.ContainsKey('Channel')
if (-not $Channel) { $Channel = $defaultChannel }
if ($Channel -cnotin @('stable', 'development')) { Stop-HiCTInstaller 5 'Use -Channel stable or -Channel development.' }
$testMode = $env:HICT_INSTALL_TEST_MODE -ceq '1'
if (($BaseUrl -or $CaCert -or $env:HICT_TRUSTED_KEYS_FILE) -and -not $testMode) {
    Stop-HiCTInstaller 8 'Installer test options require HICT_INSTALL_TEST_MODE=1.'
}
if ($testMode) {
    $escape = [char]27
    [Console]::Error.WriteLine("${escape}[31mTEST KEYS${escape}[0m")
}
$isWindowsHost = $env:OS -ceq 'Windows_NT'
if (-not $isWindowsHost -and -not $testMode) { Stop-HiCTInstaller 6 'This installer requires Windows 10 or 11 x64.' }
if ($isWindowsHost -and ([Environment]::OSVersion.Version.Major -lt 10 -or $env:PROCESSOR_ARCHITECTURE -cne 'AMD64')) {
    Stop-HiCTInstaller 6 'This installer requires Windows 10 or 11 x64.'
}
$local = if ($env:LOCALAPPDATA) { $env:LOCALAPPDATA } else { Join-Path $HOME 'AppData/Local' }
$installRoot = Join-Path $local 'Programs/HiCT'
if ($Uninstall) {
    $starter = Join-Path $installRoot 'HiCT.exe'
    if (-not (Test-Path -LiteralPath $starter -PathType Leaf)) { Stop-HiCTInstaller 8 'HiCT is not installed for this user.' }
    $step = 'Uninstall HiCT'
    $commandDetail = 'HiCT.exe uninstall --yes'
    $pathDetail = $starter
    & $starter uninstall --yes | ForEach-Object { $_ }
    if ($LASTEXITCODE -ne 0) {
        Stop-HiCTInstaller $LASTEXITCODE 'HiCT could not finish uninstalling. Check that you can write to the installation folder and try again.'
    }
    exit 0
}
try {
    if ($Version) { $null = Get-HiCTSafeVersion $Version }
} catch { Stop-HiCTInstaller 5 'Enter a valid HiCT version.' }
if (-not (Get-Command Get-HiCTReleaseSignatureResult -ErrorAction SilentlyContinue)) {
    if (-not $PSScriptRoot) { Stop-HiCTInstaller 3 'This build has no release keys. Download HiCT from the release page.' }
    . (Join-Path $PSScriptRoot 'lib/Verify.ps1')
}
$keys = if ($testMode -and $env:HICT_TRUSTED_KEYS_FILE) {
    Get-Content -LiteralPath $env:HICT_TRUSTED_KEYS_FILE
} else { Get-HiCTEmbeddedKeyTable }
if (-not $keys) { Stop-HiCTInstaller 3 'This build has no release keys. Download HiCT from the release page.' }
$mid = [char]0x00b7
[Console]::WriteLine("HiCT installer 1 $mid Windows $([Environment]::OSVersion.Version) $mid x64 $mid no administrator rights needed")
$downloads = 'https://github.com/ctlab/HiCT_JVM/releases/download'
$api = 'https://api.github.com/repos/ctlab/HiCT_JVM/releases'
if ($BaseUrl) {
    $downloads = $BaseUrl.TrimEnd('/') + '/releases/download'
    $api = $BaseUrl.TrimEnd('/') + '/api/releases'
}
$testTrust = if ($CaCert) { Use-HiCTTestCA $CaCert } else { $null }
$scratch = Join-Path ([IO.Path]::GetTempPath()) ("hict-install-" + [Guid]::NewGuid().ToString('N'))
$keepScratch = $false
try {
    $step = 'Check release'
    $commandDetail = 'download and verify the release manifest'
    $pathDetail = $downloads
    [Console]::WriteLine("Checking the HiCT release$([char]0x2026)")
    $null = [IO.Directory]::CreateDirectory($scratch)
} catch { Stop-HiCTInstaller 4 'Could not create a temporary folder.' }
try {
    $manifest = Find-HiCTManifest
    if (-not $List) { Install-HiCTPackage $manifest }
} finally {
    if (-not $keepScratch) { Remove-Item -LiteralPath $scratch -Recurse -Force -ErrorAction SilentlyContinue }
}
