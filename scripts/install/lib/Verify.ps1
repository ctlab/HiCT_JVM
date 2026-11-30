# Compatible with Windows PowerShell 5.1 and PowerShell 7.
function Convert-HiCTP256Signature {
    param([byte[]]$Der)

    if ($Der.Length -lt 8 -or $Der.Length -gt 72 -or $Der[0] -ne 0x30 -or $Der[1] -ne ($Der.Length - 2)) {
        throw 'Invalid ECDSA signature sequence'
    }
    $result = New-Object byte[] 64
    $position = 2
    for ($part = 0; $part -lt 2; $part++) {
        if ($position + 2 -ge $Der.Length -or $Der[$position] -ne 0x02) {
            throw 'Invalid ECDSA signature integer'
        }
        $size = [int]$Der[$position + 1]
        $position += 2
        if ($size -lt 1 -or $size -gt 33 -or $position + $size -gt $Der.Length -or $Der[$position] -ge 0x80) {
            throw 'Invalid ECDSA signature integer'
        }
        if ($size -gt 1 -and $Der[$position] -eq 0) {
            if ($Der[$position + 1] -lt 0x80) {
                throw 'Non-canonical ECDSA signature integer'
            }
            $position++
            $size--
        }
        if ($size -gt 32) {
            throw 'ECDSA signature integer exceeds 256 bits'
        }
        [Array]::Copy($Der, $position, $result, ($part * 32 + 32 - $size), $size)
        $position += $size
    }
    if ($position -ne $Der.Length) { throw 'Trailing bytes in ECDSA signature' }
    return ,$result
}

function Test-HiCTP256Signature {
    param([string]$File, [byte[]]$Signature, [string]$Spki)

    $ecdsa = $null
    $stream = $null
    $sha256 = $null
    try {
        $publicKey = [Convert]::FromBase64String($Spki)
        if ($publicKey.Length -ne 91 -or
            [BitConverter]::ToString($publicKey, 0, 27) -cne '30-59-30-13-06-07-2A-86-48-CE-3D-02-01-06-08-2A-86-48-CE-3D-03-01-07-03-42-00-04') {
            return $false
        }
        $point = New-Object System.Security.Cryptography.ECPoint
        $point.X = [byte[]]$publicKey[27..58]
        $point.Y = [byte[]]$publicKey[59..90]
        $parameters = New-Object System.Security.Cryptography.ECParameters
        $parameters.Curve = [System.Security.Cryptography.ECCurve+NamedCurves]::nistP256
        $parameters.Q = $point
        $ecdsa = [System.Security.Cryptography.ECDsa]::Create($parameters)
        $stream = [IO.File]::OpenRead($File)
        $sha256 = [System.Security.Cryptography.SHA256]::Create()
        $hash = $sha256.ComputeHash($stream)
        $p1363 = Convert-HiCTP256Signature $Signature
        return $ecdsa.VerifyHash($hash, $p1363)
    } catch {
        return $false
    } finally {
        if ($null -ne $stream) { $stream.Dispose() }
        if ($null -ne $sha256) { $sha256.Dispose() }
        if ($null -ne $ecdsa) { $ecdsa.Dispose() }
    }
}

function Get-HiCTEmbeddedKeyTable {
    # HICT_EMBEDDED_KEY_TABLE
}

function Get-HiCTReleaseSignatureResult {
    param([string]$File, [string]$SignatureFile, [string]$Channel, [int]$Major, [string]$KeyId)

    if ($env:HICT_INSTALL_TEST_MODE -ceq '1' -and $env:HICT_TRUSTED_KEYS_FILE) {
        $escape = [char]27
        [Console]::Error.WriteLine("${escape}[31mTEST KEYS${escape}[0m")
        $rows = Get-Content -LiteralPath $env:HICT_TRUSTED_KEYS_FILE -ErrorAction Stop
    } else {
        $rows = Get-HiCTEmbeddedKeyTable
    }
    if (-not $rows) { return 'NO_KEYS' }
    $info = Get-Item -LiteralPath $SignatureFile -ErrorAction SilentlyContinue
    if ($null -eq $info -or $info.Length -lt 8 -or $info.Length -gt 72) { return 'UNVERIFIABLE' }

    $signature = [IO.File]::ReadAllBytes($info.FullName)
    foreach ($row in $rows) {
        $id, $role, $majors, $state, $spki = $row -csplit '\|', 5
        if (($majors -csplit ',') -cnotcontains [string]$Major) { continue }
        if ($Channel -ceq 'stable') {
            if ($role -cnotin @('release', 'recovery')) { continue }
        } elseif ($Channel -ceq 'development') {
            if ($role -cnotin @('development', 'recovery')) { continue }
        } else {
            return 'UNVERIFIABLE'
        }
        if (Test-HiCTP256Signature $File $signature $spki) {
            if ($state -ceq 'withdrawn') { return 'WITHDRAWN' }
            if ($state -ceq 'active' -and (-not $KeyId -or $KeyId -ceq $id)) { return 'VERIFIED' }
        }
    }
    return 'UNVERIFIABLE'
}
