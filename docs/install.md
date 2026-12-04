# Install HiCT from the terminal

The one-line installers use your account's application folders and keep maps,
sessions, and processed data in the folder you choose. They verify the release
manifest before downloading and unpacking the package. Releases with a signed
manifest include the installer scripts.

## Development

macOS 12 or newer and Linux x86-64 with glibc 2.17 or newer

<!-- installer-check: development sh -->
```sh
curl -fsSLO https://github.com/ctlab/HiCT_JVM/releases/download/latest-jvm-sfx-native/install-hict.sh && sh install-hict.sh --channel development --no-start
```

Windows 10 or 11 x64, in Windows PowerShell

<!-- installer-check: development powershell -->
```powershell
& ([scriptblock]::Create((irm https://github.com/ctlab/HiCT_JVM/releases/download/latest-jvm-sfx-native/install-hict.ps1))) -Channel development -NoStart
```

## Stable

If the Stable command returns 404 before v3.1.0, use the Development command above.

macOS and Linux

<!-- installer-check: stable sh -->
```sh
curl -fsSLO https://github.com/ctlab/HiCT_JVM/releases/latest/download/install-hict.sh && sh install-hict.sh --no-start
```

With wget

```sh
wget -q https://github.com/ctlab/HiCT_JVM/releases/latest/download/install-hict.sh && sh install-hict.sh --no-start
```

Windows PowerShell

<!-- installer-check: stable powershell -->
```powershell
& ([scriptblock]::Create((irm https://github.com/ctlab/HiCT_JVM/releases/latest/download/install-hict.ps1))) -NoStart
```

Remove `--no-start` or `-NoStart` to open HiCT as soon as installation finishes.

If the computer only allows approved scripts, download the HiCT `.exe` from
the release page.

## Choose a version and installation options

| Shell | PowerShell | Effect |
| --- | --- | --- |
| `--channel development` | `-Channel development` | Install the latest signed Development build. Use `stable` to select Stable. |
| `--version VERSION` | `-Version VERSION` | Install that version alongside the others. |
| `--portable DIR` | `-Portable DIR` | Verify and unpack into a versioned HiCT folder inside `DIR`. Creates `DIR` if needed. |
| `--data DIR` | `-Data DIR` | Select the maps and sessions folder. The first installation defaults to `~/HiCT`. |
| `--no-dock` | `-NoDock` | Skip the Dock shortcut on macOS. |
| `--no-desktop` | `-NoDesktop` | Skip the Desktop shortcut. |
| `--no-menu` | `-NoMenu` | Skip the applications or Start menu shortcut. |
| `--no-start` | `-NoStart` | Finish installation and return to the terminal. |
| `--list` | `-List` | Show signed versions available on GitHub. |
| `--uninstall` | `-Uninstall` | Remove the installation and keep the data folder. |

A script downloaded from a specific release installs that release by default.

Portable mode accepts `.`, `..`, home-relative paths such as `~/HiCT` and
paths containing spaces. It leaves other files in the destination alone. If
the versioned HiCT folder already exists, start HiCT from that folder or
remove the folder before trying again.

On macOS and Linux, you can also unpack a downloaded runfile with
`sh HiCT-<version>-<platform>.run --hict-extract-only DIR`. If the installer
cannot unpack a verified download, it prints where it kept the package and
the command to unpack it manually.

## Compare the first-install fingerprint

The first download establishes trust in the key embedded in the installer.
If the connection uses an intercepting proxy, compare the full 64-character
fingerprint printed by the installer with a copy you obtained separately, such
as the HiCT paper or the lab website over a different connection. Stop if the
fingerprints differ. After installation, the Launcher verifies updates with
the bundled release keys.

To verify a downloaded manifest yourself, use the public key for its `keyId`:

```sh
openssl dgst -sha256 -verify hict3-release-A.pub.pem \
  -signature hict-update-stable.json.sig hict-update-stable.json
```

After `Verified OK`, compare `shasum -a 256` for the file with the matching
entry in the signed manifest. On Linux you can use `sha256sum` instead, and on
Windows use `Get-FileHash -Algorithm SHA256`.
