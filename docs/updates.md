# Verified HiCT updates

Open **Settings → Updates** in the HiCT Launcher. It checks for updates once a
day by default. Use **Check now** to check immediately.

- **Stable (recommended)** follows the main releases.
- **Development** follows builds from the `jvm-sfx-native` branch and uses a
  separate signing key. Choose the channel in Settings.

Choose **Install and restart HiCT** to install a verified update. When a map is
open, choose **Save session and restart** to return to it afterward. The
Launcher keeps the previous version and restores it if the new version fails
its startup check. **Go back** in Settings switches between installed versions
locally. Portable mode offers to save the verified package next to the one you
started.

## How HiCT verifies a release

The Launcher makes HTTPS requests to the HiCT GitHub repository for release
information and files. An offline recovery key signs the keyring trusted by
the Launcher. The channel's active release key signs the update manifest and
each package. HiCT verifies these ECDSA P-256 signatures and checks the package
size and SHA-256 before unpacking. The Launcher builds download addresses from
HiCT's fixed GitHub repository, the signed tag and the signed file name. GitHub Actions also
attests the platform package bytes for independent verification.

The release keys and their fingerprints are displayed under **Settings →
Updates**. A build that ships without signed update information remains
available on the release page for manual download. [HiCT releases](https://github.com/ctlab/HiCT_JVM/releases)

## Verify a package by hand

Compare the public key's fingerprint with the fingerprint from an independently
trusted HiCT source. Use the key matching the manifest's `keyId` and download
the detached `.sig` from the same release as the file.

```sh
openssl dgst -sha256 -verify hict3-release-A.pub.pem \
  -signature hict-update-stable.json.sig hict-update-stable.json

openssl dgst -sha256 -verify hict3-release-A.pub.pem \
  -signature HiCT-VERSION-linux-x86_64.run.sig HiCT-VERSION-linux-x86_64.run
```

OpenSSL prints `Verified OK` on success. Compare the package checksum with
the `sha256` in the verified manifest. Use `sha256sum` on Linux, `shasum -a 256`
on macOS, or `Get-FileHash -Algorithm SHA256` on Windows.

## Turn checks off

Clear **Check for updates when the Launcher starts (once a day)** in Settings
to keep manual checks available. Set `HICT_UPDATE_DISABLE=1` in the Launcher's
environment to turn off both automatic and manual checks.
