#!/usr/bin/env bash
set -euo pipefail
app=$1
arch=$2
version=$3
icon=$4
script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
contents=$app/Contents
mkdir -p "$contents/MacOS" "$contents/Resources"
clang++ -std=c++17 -O2 -arch "$arch" -mmacosx-version-min=12.0 \
  "$script_dir/macos_launcher/HiCTInstalledStarter.cpp" -o "$contents/MacOS/HiCT"
cat > "$contents/Info.plist" <<PLIST
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
<key>CFBundleName</key><string>HiCT</string>
<key>CFBundleDisplayName</key><string>HiCT</string>
<key>CFBundleIdentifier</key><string>ru.itmo.ctlab.hict</string>
<key>CFBundleExecutable</key><string>HiCT</string>
<key>CFBundleIconFile</key><string>hict.icns</string>
<key>CFBundlePackageType</key><string>APPL</string>
<key>CFBundleShortVersionString</key><string>${version%%-*}</string>
<key>LSMinimumSystemVersion</key><string>12.0</string>
<key>NSHighResolutionCapable</key><true/>
</dict></plist>
PLIST
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
iconset=$scratch/hict.iconset
mkdir "$iconset"
for size in 16 32 128 256 512; do
  sips -z "$size" "$size" "$icon" --out "$iconset/icon_${size}x${size}.png" >/dev/null
  doubled=$((2 * size))
  sips -z "$doubled" "$doubled" "$icon" --out "$iconset/icon_${size}x${size}@2x.png" >/dev/null
done
iconutil -c icns "$iconset" -o "$contents/Resources/hict.icns"
plutil -lint "$contents/Info.plist"
codesign --force -s - "$app"
codesign -v "$app"
