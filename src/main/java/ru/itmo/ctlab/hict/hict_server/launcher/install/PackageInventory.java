package ru.itmo.ctlab.hict.hict_server.launcher.install;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Set;
import java.util.regex.Pattern;

final class PackageInventory {
  private static final int MAX_MANIFEST_BYTES = 32 * 1024 * 1024;
  private static final Pattern VERSION = Pattern.compile("[0-9]+\\.[0-9]+\\.[0-9]+(?:[-.+][A-Za-z0-9.+_-]+)?");
  private static final Pattern SHA256 = Pattern.compile("[0-9a-f]{64}");
  private static final String INVENTORY = "payload-files.sha256";

  private record Entry(boolean link, String digest) {}

  record Verified(String digest, Set<Path> files, Set<Path> directories, long bytes) {}

  private PackageInventory() {}

  static String version(Path root) throws IOException {
    Path versionFile = root.resolve("install-version.txt");
    if (!Files.isRegularFile(versionFile, LinkOption.NOFOLLOW_LINKS) || Files.size(versionFile) > 121) {
      throw new IOException("Package has no valid installation version");
    }
    String value = Files.readString(versionFile, StandardCharsets.US_ASCII).strip();
    if (!validVersion(value)) throw new IOException("Package has an invalid installation version");
    return value;
  }

  static boolean validVersion(String value) {
    return value != null && value.length() <= 120 && VERSION.matcher(value).matches();
  }

  static String verify(Path root) throws IOException {
    return verify(root, true).digest();
  }

  static Verified verify(Path root, boolean exact) throws IOException {
    Path manifest = root.resolve(INVENTORY);
    if (!Files.isRegularFile(manifest, LinkOption.NOFOLLOW_LINKS) || Files.size(manifest) > MAX_MANIFEST_BYTES) {
      throw new IOException("Package has no valid " + INVENTORY);
    }
    var entries = new HashMap<String, Entry>();
    try (var lines = Files.newBufferedReader(manifest)) {
      for (String line; (line = lines.readLine()) != null;) {
        String[] item = line.split("\\t", -1);
        if (item.length != 3 || (!item[0].equals("F") && !item[0].equals("L"))
          || !SHA256.matcher(item[1]).matches()) {
          throw new IOException("Malformed package inventory");
        }
        Path location = safeRelative(root, item[2]);
        if (location.equals(manifest) || entries.putIfAbsent(item[2], new Entry(item[0].equals("L"), item[1])) != null) {
          throw new IOException("Duplicate file in package inventory: " + item[2]);
        }
      }
    }
    if (!entries.containsKey("install-version.txt") || !entries.containsKey("lib/hict.jar")) {
      throw new IOException("Package inventory is missing required files");
    }
    var payloadFiles = new HashSet<Path>();
    var payloadDirectories = new HashSet<Path>();
    Path realRoot = root.toRealPath();
    long bytes = Files.size(manifest);
    for (var item : entries.entrySet()) {
      String name = item.getKey();
      Entry expected = item.getValue();
      Path path = safeRelative(root, name);
      for (Path parent = path.getParent(); payloadDirectories.add(parent) && !parent.equals(root); parent = parent.getParent()) {
        if (!Files.isDirectory(parent, LinkOption.NOFOLLOW_LINKS)) {
          throw new IOException("Invalid directory for package file " + name);
        }
      }
      String actual;
      if (Files.isSymbolicLink(path) && expected.link()) {
        Path target = Files.readSymbolicLink(path);
        if (target.isAbsolute() || !path.toRealPath().startsWith(realRoot)) {
          throw new IOException("Link leaves package: " + name);
        }
        actual = HexFormat.of().formatHex(digest().digest(slash(target).getBytes(StandardCharsets.UTF_8)));
      } else if (Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS) && !expected.link()) {
        actual = sha256(path);
        bytes = Math.addExact(bytes, Files.size(path));
      } else {
        throw new IOException("Missing or unexpected file type for " + name);
      }
      if (!actual.equals(expected.digest())) throw new IOException("Package checksum failed for " + name);
      payloadFiles.add(path);
    }
    payloadFiles.add(manifest);
    if (exact) {
      try (var tree = Files.walk(root)) {
        for (Path path : (Iterable<Path>) tree::iterator) {
          if (!payloadFiles.contains(path) && !Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Unexpected file in package: " + root.relativize(path));
          }
        }
      }
    }
    return new Verified(sha256(manifest), Set.copyOf(payloadFiles), Set.copyOf(payloadDirectories), bytes);
  }

  static Path safeRelative(Path root, String name) throws IOException {
    if (name.isBlank() || name.indexOf('\\') >= 0 || name.indexOf(':') >= 0 || name.startsWith("/")) {
      throw new IOException("Invalid package path: " + name);
    }
    Path path = root;
    for (String part : name.split("/", -1)) {
      if (part.isEmpty() || part.equals(".") || part.equals("..")) {
        throw new IOException("Invalid package path: " + name);
      }
      path = path.resolve(part);
    }
    return path;
  }

  static String sha256(Path file) throws IOException {
    MessageDigest digest = digest();
    try (var input = Files.newInputStream(file)) {
      byte[] buffer = new byte[65536];
      for (int length; (length = input.read(buffer)) != -1;) digest.update(buffer, 0, length);
    }
    return HexFormat.of().formatHex(digest.digest());
  }

  static String slash(Path path) { return path.toString().replace(java.io.File.separatorChar, '/'); }

  private static MessageDigest digest() {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException(impossible);
    }
  }
}
