package ru.itmo.ctlab.hict.hict_server.launcher.install;

import java.nio.file.Path;
import java.util.Locale;
import java.util.Map;

public record InstallPaths(Platform platform, Path home, Path root, Path config, Path applications,
                           Path menu, Path icons, Path bin, Path desktop) {
  public enum Platform {
    LINUX, MAC, WINDOWS
  }

  public static InstallPaths system() {
    var os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
    Platform platform = os.contains("mac") || os.contains("darwin") ? Platform.MAC
      : os.contains("win") ? Platform.WINDOWS : Platform.LINUX;
    var fallback = Path.of(System.getProperty("user.home"));
    var environment = System.getenv();
    var home = setting(environment, platform == Platform.WINDOWS ? "USERPROFILE" : "HOME", fallback);
    return resolve(platform, home, environment);
  }

  public static InstallPaths resolve(Platform platform, Path home, Map<String, String> environment) {
    home = home.toAbsolutePath().normalize();
    Path desktop = home.resolve("Desktop");
    return switch (platform) {
      case LINUX -> {
        Path data = setting(environment, "XDG_DATA_HOME", home.resolve(".local/share"));
        Path config = setting(environment, "XDG_CONFIG_HOME", home.resolve(".config")).resolve("HiCT");
        yield new InstallPaths(platform, home, data.resolve("hict"), config, null, data.resolve("applications"),
          data.resolve("icons/hicolor"), home.resolve(".local/bin"), desktop);
      }
      case MAC -> {
        Path support = home.resolve("Library/Application Support");
        yield new InstallPaths(platform, home, support.resolve("HiCT"), support.resolve("HiCT/settings"),
          home.resolve("Applications"), null, null, null, desktop);
      }
      case WINDOWS -> {
        Path local = setting(environment, "LOCALAPPDATA", home.resolve("AppData/Local"));
        Path roaming = setting(environment, "APPDATA", home.resolve("AppData/Roaming"));
        yield new InstallPaths(platform, home, local.resolve("Programs/HiCT"), roaming.resolve("HiCT"),
          null, roaming.resolve("Microsoft/Windows/Start Menu/Programs"), null, null, desktop);
      }
    };
  }

  private static Path setting(Map<String, String> environment, String key, Path fallback) {
    var value = environment.get(key);
    if (value == null || value.isBlank()) return fallback;
    var path = Path.of(value);
    return path.isAbsolute() ? path.normalize() : fallback;
  }

  public Path versionDirectory(String version) { return root.resolve("versions").resolve(version); }
}
