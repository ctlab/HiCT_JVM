#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <mach-o/dyld.h>
#include <spawn.h>
#include <string>
#include <sys/wait.h>
#include <unistd.h>
#include <vector>

#include "../update_rollback.h"

namespace fs = std::filesystem;
extern char **environ;

static bool valid_version(const std::string& value) {
  return value.size() <= 120 && !value.empty() && value.front() >= '0' && value.front() <= '9'
    && value.find_first_not_of("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz.+_-") == std::string::npos;
}

static std::string line(const fs::path& file) {
  std::ifstream input(file);
  std::string value;
  std::getline(input, value);
  return value;
}

static int run(std::vector<std::string> arguments) {
  std::vector<char*> argv;
  for (auto& value : arguments) argv.push_back(value.data());
  argv.push_back(nullptr);
  pid_t child;
  if (posix_spawn(&child, argv[0], nullptr, nullptr, argv.data(), environ) != 0) return 1;
  int status = 0;
  if (waitpid(child, &status, 0) < 0) return 1;
  return WIFEXITED(status) ? WEXITSTATUS(status) : 1;
}

static fs::path own_bundle() {
  uint32_t size = 0;
  _NSGetExecutablePath(nullptr, &size);
  std::string executable(size, '\0');
  if (_NSGetExecutablePath(executable.data(), &size) != 0) return {};
  return fs::canonical(executable.c_str()).parent_path().parent_path().parent_path();
}

static fs::path unpack_copy(const fs::path& app, const fs::path& home) {
  auto resources = app / "Contents/Resources";
  auto version = line(resources / "portable-version");
  if (!valid_version(version)) return {};
  auto archive = resources / "portable-payload.tar.gz";
  if (!fs::is_regular_file(archive)) return {};
  auto package = line(resources / "portable-package");
  if (package.empty() || package.front() == '.' ||
      package.find_first_not_of("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz.+_-") != std::string::npos) {
    return {};
  }
  auto parent = home / "Library/Caches/HiCT/app";
  fs::create_directories(parent);
  auto final = parent / package;
  if (fs::is_regular_file(final / "bin/hict")) return final;
  std::string staging = (parent / ".hict-app-XXXXXX").string();
  if (mkdtemp(staging.data()) == nullptr) return {};
  if (run({"/usr/bin/tar", "-xzf", archive.string(), "-C", staging}) != 0) {
    fs::remove_all(staging);
    return {};
  }
  auto extracted = fs::path(staging) / package;
  std::error_code error;
  fs::rename(extracted, final, error);
  fs::remove_all(staging);
  return fs::is_regular_file(final / "bin/hict") ? final : fs::path{};
}

int main(int argc, char** argv) {
  try {
    const char* home_value = std::getenv("HOME");
    if (home_value == nullptr || *home_value == '\0') return 4;
    fs::path home(home_value);
    auto app = own_bundle();
    const bool bundled = fs::is_regular_file(app / "Contents/Resources/portable-payload.tar.gz");
    auto root = home / "Library/Application Support/HiCT";
    std::string version = line(root / "current");
    fs::path package;
    if (bundled) {
      package = unpack_copy(app, home);
      setenv("HICT_PORTABLE_PACKAGE_PATH", app.c_str(), 1);
      if (std::getenv("DATA_DIR") == nullptr) {
        setenv("HICT_PORTABLE_DATA_DIR", app.parent_path().c_str(), 1);
      }
    } else if (valid_version(version)) {
      package = root / "versions" / version;
      if (std::getenv("DATA_DIR") == nullptr) {
        auto data = line(root / "data" / version);
        if (!data.empty()) {
          setenv("DATA_DIR", data.c_str(), 1);
          setenv("HICT_LAUNCHER_DEFAULT_DATA_DIR", "1", 1);
        }
      }
      if (std::getenv("HICT_LAUNCHER_CONFIG") == nullptr) {
        setenv("HICT_LAUNCHER_CONFIG", (root / "settings/launcher.properties").c_str(), 1);
      }
    }
    auto executable = package / "bin/hict";
    if (package.empty() || !fs::is_regular_file(executable)) {
      return run({"/usr/bin/osascript", "-e",
        "display alert \"HiCT is not installed. Run the downloaded file again.\""}) == 0 ? 8 : 4;
    }
    if (argc > 1 && std::string(argv[1]) == "--dry-run") {
      std::cout << executable.string() << '\n';
      return 0;
    }
    std::string command = executable.string();
    const auto pending = bundled || (argc > 1 && std::string(argv[1]) != "launcher")
      ? std::nullopt : hict_update::read(root, version);
    if (pending && fs::is_regular_file(root / "versions" / pending->previous / "bin/hict")) {
      std::vector<std::string> trial{command};
      for (int index = 1; index < argc; ++index) trial.emplace_back(argv[index]);
      setenv("HICT_UPDATE_PENDING_VERSION", version.c_str(), 1);
      const auto started = std::chrono::steady_clock::now();
      int status = run(trial);
      unsetenv("HICT_UPDATE_PENDING_VERSION");
      if (!hict_update::rollback(root, *pending, status, started)) return status;
      command = (root / "versions" / pending->previous / "bin/hict").string();
      if (std::getenv("HICT_LAUNCHER_DEFAULT_DATA_DIR") != nullptr) {
        auto data = line(root / "data" / pending->previous);
        if (!data.empty()) setenv("DATA_DIR", data.c_str(), 1);
      }
    }
    std::vector<char*> arguments{command.data()};
    for (int index = 1; index < argc; ++index) arguments.push_back(argv[index]);
    arguments.push_back(nullptr);
    execv(command.c_str(), arguments.data());
    return 4;
  } catch (const std::exception& failure) {
    std::cerr << failure.what() << '\n';
    return 4;
  }
}
