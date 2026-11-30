#pragma once

#include <chrono>
#include <filesystem>
#include <fstream>
#include <optional>
#include <regex>
#include <string>

namespace hict_update {
namespace fs = std::filesystem;

struct Pending {
  std::string record;
  std::string version;
  std::string previous;
};

inline std::string short_record(const fs::path& file) {
  std::error_code error;
  if (!fs::is_regular_file(fs::symlink_status(file, error)) || fs::file_size(file, error) > 1024 || error) return {};
  std::ifstream input(file);
  std::string value;
  std::getline(input, value);
  return value;
}

inline std::optional<Pending> read(const fs::path& root, const std::string& version) {
  const auto record = short_record(root / "pending.json");
  static const std::regex syntax(
    R"hict(\{"version":"([0-9][A-Za-z0-9._+-]{0,119})","previous":"([0-9][A-Za-z0-9._+-]{0,119})","since":[0-9]+\})hict");
  std::smatch fields;
  if (!std::regex_match(record, fields, syntax) || fields[1].str() != version || fields[2].str() == version) {
    return std::nullopt;
  }
  return Pending{record, version, fields[2].str()};
}

inline bool replace(const fs::path& source, const fs::path& destination) {
#ifdef _WIN32
  return MoveFileExW(source.c_str(), destination.c_str(), MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH) != 0;
#else
  std::error_code error;
  fs::rename(source, destination, error);
  return !error;
#endif
}

inline bool rollback(const fs::path& root, const Pending& pending, int exit_code,
                     std::chrono::steady_clock::time_point started) {
  if (exit_code == 0 || std::chrono::steady_clock::now() - started >= std::chrono::seconds(120)
      || short_record(root / "pending.json") != pending.record || short_record(root / "current") != pending.version) {
    return false;
  }
  const auto suffix = std::chrono::steady_clock::now().time_since_epoch().count();
  auto staged = root / (".hict-rollback-" + std::to_string(suffix));
  {
    std::ofstream output(staged, std::ios::binary | std::ios::trunc);
    output << pending.previous << '\n';
    output.close();
    if (!output) return false;
  }
  if (!replace(staged, root / "current")) {
    std::error_code ignored;
    fs::remove(staged, ignored);
    return false;
  }
  // Preserve the failed version and its receipt for diagnosis.
  replace(root / "pending.json", root / "last-update-failed.json");
  return true;
}

} // namespace hict_update
