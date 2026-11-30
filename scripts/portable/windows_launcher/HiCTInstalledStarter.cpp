#include <windows.h>
#include <shellapi.h>

#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>
#include <vector>

#include "../update_rollback.h"

namespace fs = std::filesystem;

static std::wstring env(const wchar_t* name) {
  DWORD length = GetEnvironmentVariableW(name, nullptr, 0);
  if (length == 0) return {};
  std::wstring value(length, L'\0');
  DWORD used = GetEnvironmentVariableW(name, value.data(), length);
  return used < length ? value.substr(0, used) : std::wstring{};
}

static std::wstring utf8_line(const fs::path& file) {
  std::ifstream input(file, std::ios::binary);
  std::string bytes;
  std::getline(input, bytes);
  if (bytes.empty() || bytes.size() > 32768) return {};
  int length = MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, bytes.data(),
    static_cast<int>(bytes.size()), nullptr, 0);
  if (length <= 0) return {};
  std::wstring result(length, L'\0');
  MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, bytes.data(), static_cast<int>(bytes.size()),
    result.data(), length);
  return result;
}

static bool valid_version(const std::wstring& value) {
  return value.size() <= 120 && !value.empty() && value.front() >= L'0' && value.front() <= L'9'
    && value.find_first_not_of(L"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz.+_-") == std::wstring::npos;
}

static std::wstring quote(const std::wstring& value) {
  std::wstring result = L"\"";
  size_t slashes = 0;
  for (wchar_t letter : value) {
    if (letter == L'\\') {
      ++slashes;
      continue;
    }
    result.append(letter == L'"' ? 2 * slashes + 1 : slashes, L'\\');
    result += letter;
    slashes = 0;
  }
  result.append(2 * slashes, L'\\');
  result += L'"';
  return result;
}

static int launch(const fs::path& file, const std::vector<std::wstring>& arguments) {
  std::wstring command = quote(file.native());
  for (const auto& argument : arguments) {
    command += L" ";
    command += quote(argument);
  }
  STARTUPINFOW startup{};
  startup.cb = sizeof(startup);
  PROCESS_INFORMATION process{};
  if (!CreateProcessW(file.c_str(), command.data(), nullptr, nullptr, FALSE, 0, nullptr, nullptr, &startup, &process)) {
    return 4;
  }
  CloseHandle(process.hThread);
  WaitForSingleObject(process.hProcess, INFINITE);
  DWORD code = 4;
  GetExitCodeProcess(process.hProcess, &code);
  CloseHandle(process.hProcess);
  return static_cast<int>(code);
}

static int finish_uninstall(const fs::path& root, DWORD launcher_pid) {
  const auto marker = root / L".pending-uninstall";
  if (launcher_pid == 0 || !fs::is_regular_file(fs::symlink_status(marker))
      || !fs::equivalent(fs::path(utf8_line(marker)), root)) return 8;
  HANDLE launcher = OpenProcess(SYNCHRONIZE, FALSE, launcher_pid);
  if (launcher != nullptr) {
    DWORD result = WaitForSingleObject(launcher, INFINITE);
    CloseHandle(launcher);
    if (result != WAIT_OBJECT_0) return 4;
  } else if (GetLastError() != ERROR_INVALID_PARAMETER) {
    return 4;
  }
  std::error_code failure;
  for (const auto& name : {L"versions", L"data", L"previous", L"current", L"pending.json",
       L"last-update.json", L"last-update-failed.json", L"update-keyrings", L"updates",
       L"install-state.json", L"HiCT.exe", L".installation.lock", L".windows-uninstall"}) {
    for (int attempt = 0; attempt < 100; ++attempt) {
      fs::remove_all(root / name, failure);
      if (!failure) break;
      Sleep(100);
    }
    if (failure) return 4;
  }
  fs::remove(marker, failure);
  if (failure) return 4;
  fs::remove(root, failure);
  return 0;
}

static void delete_temporary_helper() {
  std::wstring self(32768, L'\0');
  DWORD length = GetModuleFileNameW(nullptr, self.data(), static_cast<DWORD>(self.size()));
  if (length == 0 || length >= self.size()) return;
  self.resize(length);
  auto file = fs::path(self);
  if (file.filename().native().rfind(L"hict-uninstall-", 0) != 0 || file.extension() != L".exe") return;
  SetEnvironmentVariableW(L"HICT_REMOVE_STARTER", self.c_str());
  std::wstring system_path(MAX_PATH, L'\0');
  length = GetSystemDirectoryW(system_path.data(), static_cast<UINT>(system_path.size()));
  if (length == 0 || length >= system_path.size()) return;
  system_path.resize(length);
  auto cmd = fs::path(system_path) / L"cmd.exe";
  std::wstring command = quote(cmd.native()) + L" /d /v:off /c for /L %i in (1,1,8) do "
    L"@(del /f /q \"%HICT_REMOVE_STARTER%\" 2>nul & if not exist \"%HICT_REMOVE_STARTER%\" exit /b 0 & ping -n 2 127.0.0.1 >nul)";
  STARTUPINFOW startup{};
  startup.cb = sizeof(startup);
  PROCESS_INFORMATION process{};
  if (CreateProcessW(cmd.c_str(), command.data(), nullptr, nullptr, FALSE, CREATE_NO_WINDOW,
      nullptr, nullptr, &startup, &process)) {
    CloseHandle(process.hThread);
    CloseHandle(process.hProcess);
  }
}

int wmain(int argc, wchar_t** argv) {
  try {
    auto local = env(L"LOCALAPPDATA");
    if (local.empty()) return 4;
    auto root = fs::path(local) / L"Programs" / L"HiCT";
    if (argc == 3 && std::wstring(argv[1]) == L"--finish-uninstall") {
      int result = finish_uninstall(root, static_cast<DWORD>(std::stoul(argv[2])));
      delete_temporary_helper();
      return result;
    }
    auto version = utf8_line(root / L"current");
    auto executable = root / L"versions" / version / L"bin" / L"hict-cli.exe";
    if (!valid_version(version) || !fs::is_regular_file(executable)) {
      std::wcerr << L"HiCT is not installed. Run the downloaded file again.\n";
      return 8;
    }
    if (argc > 1 && std::wstring(argv[1]) == L"--dry-run") {
      std::wcout << executable.native() << L'\n';
      return 0;
    }
    if (env(L"DATA_DIR").empty()) {
      const auto data = utf8_line(root / L"data" / version);
      if (!data.empty()) {
        SetEnvironmentVariableW(L"DATA_DIR", data.c_str());
        SetEnvironmentVariableW(L"HICT_LAUNCHER_DEFAULT_DATA_DIR", L"1");
      }
    }
    auto roaming = env(L"APPDATA");
    if (!roaming.empty() && env(L"HICT_LAUNCHER_CONFIG").empty()) {
      auto config = fs::path(roaming) / L"HiCT" / L"launcher.properties";
      SetEnvironmentVariableW(L"HICT_LAUNCHER_CONFIG", config.c_str());
    }
    std::vector<std::wstring> arguments;
    if (argc == 2 && std::wstring(argv[1]) == L"--uninstall") {
      arguments = {L"launcher", L"--uninstall"};
    } else {
      for (int index = 1; index < argc; ++index) arguments.emplace_back(argv[index]);
    }
    const auto narrow_version = std::string(version.begin(), version.end());
    const auto pending = arguments.empty() || arguments.front() == L"launcher"
      ? hict_update::read(root, narrow_version) : std::nullopt;
    if (!pending || (arguments.size() > 1 && arguments[1] == L"--uninstall")) {
      return launch(executable, arguments);
    }
    const auto fallback = std::wstring(pending->previous.begin(), pending->previous.end());
    const auto fallback_launcher = root / L"versions" / fallback / L"bin" / L"hict-cli.exe";
    if (!fs::is_regular_file(fallback_launcher)) return launch(executable, arguments);
    SetEnvironmentVariableW(L"HICT_UPDATE_PENDING_VERSION", version.c_str());
    const auto started = std::chrono::steady_clock::now();
    const int result = launch(executable, arguments);
    SetEnvironmentVariableW(L"HICT_UPDATE_PENDING_VERSION", nullptr);
    if (!hict_update::rollback(root, *pending, result, started)) return result;
    if (env(L"HICT_LAUNCHER_DEFAULT_DATA_DIR") == L"1") {
      const auto data = utf8_line(root / L"data" / fallback);
      if (!data.empty()) SetEnvironmentVariableW(L"DATA_DIR", data.c_str());
    }
    return launch(fallback_launcher, arguments);
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 4;
  }
}
