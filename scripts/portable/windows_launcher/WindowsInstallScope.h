#pragma once

#include <windows.h>
#include <shlobj.h>

#include <cwchar>
#include <filesystem>
#include <iterator>
#include <stdexcept>
#include <string>
#include <vector>

namespace hict_install {
namespace fs = std::filesystem;

inline std::wstring knownFolder(REFKNOWNFOLDERID id) {
  PWSTR path = nullptr;
  if (FAILED(SHGetKnownFolderPath(id, KF_FLAG_DONT_VERIFY, nullptr, &path))) return {};
  std::wstring result(path);
  CoTaskMemFree(path);
  return result;
}

inline fs::path programRoot() {
  auto programFiles = knownFolder(FOLDERID_ProgramFiles);
  return programFiles.empty() ? fs::path() : fs::path(programFiles) / L"HiCT";
}

inline bool elevated() {
  HANDLE token = nullptr;
  if (!OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &token)) return false;
  TOKEN_ELEVATION access{};
  DWORD bytes = 0;
  const bool result = GetTokenInformation(token, TokenElevation, &access, sizeof(access), &bytes)
    && access.TokenIsElevated;
  CloseHandle(token);
  return result;
}

inline void requireProtectedPath(const fs::path &path) {
  for (auto part = path; !part.empty(); part = part.parent_path()) {
    const auto attrs = GetFileAttributesW(part.c_str());
    if (attrs != INVALID_FILE_ATTRIBUTES && (attrs & FILE_ATTRIBUTE_REPARSE_POINT)) {
      throw std::runtime_error("A folder used by the system-wide HiCT installer is a reparse point.");
    }
    if (part == part.root_path()) break;
  }
}

inline void restrictExtractorEnvironment(const fs::path &work) {
  std::wstring system(MAX_PATH, L'\0');
  const UINT length = GetSystemDirectoryW(system.data(), static_cast<UINT>(system.size()));
  if (length == 0 || length >= system.size()) throw std::runtime_error("Windows system folders are unavailable.");
  system.resize(length);
  SetEnvironmentVariableW(L"PATH", system.c_str());
  SetEnvironmentVariableW(L"TEMP", work.c_str());
  SetEnvironmentVariableW(L"TMP", work.c_str());
}

inline std::wstring quote(const std::wstring &argument) {
  std::wstring result = L"\"";
  size_t slashes = 0;
  for (wchar_t c : argument) {
    if (c == L'\\') { ++slashes; continue; }
    result.append(c == L'\"' ? 2 * slashes + 1 : slashes, L'\\');
    slashes = 0;
    result.push_back(c);
  }
  result.append(2 * slashes, L'\\');
  result.push_back(L'\"');
  return result;
}

class WorkDirectory {
 public:
  explicit WorkDirectory(const fs::path &parent) {
    requireProtectedPath(parent);
    GUID id{};
    WCHAR name[64]{};
    if (FAILED(CoCreateGuid(&id)) || StringFromGUID2(id, name, static_cast<int>(std::size(name))) == 0) {
      throw std::runtime_error("Could not name the Windows setup folder.");
    }
    path = parent / (std::wstring(L".hict-setup-") + name);
    if (!CreateDirectoryW(path.c_str(), nullptr)) throw std::runtime_error("Could not create the Windows setup folder.");
  }
  WorkDirectory(const WorkDirectory &) = delete;
  WorkDirectory &operator=(const WorkDirectory &) = delete;
  ~WorkDirectory() {
    std::error_code ignored;
    fs::remove_all(path, ignored);
  }
  fs::path path;
};

inline int runJava(const fs::path &payload, const fs::path &work, const std::vector<std::wstring> &args) {
  requireProtectedPath(payload);
  auto java = payload / L"runtime" / L"bin" / L"java.exe";
  auto jar = payload / L"lib" / L"hict.jar";
  requireProtectedPath(java);
  requireProtectedPath(jar);
  if (!fs::is_regular_file(java) || !fs::is_regular_file(jar)) throw std::runtime_error("The HiCT setup runtime is unavailable.");
  std::wstring system(MAX_PATH, L'\0');
  const UINT length = GetSystemWindowsDirectoryW(system.data(), static_cast<UINT>(system.size()));
  if (length == 0 || length >= system.size()) throw std::runtime_error("Windows system folders are unavailable.");
  system.resize(length);
  const auto system32 = fs::path(system) / L"System32";
  std::vector<std::wstring> variables{
    L"ComSpec=" + (system32 / L"cmd.exe").native(),
    L"HICT_APP_HOME=" + payload.native(),
    L"PATH=" + system32.native() + L";" + (system32 / L"WindowsPowerShell" / L"v1.0").native(),
    L"SystemRoot=" + system,
    L"TEMP=" + work.native(),
    L"TMP=" + work.native(),
    L"WINDIR=" + system
  };
  std::wstring environment;
  for (const auto &value : variables) {
    environment.append(value);
    environment.push_back(L'\0');
  }
  environment.push_back(L'\0');
  std::wstring command = quote(java.native()) + L" -jar " + quote(jar.native()) + L" system-install";
  for (const auto &argument : args) command += L" " + quote(argument);
  STARTUPINFOW startup{};
  startup.cb = sizeof(startup);
  PROCESS_INFORMATION child{};
  if (!CreateProcessW(java.c_str(), command.data(), nullptr, nullptr, FALSE,
      CREATE_NO_WINDOW | CREATE_UNICODE_ENVIRONMENT, environment.data(), work.c_str(), &startup, &child)) {
    throw std::runtime_error("Could not start the Windows installation helper.");
  }
  CloseHandle(child.hThread);
  WaitForSingleObject(child.hProcess, INFINITE);
  DWORD result = 4;
  GetExitCodeProcess(child.hProcess, &result);
  CloseHandle(child.hProcess);
  return static_cast<int>(result);
}
}
