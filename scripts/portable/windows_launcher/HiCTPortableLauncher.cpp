/*
 * HiCT portable Windows single-file launcher.
 *
 * This program is intentionally small and uses only Win32 APIs plus the C++
 * standard library. It is built with the static MSVC runtime (/MT) by the
 * release packaging script so users do not need a Visual C++ Redistributable.
 *
 * File layout:
 *   launcher.exe || 7zr.exe || payload.7z || manifest.json || u64(manifestSize) || magic
 * Authenticode may append a PE certificate table after the aligned footer.
 *
 * The launcher prefers a per-user cache and can also use a cache next to the
 * EXE or under the OS temp directory.
 * Subsequent launches skip extraction when the marker matches.
 */

#ifndef UNICODE
#define UNICODE
#endif
#ifndef _UNICODE
#define _UNICODE
#endif

#include <windows.h>
#include <commctrl.h>
#include <shellapi.h>
#include <shlobj.h>

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <cwchar>
#include <cctype>
#include <future>
#include <iostream>
#include <memory>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "LauncherConsole.h"
#include "LauncherIdentity.h"
#include "WindowsInstallScope.h"

namespace {

constexpr const char *kFooterMagic = "HICT-PORTABLE-LAUNCHER-V1";
constexpr std::size_t kBufferSize = 1024 * 1024;

class ExtractionProgress {
public:
  explicit ExtractionProgress(bool visible) {
    if (!visible) return;
    std::promise<DWORD> ready;
    auto started = ready.get_future();
    worker = std::thread([signal = std::move(ready)]() mutable {
      constexpr DWORD style = WS_POPUP | WS_CAPTION;
      constexpr DWORD extended = WS_EX_DLGMODALFRAME;
      RECT place{0, 0, 330, 78};
      AdjustWindowRectEx(&place, style, FALSE, extended);
      const int width = place.right - place.left;
      const int height = place.bottom - place.top;
      POINT cursor{};
      GetCursorPos(&cursor);
      MONITORINFO monitor{sizeof(MONITORINFO)};
      GetMonitorInfoW(MonitorFromPoint(cursor, MONITOR_DEFAULTTOPRIMARY), &monitor);
      const auto &area = monitor.rcWork;
      const HINSTANCE module = GetModuleHandleW(nullptr);
      const HWND window = CreateWindowExW(extended, L"STATIC", L"HiCT", style,
          area.left + (area.right - area.left - width) / 2,
          area.top + (area.bottom - area.top - height) / 2, width, height, nullptr, nullptr, module, nullptr);
      if (window != nullptr) {
        const HWND label = CreateWindowExW(0, L"STATIC", L"Preparing HiCT portable files\u2026", WS_CHILD | WS_VISIBLE,
                                          18, 16, 294, 20, window, nullptr, module, nullptr);
        SendMessageW(label, WM_SETFONT, reinterpret_cast<WPARAM>(GetStockObject(DEFAULT_GUI_FONT)), TRUE);
        const INITCOMMONCONTROLSEX common{sizeof(INITCOMMONCONTROLSEX), ICC_PROGRESS_CLASS};
        InitCommonControlsEx(&common);
        const HWND bar = CreateWindowExW(0, PROGRESS_CLASSW, nullptr, WS_CHILD | WS_VISIBLE | PBS_MARQUEE,
                                        18, 46, 294, 12, window, nullptr, module, nullptr);
        SendMessageW(bar, PBM_SETMARQUEE, TRUE, 40);
        ShowWindow(window, SW_SHOWNOACTIVATE);
        UpdateWindow(window);
      }
      MSG message{};
      PeekMessageW(&message, nullptr, WM_USER, WM_USER, PM_NOREMOVE);
      signal.set_value(GetCurrentThreadId());
      while (GetMessageW(&message, nullptr, 0, 0) > 0) {
        TranslateMessage(&message);
        DispatchMessageW(&message);
      }
      if (window != nullptr) DestroyWindow(window);
    });
    threadId = started.get();
  }

  ~ExtractionProgress() {
    if (!worker.joinable()) return;
    PostThreadMessageW(threadId, WM_QUIT, 0, 0);
    worker.join();
  }

private:
  std::thread worker;
  DWORD threadId = 0;
};

struct Manifest {
  std::string appDirName;
  std::string payloadSha256;
  std::string extractorSha256;
  std::uint64_t extractorOffset = 0;
  std::uint64_t extractorSize = 0;
  std::uint64_t payloadOffset = 0;
  std::uint64_t payloadSize = 0;
};

std::wstring utf8ToWide(const std::string &value) {
  if (value.empty()) {
    return L"";
  }
  const int required = MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, value.data(), static_cast<int>(value.size()), nullptr, 0);
  if (required <= 0) {
    throw std::runtime_error("Failed to decode UTF-8 manifest string.");
  }
  std::wstring result(static_cast<std::size_t>(required), L'\0');
  MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, value.data(), static_cast<int>(value.size()), result.data(), required);
  return result;
}

std::string wideToUtf8(const std::wstring &value) {
  if (value.empty()) {
    return "";
  }
  const int required = WideCharToMultiByte(CP_UTF8, 0, value.data(), static_cast<int>(value.size()), nullptr, 0, nullptr, nullptr);
  if (required <= 0) {
    throw std::runtime_error("Failed to encode path as UTF-8.");
  }
  std::string result(static_cast<std::size_t>(required), '\0');
  WideCharToMultiByte(CP_UTF8, 0, value.data(), static_cast<int>(value.size()), result.data(), required, nullptr, nullptr);
  return result;
}

std::wstring getSelfPath() {
  std::wstring buffer(MAX_PATH, L'\0');
  for (;;) {
    const DWORD copied = GetModuleFileNameW(nullptr, buffer.data(), static_cast<DWORD>(buffer.size()));
    if (copied == 0) {
      throw std::runtime_error("GetModuleFileNameW failed.");
    }
    if (copied < buffer.size() - 1) {
      buffer.resize(copied);
      return buffer;
    }
    buffer.resize(buffer.size() * 2);
  }
}

std::wstring dirnameOf(const std::wstring &path) {
  const auto pos = path.find_last_of(L"\\/");
  if (pos == std::wstring::npos) {
    return L".";
  }
  if (pos == 0) {
    return path.substr(0, 1);
  }
  return path.substr(0, pos);
}

std::wstring joinPath(const std::wstring &left, const std::wstring &right) {
  if (left.empty()) {
    return right;
  }
  if (right.empty()) {
    return left;
  }
  if (left.back() == L'\\' || left.back() == L'/') {
    return left + right;
  }
  return left + L"\\" + right;
}

std::wstring quoteArg(const std::wstring &arg) {
  std::wstring result = L"\"";
  std::size_t backslashes = 0;
  for (const wchar_t ch : arg) {
    if (ch == L'\\') {
      backslashes++;
      continue;
    }
    if (ch == L'"') {
      result.append(backslashes * 2 + 1, L'\\');
      result.push_back(ch);
      backslashes = 0;
      continue;
    }
    result.append(backslashes, L'\\');
    backslashes = 0;
    result.push_back(ch);
  }
  result.append(backslashes * 2, L'\\');
  result.push_back(L'"');
  return result;
}

bool fileExists(const std::wstring &path) {
  const DWORD attr = GetFileAttributesW(path.c_str());
  return attr != INVALID_FILE_ATTRIBUTES && (attr & FILE_ATTRIBUTE_DIRECTORY) == 0;
}

bool directoryExists(const std::wstring &path) {
  const DWORD attr = GetFileAttributesW(path.c_str());
  return attr != INVALID_FILE_ATTRIBUTES && (attr & FILE_ATTRIBUTE_DIRECTORY) != 0;
}

void createDirectories(const std::wstring &path) {
  if (path.empty() || directoryExists(path)) {
    return;
  }
  std::wstring normalized = path;
  for (wchar_t &ch : normalized) {
    if (ch == L'/') {
      ch = L'\\';
    }
  }

  std::size_t start = 0;
  if (normalized.size() >= 2 && normalized[1] == L':') {
    start = 3;
  } else if (normalized.rfind(L"\\\\", 0) == 0) {
    const auto first = normalized.find(L'\\', 2);
    const auto second = first == std::wstring::npos ? std::wstring::npos : normalized.find(L'\\', first + 1);
    start = second == std::wstring::npos ? normalized.size() : second + 1;
  }

  for (std::size_t pos = start; pos <= normalized.size(); ++pos) {
    if (pos != normalized.size() && normalized[pos] != L'\\') {
      continue;
    }
    const std::wstring part = normalized.substr(0, pos);
    if (part.empty() || directoryExists(part)) {
      continue;
    }
    if (!CreateDirectoryW(part.c_str(), nullptr) && GetLastError() != ERROR_ALREADY_EXISTS) {
      std::wcerr << L"Failed to create directory: " << part << L"\n";
      throw std::runtime_error("CreateDirectoryW failed.");
    }
  }
}

void removeTreeIfExists(const std::wstring &path) {
  if (!directoryExists(path)) {
    return;
  }
  std::wstring doubleNull = path;
  doubleNull.push_back(L'\0');
  doubleNull.push_back(L'\0');
  SHFILEOPSTRUCTW operation{};
  operation.wFunc = FO_DELETE;
  operation.pFrom = doubleNull.c_str();
  operation.fFlags = FOF_NOCONFIRMATION | FOF_NOERRORUI | FOF_SILENT;
  SHFileOperationW(&operation);
}

std::wstring getWritableCacheRoot(const std::wstring &selfPath) {
  return joinPath(dirnameOf(selfPath), L"HiCT.portable\\payloads");
}

std::wstring getTempDirectory() {
  const DWORD required = GetTempPathW(0, nullptr);
  if (required == 0) {
    return L".";
  }
  std::wstring buffer(required + 1, L'\0');
  const DWORD copied = GetTempPathW(static_cast<DWORD>(buffer.size()), buffer.data());
  if (copied == 0) {
    return L".";
  }
  buffer.resize(std::wcslen(buffer.c_str()));
  return buffer;
}

std::wstring getFallbackCacheRoot() {
  return joinPath(getTempDirectory(), L"HiCT.portable\\payloads");
}

std::wstring getLocalHiCTDirectory() {
  wchar_t localAppData[MAX_PATH]{};
  if (FAILED(SHGetFolderPathW(nullptr, CSIDL_LOCAL_APPDATA | CSIDL_FLAG_DONT_VERIFY,
                            nullptr, SHGFP_TYPE_CURRENT, localAppData))) {
    return L"";
  }
  return joinPath(localAppData, L"HiCT");
}

std::wstring chooseWorkingFolder(const wchar_t *message) {
  BROWSEINFOW info{};
  info.lpszTitle = message;
  info.ulFlags = BIF_RETURNONLYFSDIRS;
  const auto item = SHBrowseForFolderW(&info);
  if (item == nullptr) return L"";
  wchar_t path[MAX_PATH]{};
  const bool found = SHGetPathFromIDListW(item, path);
  CoTaskMemFree(item);
  return found ? path : L"";
}

bool environmentVariableIsDefined(const wchar_t *name) {
  return GetEnvironmentVariableW(name, nullptr, 0) > 0;
}

void defaultEnvironment(const wchar_t *name, const std::wstring &value) {
  if (!environmentVariableIsDefined(name)) {
    SetEnvironmentVariableW(name, value.c_str());
  }
}

std::string shortPayloadCacheKey(const Manifest &manifest) {
  std::string key;
  key.reserve(18);
  key += "p2-";
  for (const char ch : manifest.payloadSha256) {
    const bool hex = (ch >= '0' && ch <= '9') ||
        (ch >= 'a' && ch <= 'f') ||
        (ch >= 'A' && ch <= 'F');
    if (hex) {
      key.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(ch))));
    }
    if (key.size() >= 18) {
      break;
    }
  }
  if (key.size() <= 3) {
    key += "unknown";
  }
  return key;
}

void printStartupHeader() {
  std::wcout
      << L"HiCT portable launcher\n"
      << L"Authors: Aleksandr Serdiukov, Anton Zamyatin, Aleksandr Sinitsyn, Vitalii Dravgelis,\n"
      << L"         Zakhar Lobanov, Nikita Zheleznov, Pavel Avdeyev, Nikolay Cherkasov,\n"
      << L"         and Computer Technologies Laboratory ITMO University team.\n"
      << L"License: MIT. Third-party notices are included in licenses/, runtime/legal, and toolchains/.\n\n";
}

std::uint64_t fileSize(FILE *file) {
  if (_fseeki64(file, 0, SEEK_END) != 0) {
    throw std::runtime_error("Failed to seek to executable end.");
  }
  const auto size = _ftelli64(file);
  if (size < 0) {
    throw std::runtime_error("Failed to determine executable size.");
  }
  return static_cast<std::uint64_t>(size);
}

std::string readSegment(FILE *file, std::uint64_t offset, std::uint64_t size) {
  if (size > static_cast<std::uint64_t>(64 * 1024 * 1024)) {
    throw std::runtime_error("Refusing to read unexpectedly large metadata segment.");
  }
  if (_fseeki64(file, static_cast<__int64>(offset), SEEK_SET) != 0) {
    throw std::runtime_error("Failed to seek to metadata segment.");
  }
  std::string data(static_cast<std::size_t>(size), '\0');
  if (size > 0 && std::fread(data.data(), 1, static_cast<std::size_t>(size), file) != size) {
    throw std::runtime_error("Failed to read metadata segment.");
  }
  return data;
}

std::uint64_t readLe64(const unsigned char *bytes) {
  std::uint64_t value = 0;
  for (int i = 7; i >= 0; --i) {
    value = (value << 8) | bytes[i];
  }
  return value;
}

std::string parseJsonString(const std::string &json, const std::string &key) {
  const std::string needle = "\"" + key + "\"";
  const auto keyPos = json.find(needle);
  if (keyPos == std::string::npos) {
    throw std::runtime_error("Missing manifest key: " + key);
  }
  const auto colon = json.find(':', keyPos + needle.size());
  const auto firstQuote = json.find('"', colon + 1);
  if (colon == std::string::npos || firstQuote == std::string::npos) {
    throw std::runtime_error("Malformed manifest string key: " + key);
  }
  std::string result;
  bool escaped = false;
  for (std::size_t i = firstQuote + 1; i < json.size(); ++i) {
    const char ch = json[i];
    if (escaped) {
      result.push_back(ch);
      escaped = false;
      continue;
    }
    if (ch == '\\') {
      escaped = true;
      continue;
    }
    if (ch == '"') {
      return result;
    }
    result.push_back(ch);
  }
  throw std::runtime_error("Unterminated manifest string key: " + key);
}

std::uint64_t parseJsonUInt64(const std::string &json, const std::string &key) {
  const std::string needle = "\"" + key + "\"";
  const auto keyPos = json.find(needle);
  if (keyPos == std::string::npos) {
    throw std::runtime_error("Missing manifest key: " + key);
  }
  const auto colon = json.find(':', keyPos + needle.size());
  if (colon == std::string::npos) {
    throw std::runtime_error("Malformed manifest numeric key: " + key);
  }
  auto pos = colon + 1;
  while (pos < json.size() && (json[pos] == ' ' || json[pos] == '\n' || json[pos] == '\r' || json[pos] == '\t')) {
    pos++;
  }
  std::uint64_t value = 0;
  bool foundDigit = false;
  while (pos < json.size() && json[pos] >= '0' && json[pos] <= '9') {
    foundDigit = true;
    value = value * 10 + static_cast<std::uint64_t>(json[pos] - '0');
    pos++;
  }
  if (!foundDigit) {
    throw std::runtime_error("Malformed manifest numeric key: " + key);
  }
  return value;
}

std::uint64_t footerEnd(FILE *file, std::uint64_t totalSize) {
  IMAGE_DOS_HEADER dos{};
  const auto dosBytes = readSegment(file, 0, sizeof(dos));
  std::memcpy(&dos, dosBytes.data(), sizeof(dos));
  if (dos.e_magic != IMAGE_DOS_SIGNATURE || dos.e_lfanew < 0
      || static_cast<std::uint64_t>(dos.e_lfanew) + sizeof(IMAGE_NT_HEADERS64) > totalSize) {
    throw std::runtime_error("Invalid portable launcher PE header.");
  }
  IMAGE_NT_HEADERS64 pe{};
  const auto peBytes = readSegment(file, dos.e_lfanew, sizeof(pe));
  std::memcpy(&pe, peBytes.data(), sizeof(pe));
  if (pe.Signature != IMAGE_NT_SIGNATURE || pe.OptionalHeader.Magic != IMAGE_NT_OPTIONAL_HDR64_MAGIC
      || pe.FileHeader.SizeOfOptionalHeader != sizeof(pe.OptionalHeader)
      || pe.OptionalHeader.NumberOfRvaAndSizes <= IMAGE_DIRECTORY_ENTRY_SECURITY) {
    throw std::runtime_error("Invalid portable launcher PE optional header.");
  }
  const auto certificate = pe.OptionalHeader.DataDirectory[IMAGE_DIRECTORY_ENTRY_SECURITY];
  const std::uint64_t offset = certificate.VirtualAddress; // This is a file offset, not an RVA.
  if (offset == 0 && certificate.Size == 0) return totalSize;
  if (offset < static_cast<std::uint64_t>(dos.e_lfanew) + sizeof(pe) || offset % 8 != 0
      || offset > totalSize || certificate.Size < 8 || certificate.Size != totalSize - offset) {
    throw std::runtime_error("Invalid portable launcher PE certificate table.");
  }
  return offset;
}

Manifest readManifest(const std::wstring &selfPath) {
  FILE *file = nullptr;
  if (_wfopen_s(&file, selfPath.c_str(), L"rb") != 0 || file == nullptr) {
    throw std::runtime_error("Failed to open launcher executable.");
  }

  try {
    const auto totalSize = footerEnd(file, fileSize(file));
    const std::size_t magicSize = std::strlen(kFooterMagic);
    if (totalSize < magicSize + 8) {
      throw std::runtime_error("Launcher metadata footer is missing.");
    }

    if (_fseeki64(file, static_cast<__int64>(totalSize - magicSize - 8), SEEK_SET) != 0) {
      throw std::runtime_error("Failed to seek to launcher footer.");
    }
    unsigned char lengthBytes[8]{};
    if (std::fread(lengthBytes, 1, sizeof(lengthBytes), file) != sizeof(lengthBytes)) {
      throw std::runtime_error("Failed to read launcher manifest length.");
    }
    std::string magic(magicSize, '\0');
    if (std::fread(magic.data(), 1, magicSize, file) != magicSize || magic != kFooterMagic) {
      throw std::runtime_error("Launcher metadata magic does not match.");
    }

    const auto manifestSize = readLe64(lengthBytes);
    if (manifestSize > totalSize - magicSize - 8) {
      throw std::runtime_error("Launcher manifest size is invalid.");
    }
    const auto manifestOffset = totalSize - magicSize - 8 - manifestSize;
    const auto manifestText = readSegment(file, manifestOffset, manifestSize);

    Manifest manifest;
    manifest.appDirName = parseJsonString(manifestText, "appDirName");
    manifest.payloadSha256 = parseJsonString(manifestText, "payloadSha256");
    manifest.extractorSha256 = parseJsonString(manifestText, "extractorSha256");
    manifest.extractorOffset = parseJsonUInt64(manifestText, "extractorOffset");
    manifest.extractorSize = parseJsonUInt64(manifestText, "extractorSize");
    manifest.payloadOffset = parseJsonUInt64(manifestText, "payloadOffset");
    manifest.payloadSize = parseJsonUInt64(manifestText, "payloadSize");

    if (manifest.extractorOffset > manifestOffset ||
        manifest.extractorSize > manifestOffset - manifest.extractorOffset ||
        manifest.payloadOffset > manifestOffset ||
        manifest.payloadSize > manifestOffset - manifest.payloadOffset) {
      throw std::runtime_error("Launcher embedded payload offsets are invalid.");
    }
    std::fclose(file);
    return manifest;
  } catch (...) {
    std::fclose(file);
    throw;
  }
}

void copySegmentToFile(const std::wstring &selfPath,
                       std::uint64_t offset,
                       std::uint64_t size,
                       const std::wstring &targetPath) {
  createDirectories(dirnameOf(targetPath));

  FILE *source = nullptr;
  if (_wfopen_s(&source, selfPath.c_str(), L"rb") != 0 || source == nullptr) {
    throw std::runtime_error("Failed to open launcher for embedded payload extraction.");
  }
  FILE *target = nullptr;
  if (_wfopen_s(&target, targetPath.c_str(), L"wb") != 0 || target == nullptr) {
    std::fclose(source);
    throw std::runtime_error("Failed to create embedded payload target file.");
  }

  std::vector<char> buffer(kBufferSize);
  try {
    if (_fseeki64(source, static_cast<__int64>(offset), SEEK_SET) != 0) {
      throw std::runtime_error("Failed to seek to embedded payload.");
    }
    std::uint64_t remaining = size;
    while (remaining > 0) {
      const auto chunk = static_cast<std::size_t>(remaining < buffer.size() ? remaining : buffer.size());
      const auto read = std::fread(buffer.data(), 1, chunk, source);
      if (read != chunk) {
        throw std::runtime_error("Failed to read embedded payload chunk.");
      }
      if (std::fwrite(buffer.data(), 1, chunk, target) != chunk) {
        throw std::runtime_error("Failed to write embedded payload chunk.");
      }
      remaining -= chunk;
    }
    std::fclose(source);
    std::fclose(target);
  } catch (...) {
    std::fclose(source);
    std::fclose(target);
    throw;
  }
}

std::string readSmallTextFile(const std::wstring &path) {
  FILE *file = nullptr;
  if (_wfopen_s(&file, path.c_str(), L"rb") != 0 || file == nullptr) {
    return "";
  }
  char buffer[256]{};
  const auto bytes = std::fread(buffer, 1, sizeof(buffer) - 1, file);
  std::fclose(file);
  return std::string(buffer, bytes);
}

void writeSmallTextFile(const std::wstring &path, const std::string &text) {
  FILE *file = nullptr;
  if (_wfopen_s(&file, path.c_str(), L"wb") != 0 || file == nullptr) {
    throw std::runtime_error("Failed to write cache marker.");
  }
  const auto written = std::fwrite(text.data(), 1, text.size(), file);
  const auto closed = std::fclose(file);
  if (written != text.size() || closed != 0) {
    throw std::runtime_error("Failed to finish writing the cache marker.");
  }
}

int runProcess(const std::wstring &commandLine, const std::wstring &workingDirectory, bool quiet = false) {
  std::vector<wchar_t> mutableCommand(commandLine.begin(), commandLine.end());
  mutableCommand.push_back(L'\0');

  STARTUPINFOW startup{};
  startup.cb = sizeof(startup);
  const hict_windows::ChildStreams streams(startup, quiet);
  PROCESS_INFORMATION process{};
  const BOOL ok = CreateProcessW(
      nullptr,
      mutableCommand.data(),
      nullptr,
      nullptr,
      TRUE,
      quiet || !hict_windows::hasConsole() ? CREATE_NO_WINDOW : 0,
      nullptr,
      workingDirectory.empty() ? nullptr : workingDirectory.c_str(),
      &startup,
      &process);
  const auto error = ok ? ERROR_SUCCESS : GetLastError();
  if (!ok) {
    std::wcerr << L"Failed to start process (Windows error " << error << L"): " << commandLine << L"\n";
    return 1;
  }
  WaitForSingleObject(process.hProcess, INFINITE);
  DWORD exitCode = 1;
  GetExitCodeProcess(process.hProcess, &exitCode);
  CloseHandle(process.hThread);
  CloseHandle(process.hProcess);
  return static_cast<int>(exitCode);
}

bool canLaunchBundledJava(const std::wstring &cache, const Manifest &manifest) {
  const auto appHome = joinPath(cache, utf8ToWide(manifest.appDirName));
  const auto java = joinPath(appHome, L"runtime\\bin\\java.exe");
  const auto status = runProcess(quoteArg(java) + L" -version", appHome, true);
  if (status == 0) return true;
  std::wcerr << L"The bundled Java executable could not run from " << appHome
             << L" (exit " << status << L"). Trying another cache.\n";
  return false;
}

int extractPayload(const std::wstring &selfPath,
                   const Manifest &manifest,
                   const std::wstring &targetRoot,
                   bool launchAfterExtract);

int tryExtractPayload(const std::wstring &selfPath,
                      const Manifest &manifest,
                      const std::wstring &targetRoot,
                      bool launchAfterExtract) {
  try {
    return extractPayload(selfPath, manifest, targetRoot, launchAfterExtract);
  } catch (const std::exception &e) {
    std::cerr << "Failed to prepare HiCT payload cache: " << e.what() << "\n";
    return 1;
  }
}

class CacheLock {
  HANDLE handle_;

public:
  explicit CacheLock(const std::wstring &path) : handle_(INVALID_HANDLE_VALUE) {
    // The extractor inherits this handle. A killed launcher cannot release the
    // cache to another process while its extractor is still writing.
    SECURITY_ATTRIBUTES inherited{sizeof(SECURITY_ATTRIBUTES), nullptr, TRUE};
    const auto deadline = GetTickCount64() + 300'000;
    do {
      handle_ = CreateFileW(path.c_str(), GENERIC_WRITE, 0, &inherited, OPEN_ALWAYS,
                            FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
      if (handle_ != INVALID_HANDLE_VALUE) return;
      const auto error = GetLastError();
      if (error != ERROR_SHARING_VIOLATION) {
        throw std::runtime_error("Cannot lock payload cache (Windows error " + std::to_string(error) + ").");
      }
      Sleep(100);
    } while (GetTickCount64() < deadline);
    throw std::runtime_error("Timed out waiting for another HiCT launch to finish extracting.");
  }

  ~CacheLock() { CloseHandle(handle_); }
  CacheLock(const CacheLock &) = delete;
  CacheLock &operator=(const CacheLock &) = delete;
};

std::wstring getEnvironmentVariableValue(const wchar_t *name) {
  const DWORD size = GetEnvironmentVariableW(name, nullptr, 0);
  if (size == 0) {
    return L"";
  }
  std::wstring value(size, L'\0');
  GetEnvironmentVariableW(name, value.data(), size);
  value.resize(std::wcslen(value.c_str()));
  return value;
}

bool canWritePrivateFile(const std::wstring &directory) {
  if (directory.empty()) {
    return false;
  }
  try {
    createDirectories(directory);
    const auto probePath = joinPath(directory, L".hict-write-test-" + std::to_wstring(GetCurrentProcessId()));
    const HANDLE probe = CreateFileW(probePath.c_str(), GENERIC_WRITE | DELETE, 0, nullptr,
                                    CREATE_NEW, FILE_ATTRIBUTE_TEMPORARY | FILE_FLAG_DELETE_ON_CLOSE, nullptr);
    if (probe == INVALID_HANDLE_VALUE) {
      const auto error = GetLastError();
      std::wcerr << L"Cannot create a runtime file in " << directory << L" (Windows error " << error << L").\n";
      return false;
    }
    DWORD written = 0;
    const bool usable = WriteFile(probe, "1", 1, &written, nullptr) && written == 1;
    CloseHandle(probe);
    return usable;
  } catch (...) {
    return false;
  }
}

std::vector<std::wstring> runtimeTempCandidates(const std::wstring &dataDir, const std::wstring &appHome) {
  const auto localHiCTDir = getLocalHiCTDirectory();
  const auto configuredTempDir = getEnvironmentVariableValue(L"HICT_TEMP_DIR");
  return {
      configuredTempDir,
      localHiCTDir.empty() ? L"" : joinPath(localHiCTDir, L"runtime"),
      joinPath(getTempDirectory(), L"HiCT\\runtime"),
      joinPath(dataDir, L"tmp"),
      joinPath(appHome, L"tmp")};
}

std::wstring javaRuntimeTempOptions(const std::wstring &tempDir) {
  return L" " + quoteArg(L"-Djava.io.tmpdir=" + tempDir)
       + L" " + quoteArg(L"-Dvertx.cacheDirBase=" + joinPath(tempDir, L"vertx-cache"));
}

bool isAsciiPath(const std::wstring &path) {
  return !path.empty() && std::all_of(path.begin(), path.end(), [](wchar_t unit) { return unit <= 0x7f; });
}

std::wstring shortPath(const std::wstring &path) {
  if (!directoryExists(path)) return {};
  const DWORD size = GetShortPathNameW(path.c_str(), nullptr, 0);
  if (!size) return {};
  std::wstring shortName(size, L'\0');
  const DWORD length = GetShortPathNameW(path.c_str(), shortName.data(), size);
  if (!length || length >= size) return {};
  shortName.resize(length);
  return shortName;
}

bool prepareRuntimeTempDir(const std::wstring &candidate, const std::wstring &appHome,
                           const std::wstring &javaCommand, const std::wstring &jar,
                           const std::wstring &configuredOptions, bool requireNative) {
  if (!isAsciiPath(candidate) || !canWritePrivateFile(candidate)) return false;
  SetEnvironmentVariableW(L"HICT_TEMP_DIR", candidate.c_str());
  SetEnvironmentVariableW(L"TMP", candidate.c_str());
  SetEnvironmentVariableW(L"TEMP", candidate.c_str());
  if (!requireNative) return true;

  const auto probe = javaCommand + L" " + configuredOptions + javaRuntimeTempOptions(candidate)
                   + L" -jar " + quoteArg(jar)
                   + L" check-toolchains --require-hdf5-native --quiet";
  if (runProcess(probe, appHome, true) == 0) return true;
  std::wcerr << L"The native HDF5 check failed with working folder " << candidate
             << L". Trying another folder.\n";
  return false;
}

std::wstring selectRuntimeTempDir(const std::wstring &requested, const std::wstring &appHome,
                                  const std::wstring &javaCommand, const std::wstring &jar,
                                  const std::wstring &configuredOptions, bool requireNative) {
  if (requested.empty()) return {};
  std::vector<std::wstring> candidates;
  if (isAsciiPath(requested)) {
    candidates.push_back(requested);
  } else {
    candidates.push_back(shortPath(requested));
    const auto programData = getEnvironmentVariableValue(L"ProgramData");
    const auto systemDrive = getEnvironmentVariableValue(L"SystemDrive");
    if (!programData.empty()) candidates.push_back(joinPath(programData, L"HiCT\\tmp"));
    if (!systemDrive.empty()) candidates.push_back(joinPath(systemDrive, L"HiCT-tmp"));
  }
  for (const auto &candidate : candidates) {
    if (prepareRuntimeTempDir(candidate, appHome, javaCommand, jar, configuredOptions, requireNative)) {
      if (candidate != requested) {
        std::wcout << L"Contains non-ASCII characters. HiCT uses " << candidate
                   << L" for Java temporary files instead.\n";
      }
      return candidate;
    }
  }
  return {};
}

bool needsNativePreflight(const std::vector<std::wstring> &args) {
  if (std::find(args.begin(), args.end(), L"--help") != args.end()
      || std::find(args.begin(), args.end(), L"-h") != args.end()) return false;
  return args.empty() || args.front() == L"start-server" || args.front() == L"start-api-server"
    || args.front() == L"launcher" || args.front() == L"convert";
}

std::wstring getDataDirectory(const std::wstring &selfPath) {
  DWORD existingSize = GetEnvironmentVariableW(L"DATA_DIR", nullptr, 0);
  if (existingSize > 0) {
    std::wstring existing(existingSize, L'\0');
    GetEnvironmentVariableW(L"DATA_DIR", existing.data(), existingSize);
    existing.resize(std::wcslen(existing.c_str()));
    return existing;
  }
  const auto selfDir = dirnameOf(selfPath);
  SetEnvironmentVariableW(L"HICT_LAUNCHER_DEFAULT_DATA_DIR", L"1");
  SetEnvironmentVariableW(L"DATA_DIR", selfDir.c_str());
  return selfDir;
}

std::vector<std::wstring> readArguments() {
  int argc = 0;
  const std::unique_ptr<LPWSTR, decltype(&LocalFree)> argv(
      CommandLineToArgvW(GetCommandLineW(), &argc), &LocalFree);
  if (argv == nullptr) {
    throw std::runtime_error("Cannot read the Windows command line.");
  }
  return {argv.get() + 1, argv.get() + argc};
}

std::wstring javaJarWithArguments(const std::wstring &jar, const std::vector<std::wstring> &args) {
  if (args.empty()) return L" -jar " + quoteArg(jar);
  // Java 21 narrows its Windows command line to the ANSI code page. Its
  // Windows environment remains UTF-16. Each argument consumes one length
  // code unit (length + 1, so there are no NULs) plus its original contents.
  // This is no longer than the original command line's argument tail.
  std::wstring payload;
  for (const auto &arg : args) {
    payload.push_back(static_cast<wchar_t>(arg.size() + 1));
    payload.append(arg);
  }
  if (!SetEnvironmentVariableW(L"HICT_WINDOWS_LAUNCHER_ARGV", payload.c_str())) {
    throw std::runtime_error("Cannot pass the Windows command-line arguments to Java.");
  }
  return L" -Dhict.windows.launcher.argv=true -jar " + quoteArg(jar);
}

void printUsage() {
  std::wcout
      << L"HiCT portable Windows launcher\n\n"
      << L"Usage:\n"
      << L"  HiCT-<version>-windows-x86_64.exe [HiCT CLI args...]\n"
      << L"  HiCT-<version>-windows-x86_64.exe toolbox hictk <hictk arguments...>\n"
      << L"  HiCT-<version>-windows-x86_64.exe toolbox minimap2 <minimap2 arguments...>\n"
      << L"  HiCT-<version>-windows-x86_64.exe toolbox mm2-plus <mm2-plus arguments...>\n"
      << L"  HiCT-<version>-windows-x86_64.exe --hict-extract-only <directory>\n\n"
      << L"DATA_DIR defaults to the directory containing this EXE unless explicitly set.\n"
      << L"The toolbox command forwards arguments to bundled/configured third-party tools\n"
      << L"and prints their project, license, and citation notes before launching them.\n"
      << L"Portable files and temporary files prefer the current user's local application data folder.\n";
}

int extractPayload(const std::wstring &selfPath,
                   const Manifest &manifest,
                   const std::wstring &targetRoot,
                   bool launchAfterExtract) {
  if (launchAfterExtract) {
    createDirectories(dirnameOf(targetRoot));
    CacheLock lock(targetRoot + L".lock");
    const auto appHome = joinPath(targetRoot, utf8ToWide(manifest.appDirName));
    if (readSmallTextFile(joinPath(targetRoot, L".payload.sha256")) == manifest.payloadSha256
        && fileExists(joinPath(appHome, L"HiCT.cmd"))
        && fileExists(joinPath(appHome, L"runtime\\bin\\java.exe"))
        && fileExists(joinPath(appHome, L"lib\\hict.jar"))) {
      return 0;
    }
    if (directoryExists(targetRoot)) {
      throw std::runtime_error("An incomplete payload cache is already present; trying another location.");
    }
    const auto staging = targetRoot + L".partial";
    const auto owner = joinPath(staging, L".hict-extracting");
    if (directoryExists(staging)) {
      const auto attributes = GetFileAttributesW(staging.c_str());
      if ((attributes & FILE_ATTRIBUTE_REPARSE_POINT) || readSmallTextFile(owner) != manifest.payloadSha256) {
        throw std::runtime_error("The staging folder cannot be verified as HiCT-owned; trying another location.");
      }
      removeTreeIfExists(staging);
    }
    if (!CreateDirectoryW(staging.c_str(), nullptr)) {
      throw std::runtime_error("Cannot create a private payload staging folder.");
    }
    try {
      writeSmallTextFile(owner, manifest.payloadSha256);
      const int status = extractPayload(selfPath, manifest, staging, false);
      if (status != 0) {
        removeTreeIfExists(staging);
        return status;
      }
      if (!MoveFileExW(staging.c_str(), targetRoot.c_str(), MOVEFILE_WRITE_THROUGH)) {
        const auto error = GetLastError();
        throw std::runtime_error("Cannot publish the extracted payload (Windows error " + std::to_string(error) + ").");
      }
      DeleteFileW(joinPath(targetRoot, L".hict-extracting").c_str());
      return 0;
    } catch (...) {
      removeTreeIfExists(staging);
      throw;
    }
  }

  createDirectories(targetRoot);
  const auto extractorPath = joinPath(targetRoot, L"7zr.exe");
  const auto archivePath = joinPath(targetRoot, L"payload.7z");
  const auto markerPath = joinPath(targetRoot, L".payload.sha256");
  const ExtractionProgress progress(!hict_windows::hasConsole()
      && !hict_windows::validHandle(GetStdHandle(STD_OUTPUT_HANDLE)) && readArguments().empty());
  std::wcout << L"Preparing HiCT portable files in " << targetRoot << L"\n";
  copySegmentToFile(selfPath, manifest.extractorOffset, manifest.extractorSize, extractorPath);
  copySegmentToFile(selfPath, manifest.payloadOffset, manifest.payloadSize, archivePath);

  const std::wstring extractCommand =
      quoteArg(extractorPath) + L" x " + quoteArg(archivePath) + L" -o" + quoteArg(targetRoot) + L" -y";
  const int extractExit = runProcess(extractCommand, targetRoot);
  if (extractExit != 0) {
    std::wcerr << L"Failed to extract HiCT payload. 7-Zip exit code: " << extractExit << L"\n";
    return extractExit;
  }
  DeleteFileW(archivePath.c_str());
  writeSmallTextFile(markerPath, manifest.payloadSha256);
  return 0;
}

bool managesInstallation(const std::vector<std::wstring> &args) {
  if (args.empty()) return false;
  const auto &command = args.front();
  return command == L"install" || command == L"--install" || command == L"uninstall" || command == L"--uninstall"
      || command == L"use-version"
      || command == L"list-versions" || command == L"install-status";
}

bool startsLauncher(const std::vector<std::wstring> &args) {
  return args.empty() ? getEnvironmentVariableValue(L"HICT_LAUNCHER_MODE") == L"gui"
    : args.front() == L"launcher" || (args.front() == L"--portable" && args.size() == 1);
}

int startJava(const std::wstring &appHome, const std::wstring &dataDir,
              const std::vector<std::wstring> &args, bool chooseFallback) {
  const bool launcher = startsLauncher(args);
  const auto java = joinPath(appHome, launcher ? L"runtime\\bin\\javaw.exe" : L"runtime\\bin\\java.exe");
  const auto jar = joinPath(appHome, L"lib\\hict.jar");
  const auto configuredOptions = getEnvironmentVariableValue(L"HICT_JAVA_OPTS");
  const auto command = quoteArg(java) + L" -XX:MaxRAMPercentage=50.0";
  SetEnvironmentVariableW(L"HICT_APP_HOME", appHome.c_str());
  SetEnvironmentVariableW(L"HICT_JAR_PATH", jar.c_str());
  if (managesInstallation(args) || launcher) {
    return runProcess(command + L" " + configuredOptions + javaJarWithArguments(jar, args), L"");
  }
  if (args.size() == 1 && args.front() == L"--version") {
    return runProcess(command + L" " + configuredOptions + javaJarWithArguments(jar, args), appHome);
  }

  const bool preflight = needsNativePreflight(args);
  std::wstring tempDir;
  for (const auto &candidate : runtimeTempCandidates(dataDir, appHome)) {
    tempDir = selectRuntimeTempDir(candidate, appHome, command, jar, configuredOptions, preflight);
    if (!tempDir.empty()) break;
  }
  if (tempDir.empty() && chooseFallback && args.empty() && !hict_windows::hasConsole()) {
    const auto chosen = chooseWorkingFolder(L"HiCT could not prepare its temporary files. Choose a writable working folder to retry.");
    if (!chosen.empty()) {
      tempDir = selectRuntimeTempDir(joinPath(chosen, L"HiCT\\runtime"), appHome, command, jar, configuredOptions, preflight);
    }
  }
  if (tempDir.empty()) {
    throw std::runtime_error("HiCT could not prepare its runtime. Choose a working folder or run check-toolchains --require-hdf5-native for details.");
  }
  if (!environmentVariableIsDefined(L"PROCESSED_DIR")) {
    const auto processed = joinPath(dataDir, L"processed");
    const auto fallback = joinPath(tempDir, L"processed");
    if (canWritePrivateFile(processed)) SetEnvironmentVariableW(L"PROCESSED_DIR", processed.c_str());
    else if (canWritePrivateFile(fallback)) SetEnvironmentVariableW(L"PROCESSED_DIR", fallback.c_str());
    else throw std::runtime_error("No writable processed-data directory could be prepared.");
  }
  return runProcess(command + L" " + configuredOptions + javaRuntimeTempOptions(tempDir)
                    + javaJarWithArguments(jar, args), dataDir);
}

int run(const std::vector<std::wstring> &args) {
  const auto selfPath = getSelfPath();
#ifdef HICT_EXTRACTED_LAUNCHER
  const auto appHome = dirnameOf(dirnameOf(selfPath));
  const auto configuredData = getEnvironmentVariableValue(L"DATA_DIR");
  if (configuredData.empty()) SetEnvironmentVariableW(L"HICT_LAUNCHER_DEFAULT_DATA_DIR", L"1");
  if (args.empty()) defaultEnvironment(L"HICT_LAUNCHER_MODE", L"gui");
  return startJava(appHome, configuredData.empty() ? appHome : configuredData, args, false);
#else
  const auto manifest = readManifest(selfPath);
  printStartupHeader();

  if (!args.empty() && args.front() == L"--hict-run-help") {
    printUsage();
    return 0;
  }
  if (args.size() >= 2 && args.front() == L"--hict-extract-only") {
    return extractPayload(selfPath, manifest, args[1], false);
  }
  if (args.size() == 3 && args.front() == L"--hict-install-for-everyone") {
    const auto root = hict_install::programRoot();
    if (!hict_install::elevated() || root.empty()) return 4;
    if (manifest.appDirName.rfind("HiCT-", 0) != 0
        || manifest.appDirName.find_first_not_of("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-._")
            != std::string::npos) return 4;
    hict_install::requireProtectedPath(root);
    hict_install::WorkDirectory staging(root.parent_path());
    hict_install::restrictExtractorEnvironment(staging.path);
    const int result = tryExtractPayload(selfPath, manifest, staging.path.native(), false);
    if (result != 0) return result;
    // The installation helper is started only from files just extracted into Program Files.
    return hict_install::runJava(staging.path / utf8ToWide(manifest.appDirName), staging.path,
      {L"install", args[1], args[2]});
  }
  const bool versionOnly = args.size() == 1 && args.front() == L"--version";
  const auto cacheKey = utf8ToWide(shortPayloadCacheKey(manifest));
  const auto localHiCTDir = getLocalHiCTDirectory();
  std::wstring cacheRoot;
  int extractExit = 1;
  for (const auto &candidate : {getEnvironmentVariableValue(L"HICT_PORTABLE_CACHE_ROOT"),
                               localHiCTDir.empty() ? std::wstring{} : joinPath(localHiCTDir, L"payloads"),
                               getWritableCacheRoot(selfPath), getFallbackCacheRoot()}) {
    if (candidate.empty()) continue;
    cacheRoot = joinPath(candidate, cacheKey);
    extractExit = tryExtractPayload(selfPath, manifest, cacheRoot, true);
    if (extractExit == 0 && canLaunchBundledJava(cacheRoot, manifest)) break;
    if (extractExit == 0) extractExit = 1;
  }
  if (extractExit != 0 && args.empty() && !hict_windows::hasConsole()) {
    const auto chosen = chooseWorkingFolder(L"HiCT could not prepare its portable files. Choose a writable folder to retry.");
    if (!chosen.empty()) {
      cacheRoot = joinPath(joinPath(chosen, L"HiCT\\payloads"), cacheKey);
      extractExit = tryExtractPayload(selfPath, manifest, cacheRoot, true);
      if (extractExit == 0 && !canLaunchBundledJava(cacheRoot, manifest)) extractExit = 1;
    }
  }
  if (extractExit != 0) {
    return extractExit;
  }

  const auto appHome = joinPath(cacheRoot, utf8ToWide(manifest.appDirName));
  if (versionOnly || managesInstallation(args)) return startJava(appHome, appHome, args, false);
  const auto jar = joinPath(appHome, L"lib\\hict.jar");

  const auto dataDir = getDataDirectory(selfPath);
  SetEnvironmentVariableW(L"HICT_APP_HOME", appHome.c_str());
  SetEnvironmentVariableW(L"HICT_JAR_PATH", jar.c_str());
  defaultEnvironment(L"HICT_BIND_HOST", L"127.0.0.1");
  if (args.empty()) defaultEnvironment(L"HICT_LAUNCHER_MODE", L"gui");
  if (!startsLauncher(args)) createDirectories(dataDir);
  const auto webRoot = joinPath(appHome, L"webui");
  if (fileExists(joinPath(webRoot, L"index.html"))) defaultEnvironment(L"WEBUI_ROOT", webRoot);
  const auto tools = joinPath(appHome, L"toolchains\\windows_x86_64");
  if (fileExists(joinPath(tools, L"manifest.json"))) defaultEnvironment(L"HICT_TOOLCHAIN_DIR", tools);
  const auto browsers = joinPath(appHome, L"browsers\\windows_x86_64");
  if (directoryExists(browsers)) defaultEnvironment(L"HICT_BROWSER_DIR", browsers);

  SetEnvironmentVariableW(L"DATA_DIR", dataDir.c_str());
  SetEnvironmentVariableW(L"HICT_PORTABLE_DATA_DIR", dataDir.c_str());
  SetEnvironmentVariableW(L"HICT_PORTABLE_EXE_PATH", selfPath.c_str());
  SetEnvironmentVariableW(L"HICT_PORTABLE_CACHE_DIR", cacheRoot.c_str());
  return startJava(appHome, dataDir, args, true);
#endif
}

} // namespace

int wmain(int argc, wchar_t **) {
  hict_windows::setAppUserModelId();
  const bool desktop = !hict_windows::attachParentConsole() && argc == 1;
  try {
    const int code = run(readArguments());
    if (code != 0 && desktop) hict_windows::reportError(L"HiCT exited with code " + std::to_wstring(code) + L".", true);
    return code;
  } catch (const std::exception &e) {
    hict_windows::reportError(hict_windows::errorText(e.what()), desktop);
    return 1;
  }
}
