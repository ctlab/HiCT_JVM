#pragma once

#include <windows.h>
#include <cstdio>
#include <cstdint>
#include <fcntl.h>
#include <io.h>
#include <initializer_list>
#include <iostream>
#include <string>

namespace hict_windows {

inline bool validHandle(HANDLE handle) {
  return handle != nullptr && handle != INVALID_HANDLE_VALUE && GetFileType(handle) != FILE_TYPE_UNKNOWN;
}

inline void bindStream(FILE *stream, DWORD id, const wchar_t *mode, int flags) {
  const HANDLE handle = GetStdHandle(id);
  if (!validHandle(handle)) return;
  int target = _fileno(stream);
  if (target >= 0 && _get_osfhandle(target) == reinterpret_cast<std::intptr_t>(handle)) return;

  HANDLE copy = nullptr;
  if (!DuplicateHandle(GetCurrentProcess(), handle, GetCurrentProcess(), &copy, 0, FALSE,
                       DUPLICATE_SAME_ACCESS)) return;
  if (target < 0) {
    FILE *opened = nullptr;
    if (_wfreopen_s(&opened, L"NUL", mode, stream) != 0) {
      CloseHandle(copy);
      return;
    }
    target = _fileno(stream);
  }
  const int source = _open_osfhandle(reinterpret_cast<std::intptr_t>(copy), flags | _O_TEXT);
  if (source < 0) {
    CloseHandle(copy);
    return;
  }
  if (source != target) {
    const int status = _dup2(source, target);
    _close(source);
    if (status != 0) return;
  }
  SetStdHandle(id, reinterpret_cast<HANDLE>(_get_osfhandle(target)));
}

inline bool hasConsole() {
  DWORD process = 0;
  return GetConsoleProcessList(&process, 1) != 0;
}

inline bool attachParentConsole() {
  const HANDLE input = GetStdHandle(STD_INPUT_HANDLE);
  const HANDLE output = GetStdHandle(STD_OUTPUT_HANDLE);
  const HANDLE error = GetStdHandle(STD_ERROR_HANDLE);
  AttachConsole(ATTACH_PARENT_PROCESS);
  // Keep the parent's redirected pipes and files even when AttachConsole replaces the handles.
  if (validHandle(input)) SetStdHandle(STD_INPUT_HANDLE, input);
  if (validHandle(output)) SetStdHandle(STD_OUTPUT_HANDLE, output);
  if (validHandle(error)) SetStdHandle(STD_ERROR_HANDLE, error);
  bindStream(stdin, STD_INPUT_HANDLE, L"r", _O_RDONLY);
  bindStream(stdout, STD_OUTPUT_HANDLE, L"w", _O_WRONLY);
  bindStream(stderr, STD_ERROR_HANDLE, L"w", _O_WRONLY);
  std::wcin.clear();
  std::wcout.clear();
  std::wcerr.clear();
  return hasConsole();
}

class ChildStreams {
public:
  explicit ChildStreams(STARTUPINFOW &startup, bool quiet = false) {
    SECURITY_ATTRIBUTES inherited{sizeof(SECURITY_ATTRIBUTES), nullptr, TRUE};
    fallback = CreateFileW(L"NUL", GENERIC_READ | GENERIC_WRITE, FILE_SHARE_READ | FILE_SHARE_WRITE,
                           &inherited, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, nullptr);
    startup.dwFlags |= STARTF_USESTDHANDLES;
    startup.hStdInput = input = childHandle(STD_INPUT_HANDLE, quiet);
    startup.hStdOutput = output = childHandle(STD_OUTPUT_HANDLE, quiet);
    startup.hStdError = error = childHandle(STD_ERROR_HANDLE, quiet);
  }

  ~ChildStreams() {
    for (HANDLE handle : {input, output, error}) {
      if (handle != nullptr && handle != fallback) CloseHandle(handle);
    }
    if (fallback != INVALID_HANDLE_VALUE) CloseHandle(fallback);
  }

  ChildStreams(const ChildStreams &) = delete;
  ChildStreams &operator=(const ChildStreams &) = delete;

private:
  HANDLE fallback = INVALID_HANDLE_VALUE;
  HANDLE input = nullptr;
  HANDLE output = nullptr;
  HANDLE error = nullptr;

  HANDLE childHandle(DWORD id, bool quiet) const {
    const HANDLE handle = GetStdHandle(id);
    HANDLE copy = nullptr;
    if (!quiet && validHandle(handle) && DuplicateHandle(GetCurrentProcess(), handle, GetCurrentProcess(),
                                                         &copy, 0, TRUE, DUPLICATE_SAME_ACCESS)) return copy;
    return fallback == INVALID_HANDLE_VALUE ? nullptr : fallback;
  }
};

inline std::wstring errorText(const char *message) {
  UINT encoding = CP_UTF8;
  int length = MultiByteToWideChar(encoding, MB_ERR_INVALID_CHARS, message, -1, nullptr, 0);
  if (length == 0) {
    encoding = CP_ACP;
    length = MultiByteToWideChar(encoding, 0, message, -1, nullptr, 0);
  }
  if (length == 0) return L"HiCT could not start.";
  std::wstring text(length, L'\0');
  MultiByteToWideChar(encoding, 0, message, -1, text.data(), length);
  text.pop_back();
  return text;
}

inline void reportError(const std::wstring &message, bool desktop) {
  std::wcerr << message << L'\n';
  if (desktop) MessageBoxW(nullptr, message.c_str(), L"HiCT", MB_OK | MB_ICONERROR | MB_SETFOREGROUND);
}

} // namespace hict_windows
