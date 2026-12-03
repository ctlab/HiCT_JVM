#pragma once

#include <shobjidl.h>

namespace hict_windows {
inline constexpr wchar_t appUserModelId[] = L"ru.itmo.ctlab.HiCT";

inline HRESULT setAppUserModelId() {
  return SetCurrentProcessExplicitAppUserModelID(appUserModelId);
}
} // namespace hict_windows
