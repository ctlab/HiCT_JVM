#include <windows.h>
#include <propkey.h>
#include <propvarutil.h>
#include <jni.h>
#include <shlobj.h>
#include <string>

#include "LauncherIdentity.h"
#include "WindowsInstallScope.h"

extern "C" JNIEXPORT jint JNICALL
Java_ru_itmo_ctlab_hict_hict_1server_launcher_core_WindowsShell_setAppUserModelId(JNIEnv *, jclass) {
  return hict_windows::setAppUserModelId();
}

extern "C" JNIEXPORT jstring JNICALL
Java_ru_itmo_ctlab_hict_hict_1server_launcher_core_WindowsShell_knownFolder(JNIEnv *env, jclass, jboolean programFiles) {
  PWSTR path = nullptr;
  const auto id = programFiles ? FOLDERID_ProgramFiles : FOLDERID_Documents;
  if (FAILED(SHGetKnownFolderPath(id, KF_FLAG_DONT_VERIFY, nullptr, &path))) return nullptr;
  const std::wstring result(path);
  CoTaskMemFree(path);
  return env->NewString(reinterpret_cast<const jchar *>(result.data()), static_cast<jsize>(result.size()));
}

extern "C" JNIEXPORT jboolean JNICALL
Java_ru_itmo_ctlab_hict_hict_1server_launcher_core_WindowsShell_hasCloudFileAttributes(JNIEnv *env, jclass, jstring path) {
  const jchar *chars = env->GetStringChars(path, nullptr);
  if (!chars) return JNI_FALSE;
  const std::wstring file(chars, chars + env->GetStringLength(path));
  env->ReleaseStringChars(path, chars);
  WIN32_FIND_DATAW data{};
  const HANDLE find = FindFirstFileW(file.c_str(), &data);
  if (find == INVALID_HANDLE_VALUE) return JNI_FALSE;
  FindClose(find);
  if (data.dwFileAttributes & FILE_ATTRIBUTE_OFFLINE) return JNI_TRUE;
#ifdef FILE_ATTRIBUTE_RECALL_ON_DATA_ACCESS
  if (data.dwFileAttributes & FILE_ATTRIBUTE_RECALL_ON_DATA_ACCESS) return JNI_TRUE;
#endif
#ifdef IO_REPARSE_TAG_CLOUD
  if ((data.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT)
      && (data.dwReserved0 & ~0x0000F000UL) == IO_REPARSE_TAG_CLOUD) return JNI_TRUE;
#endif
  return JNI_FALSE;
}

extern "C" JNIEXPORT jboolean JNICALL
Java_ru_itmo_ctlab_hict_hict_1server_launcher_core_WindowsShell_elevatedToken(JNIEnv *, jclass) {
  return hict_install::elevated() ? JNI_TRUE : JNI_FALSE;
}

extern "C" JNIEXPORT jint JNICALL
Java_ru_itmo_ctlab_hict_hict_1server_launcher_core_WindowsShell_runElevated(
    JNIEnv *env, jclass, jstring executable, jobjectArray arguments) {
  auto wide = [&](jstring text) -> std::wstring {
    const jchar *chars = env->GetStringChars(text, nullptr);
    if (!chars) return {};
    const std::wstring result(chars, chars + env->GetStringLength(text));
    env->ReleaseStringChars(text, chars);
    return result;
  };
  const auto file = wide(executable);
  if (file.empty()) return -ERROR_INVALID_PARAMETER;
  std::wstring parameters;
  for (jsize i = 0; i < env->GetArrayLength(arguments); ++i) {
    auto text = static_cast<jstring>(env->GetObjectArrayElement(arguments, i));
    if (i > 0) parameters += L' ';
    parameters += hict_install::quote(wide(text));
    env->DeleteLocalRef(text);
  }
  const HRESULT apartment = CoInitializeEx(nullptr, COINIT_APARTMENTTHREADED);
  SHELLEXECUTEINFOW execution{};
  execution.cbSize = sizeof(execution);
  execution.fMask = SEE_MASK_NOCLOSEPROCESS | SEE_MASK_NOASYNC | SEE_MASK_FLAG_NO_UI;
  execution.lpVerb = L"runas";
  execution.lpFile = file.c_str();
  execution.lpParameters = parameters.c_str();
  execution.nShow = SW_HIDE;
  jint result = -ERROR_GEN_FAILURE;
  if (!ShellExecuteExW(&execution)) result = -static_cast<jint>(GetLastError());
  else if (execution.hProcess) {
    WaitForSingleObject(execution.hProcess, INFINITE);
    DWORD exitCode = 4;
    GetExitCodeProcess(execution.hProcess, &exitCode);
    CloseHandle(execution.hProcess);
    result = static_cast<jint>(exitCode);
  }
  if (SUCCEEDED(apartment)) CoUninitialize();
  return result;
}

extern "C" JNIEXPORT jint JNICALL
Java_ru_itmo_ctlab_hict_hict_1server_launcher_core_WindowsShell_tagShortcut(JNIEnv *env, jclass, jstring path) {
  const jchar *chars = env->GetStringChars(path, nullptr);
  if (!chars) return E_OUTOFMEMORY;
  const std::wstring file(chars, chars + env->GetStringLength(path));
  env->ReleaseStringChars(path, chars);

  const HRESULT apartment = CoInitializeEx(nullptr, COINIT_APARTMENTTHREADED);
  if (FAILED(apartment) && apartment != RPC_E_CHANGED_MODE) return apartment;
  IShellLinkW *link = nullptr;
  IPersistFile *storage = nullptr;
  IPropertyStore *properties = nullptr;
  PROPVARIANT identity{};
  HRESULT result = CoCreateInstance(CLSID_ShellLink, nullptr, CLSCTX_INPROC_SERVER, IID_PPV_ARGS(&link));
  if (SUCCEEDED(result)) result = link->QueryInterface(IID_PPV_ARGS(&storage));
  if (SUCCEEDED(result)) result = storage->Load(file.c_str(), STGM_READWRITE);
  if (SUCCEEDED(result)) result = link->QueryInterface(IID_PPV_ARGS(&properties));
  if (SUCCEEDED(result)) result = InitPropVariantFromString(hict_windows::appUserModelId, &identity);
  if (SUCCEEDED(result)) result = properties->SetValue(PKEY_AppUserModel_ID, identity);
  if (SUCCEEDED(result)) result = properties->Commit();
  if (SUCCEEDED(result)) result = storage->Save(file.c_str(), TRUE);
  PropVariantClear(&identity);
  if (properties) properties->Release();
  if (storage) storage->Release();
  if (link) link->Release();
  if (SUCCEEDED(apartment)) CoUninitialize();
  return result;
}
