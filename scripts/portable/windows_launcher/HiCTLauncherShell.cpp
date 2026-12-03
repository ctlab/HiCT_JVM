#include <windows.h>
#include <propkey.h>
#include <propvarutil.h>
#include <jni.h>
#include <string>

#include "LauncherIdentity.h"

extern "C" JNIEXPORT jint JNICALL
Java_ru_itmo_ctlab_hict_hict_1server_launcher_core_WindowsShell_setAppUserModelId(JNIEnv *, jclass) {
  return hict_windows::setAppUserModelId();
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
