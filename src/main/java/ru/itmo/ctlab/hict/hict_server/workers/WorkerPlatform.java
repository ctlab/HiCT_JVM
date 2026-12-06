package ru.itmo.ctlab.hict.hict_server.workers;

import com.sun.jna.IntegerType;
import com.sun.jna.Library;
import com.sun.jna.Memory;
import com.sun.jna.Native;
import com.sun.jna.NativeLong;
import com.sun.jna.Platform;
import com.sun.jna.Pointer;
import com.sun.jna.Structure;
import com.sun.jna.WString;
import com.sun.jna.win32.StdCallLibrary;

import java.io.IOException;

final class WorkerPlatform {
  private WorkerPlatform() { }

  static void configureChild() throws IOException {
    if (!Platform.isWindows()) {
      final Posix posix = Posix.API;
      if (posix.setsid() < 0 && posix.getpgid(0) != ProcessHandle.current().pid()) {
        throw new IOException("Could not create an isolated worker process group (errno " + Native.getLastError() + ")");
      }
      posix.nice(5);
      return;
    }

    final Windows windows = Windows.API;
    final Pointer process = windows.GetCurrentProcess();
    final Pointer job = windows.CreateJobObjectW(null, null);
    if (job == null) throw windowsError("Could not create a worker job object");
    final var limits = new ExtendedLimits();
    limits.basic.limitFlags = 0x00002000; // JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
    if (!windows.SetInformationJobObject(job, 9, limits, limits.size()) || // JobObjectExtendedLimitInformation
        !windows.SetPriorityClass(process, 0x00004000) || // BELOW_NORMAL_PRIORITY_CLASS
        !windows.AssignProcessToJobObject(job, process)) {
      final IOException failure = windowsError("Could not configure the worker job object");
      windows.CloseHandle(job);
      throw failure;
    }
    // Windows closes the non-inheritable handle on worker exit and terminates any remaining members.
  }

  static void stopProcessGroup(long pid) {
    if (!Platform.isWindows() && pid > 1 && pid <= Integer.MAX_VALUE) Posix.API.kill(-(int) pid, 9);
  }

  static long peakMemoryBytes() {
    if (Platform.isWindows()) {
      final int size = 8 + 8 * Native.SIZE_T_SIZE;
      try (var counters = new Memory(size)) {
        counters.setInt(0, size);
        if (!Psapi.API.GetProcessMemoryInfo(Windows.API.GetCurrentProcess(), counters, size)) return 0;
        return Native.SIZE_T_SIZE == 8 ? counters.getLong(8) : Integer.toUnsignedLong(counters.getInt(8));
      }
    }
    try (var usage = new Memory(256)) {
      if (Posix.API.getrusage(0, usage) != 0) return 0;
      // The first two fields are timevals. ru_maxrss follows them on Linux and macOS.
      final long resident = usage.getNativeLong(4L * NativeLong.SIZE).longValue();
      return Platform.isMac() ? resident : resident * 1024;
    }
  }

  private static IOException windowsError(String operation) {
    return new IOException(operation + " (Windows error " + Native.getLastError() + ")");
  }

  public interface Posix extends Library {
    Posix API = Native.load(Platform.C_LIBRARY_NAME, Posix.class);
    int setsid();
    int getpgid(int pid);
    int nice(int increment);
    int kill(int pid, int signal);
    int getrusage(int who, Pointer usage);
  }

  public interface Windows extends StdCallLibrary {
    Windows API = Native.load("kernel32", Windows.class);
    Pointer GetCurrentProcess();
    Pointer CreateJobObjectW(Pointer attributes, WString name);
    boolean SetInformationJobObject(Pointer job, int informationClass, ExtendedLimits limits, int size);
    boolean SetPriorityClass(Pointer process, int priorityClass);
    boolean AssignProcessToJobObject(Pointer job, Pointer process);
    boolean CloseHandle(Pointer handle);
  }

  public interface Psapi extends StdCallLibrary {
    Psapi API = Native.load("psapi", Psapi.class);
    boolean GetProcessMemoryInfo(Pointer process, Pointer counters, int size);
  }

  public static final class SizeT extends IntegerType {
    public SizeT() { super(Native.SIZE_T_SIZE, 0, true); }
  }

  @Structure.FieldOrder({"perProcessTime", "perJobTime", "limitFlags", "minimumWorkingSet", "maximumWorkingSet",
    "activeProcesses", "affinity", "priorityClass", "schedulingClass"})
  public static class BasicLimits extends Structure {
    public long perProcessTime, perJobTime;
    public int limitFlags;
    public SizeT minimumWorkingSet = new SizeT(), maximumWorkingSet = new SizeT();
    public int activeProcesses;
    public SizeT affinity = new SizeT();
    public int priorityClass, schedulingClass;
  }

  @Structure.FieldOrder({"basic", "ioCounters", "processMemoryLimit", "jobMemoryLimit", "peakProcessMemory", "peakJobMemory"})
  public static class ExtendedLimits extends Structure {
    public BasicLimits basic = new BasicLimits();
    public long[] ioCounters = new long[6];
    public SizeT processMemoryLimit = new SizeT(), jobMemoryLimit = new SizeT();
    public SizeT peakProcessMemory = new SizeT(), peakJobMemory = new SizeT();
  }
}
