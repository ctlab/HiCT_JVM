package ru.itmo.ctlab.hict.hict_server.tools;

import io.vertx.core.DeploymentOptions;
import io.vertx.core.Launcher;
import io.vertx.core.Vertx;
import ch.systemsx.cisd.hdf5.HDF5Factory;
import ch.systemsx.cisd.hdf5.HDF5IntStorageFeatures;
import hdf.hdf5lib.H5;
import org.jetbrains.annotations.NotNull;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import ru.itmo.ctlab.hict.hict_library.chunkedfile.hdf5.HDF5LibraryInitializer;
import ru.itmo.ctlab.hict.hict_library.assembly.AGPProcessor;
import ru.itmo.ctlab.hict.hict_library.converters.HictToMcoolConverter;
import ru.itmo.ctlab.hict.hict_library.converters.ConversionOptions;
import ru.itmo.ctlab.hict.hict_library.converters.McoolToHictConverter;
import ru.itmo.ctlab.hict.hict_library.nativeprocessing.NativeCpuFeatures;
import ru.itmo.ctlab.hict.hict_library.nativeprocessing.NativeProcessingService;
import ru.itmo.ctlab.hict.hict_server.handlers.conversion.ConversionDirection;
import ru.itmo.ctlab.hict.hict_server.handlers.conversion.ExternalToolchainManager;
import ru.itmo.ctlab.hict.hict_server.handlers.conversion.HictToMcoolExportPipeline;
import ru.itmo.ctlab.hict.hict_server.handlers.conversion.HictkLoadOptions;
import ru.itmo.ctlab.hict.hict_server.handlers.conversion.HictkConversionPipeline;
import ru.itmo.ctlab.hict.hict_server.MainVerticle;
import ru.itmo.ctlab.hict.hict_server.launcher.HictLauncherGui;
import ru.itmo.ctlab.hict.hict_server.launcher.core.LauncherDpi;
import ru.itmo.ctlab.hict.hict_server.launcher.update.CheckUpdateCommand;
import ru.itmo.ctlab.hict.hict_server.launcher.update.VerifySignatureCommand;
import ru.itmo.ctlab.hict.hict_server.launcher.update.VerifyEmbeddedKeyringCommand;
import ru.itmo.ctlab.hict.hict_server.launcher.install.InstallationCommands;
import ru.itmo.ctlab.hict.hict_server.util.BuildVersion;

import java.awt.GraphicsEnvironment;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.Callable;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import ru.itmo.ctlab.hict.hict_server.info.AttributionInfo;

@Command(
  name = "hict",
  mixinStandardHelpOptions = true,
  versionProvider = HictCli.VersionProvider.class,
  description = "HiCT server and conversion CLI.",
  subcommands = {
    HictCli.StartServer.class,
    HictCli.StartApiServer.class,
    HictCli.LauncherGui.class,
    HictCli.Convert.class,
    HictCli.CheckToolchains.class,
    VerifySignatureCommand.class,
    VerifyEmbeddedKeyringCommand.class,
    CheckUpdateCommand.class,
    InstallationCommands.Install.class,
    InstallationCommands.SystemInstall.class,
    InstallationCommands.Uninstall.class,
    InstallationCommands.UseVersion.class,
    InstallationCommands.ListVersions.class,
    InstallationCommands.InstallStatus.class,
    HictCli.Toolbox.class
  }
)
public class HictCli implements Runnable {
  private static final long PROGRESS_REPEAT_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(30L);
  private static final Set<String> BOOLEAN_OPTIONS_WITH_OPTIONAL_VALUE = Set.of(
    "--verbose",
    "-v",
    "--serve-webui",
    "--require-hictk",
    "--require-dotplot",
    "--require-hdf5-native",
    "--check-available-natives",
    "--quiet",
    "--all-resolutions",
    "--approximate-rebin",
    "--build-resolution-pyramid",
    "--balance-input-coolers",
    "--balance-exported-coolers",
    "--apply-agp",
    "--one-based",
    "--count-as-float",
    "--keep-intermediate"
  );

  @Option(names = {"-v", "--verbose"}, arity = "0..1", fallbackValue = "true", converter = BooleanOptionConverter.class, description = "Enable verbose output.")
  boolean verbose;

  public static final class VersionProvider implements CommandLine.IVersionProvider {
    @Override
    public String[] getVersion() {
      String application = System.getenv("HICT_APP_HOME");
      String licenses = application == null || application.isBlank() ? "licenses/" : Path.of(application).resolve("licenses") + "/";
      return new String[]{
        "HiCT " + BuildVersion.version(),
        AttributionInfo.copyrightLine(),
        "MIT License. Third-party components keep their own licenses: " + licenses + " and " + licenses + "THIRD_PARTY_LICENSES.md",
        "JVM revision " + BuildVersion.backendRevision(),
        "WebUI revision " + BuildVersion.webuiRevision()
      };
    }
  }

  @Override
  public void run() {
    CommandLine.usage(this, System.out);
  }

  private static String[] portableArguments(String[] args) {
    if (args.length == 0) return args;
    return switch (args[0]) {
      case "--install" -> {
        String[] install = Arrays.copyOf(args, args.length + 1);
        install[0] = "install";
        install[args.length] = "--yes";
        yield install;
      }
      case "--portable" -> {
        System.setProperty("hict.launcher.explicitPortable", "true");
        yield args.length == 1 ? new String[]{"launcher"} : Arrays.copyOfRange(args, 1, args.length);
      }
      case "--uninstall" -> {
        String[] uninstall = args.clone();
        uninstall[0] = "uninstall";
        yield uninstall;
      }
      default -> args;
    };
  }

  public static void main(final String[] javaArgs) {
    final String[] args;
    try {
      args = portableArguments(Boolean.getBoolean("hict.windows.launcher.argv")
        ? decodeWindowsLauncherArguments(System.getenv("HICT_WINDOWS_LAUNCHER_ARGV"))
        : javaArgs);
    } catch (final IllegalArgumentException ex) {
      System.err.println(ex.getMessage());
      System.exit(CommandLine.ExitCode.USAGE);
      return;
    }
    if (args.length > 0 && "worker".equals(args[0])) {
      System.exit(ru.itmo.ctlab.hict.hict_server.workers.WorkerCommand.run(Arrays.copyOfRange(args, 1, args.length)));
      return;
    }
    if ((args.length == 0 && launcherGuiRequested()) || (args.length > 0 && "launcher".equals(args[0])))
      LauncherDpi.configureBeforeAwt();
    final CommandLine commandLine = new CommandLine(new HictCli())
      .setCaseInsensitiveEnumValuesAllowed(true)
      .setParameterExceptionHandler(HictCli::handleParameterException)
      .setExecutionExceptionHandler(HictCli::handleExecutionException);

    if (args.length == 0) {
      if (shouldUseLauncherGui()) {
        final int exitCode = commandLine.execute("launcher");
        if (exitCode != 0) {
          System.exit(exitCode);
        }
        return;
      }
      if (System.getProperty("AUTO_OPEN_BROWSER") == null) {
        System.setProperty("AUTO_OPEN_BROWSER", "true");
      }
      final int exitCode = commandLine.execute("start-server");
      if (exitCode != 0) {
        System.exit(exitCode);
      }
      return;
    }

    if (isVerboseRequested(args)) {
      System.setProperty("HICT_VERBOSE", "true");
    }
    if ("toolbox".equals(args[0])) {
      System.exit(runToolbox(Arrays.copyOfRange(args, 1, args.length)));
      return;
    }
    if (isToolLikeCommand(args[0])) {
      System.err.println("HiCT does not run external tool names as top-level commands.");
      System.err.println("Did you mean: hict toolbox " + args[0] + " ...");
      System.err.println();
      printToolboxUsage(System.err);
      System.exit(CommandLine.ExitCode.USAGE);
      return;
    }

    final int exitCode = commandLine.execute(normalizeBooleanOptionArgs(args));
    final var parseResult = commandLine.getParseResult();
    final var subcommand = parseResult == null ? null : parseResult.subcommand();
    final String subcommandName = subcommand != null ? subcommand.commandSpec().name() : "";
    if (exitCode == 0 && ("start-server".equals(subcommandName) || "start-api-server".equals(subcommandName))) {
      return;
    }
    System.exit(exitCode);
  }

  static String[] decodeWindowsLauncherArguments(final String payload) {
    if (payload == null || payload.isEmpty()) {
      throw new IllegalArgumentException("The Windows launcher did not supply the command-line arguments.");
    }
    final var args = new ArrayList<String>();
    int offset = 0;
    while (offset < payload.length()) {
      // The native launcher prefixes each UTF-16 argument with its length + 1.
      final int length = payload.charAt(offset++) - 1;
      if (length < 0 || length > payload.length() - offset) {
        throw new IllegalArgumentException("The Windows launcher supplied invalid command-line arguments.");
      }
      args.add(payload.substring(offset, offset + length));
      offset += length;
    }
    return args.toArray(String[]::new);
  }

  private static int handleParameterException(final CommandLine.ParameterException ex,
                                              final String[] args) {
    final var commandLine = ex.getCommandLine();
    System.err.println("HiCT could not parse the command line:");
    System.err.println("  " + ex.getMessage());
    printLikelyIntent(args);
    System.err.println();
    System.err.println("Boolean options accept true/false, yes/no, y/n, or 1/0.");
    System.err.println("For negatable options you can also use --no-build-resolution-pyramid, --no-balance-input-coolers, or --no-balance-exported-coolers.");
    System.err.println();
    commandLine.usage(System.err);
    return CommandLine.ExitCode.USAGE;
  }

  private static int handleExecutionException(final Exception ex,
                                              final CommandLine commandLine,
                                              final CommandLine.ParseResult parseResult) {
    System.err.println("HiCT command failed:");
    System.err.println("  " + userFacingMessage(ex));
    if (Boolean.parseBoolean(System.getProperty("HICT_VERBOSE", "false"))) {
      ex.printStackTrace(System.err);
    } else {
      System.err.println("Run again with --verbose for a stack trace.");
    }
    return ex instanceof HictToMcoolExportPipeline.InvalidRebuildResolution ? 5 : 1;
  }

  private static void printLikelyIntent(final String[] args) {
    if (args == null || args.length == 0) {
      return;
    }
    if (isToolLikeCommand(args[0])) {
      System.err.println("  Did you mean: hict toolbox " + args[0] + " ...");
    }
  }

  private static boolean isToolLikeCommand(final String raw) {
    final var value = raw == null ? "" : raw.trim().toLowerCase(Locale.ROOT);
    return value.equals("hictk")
      || value.equals("minimap2")
      || value.equals("mm2plus")
      || value.equals("mm2-plus")
      || value.equals("mm2plus-avx2")
      || value.equals("mm2-plus-avx2")
      || value.equals("mm2plus-avx512")
      || value.equals("mm2-plus-avx512");
  }

  private static String userFacingMessage(final Throwable ex) {
    final var message = ex.getMessage();
    if (message != null && !message.isBlank()) {
      return message;
    }
    return ex.getClass().getSimpleName();
  }

  private static boolean isVerboseRequested(final String[] args) {
    for (int i = 0; i < args.length; i++) {
      final var arg = args[i];
      if ("--verbose".equals(arg) || "-v".equals(arg)) {
        if (i + 1 < args.length && !args[i + 1].startsWith("-")) {
          try {
            return parseBooleanOption(args[i + 1]);
          } catch (final CommandLine.TypeConversionException ignored) {
            return true;
          }
        }
        return true;
      }
      if (arg.startsWith("--verbose=")) {
        return parseBooleanOption(arg.substring("--verbose=".length()));
      }
    }
    return false;
  }

  private static String[] normalizeBooleanOptionArgs(final String[] args) {
    final var normalized = new ArrayList<String>(args.length);
    for (int i = 0; i < args.length; i++) {
      final var arg = args[i];
      if (BOOLEAN_OPTIONS_WITH_OPTIONAL_VALUE.contains(arg)
        && i + 1 < args.length
        && !args[i + 1].startsWith("-")) {
        try {
          parseBooleanOption(args[i + 1]);
          normalized.add(arg + "=" + args[i + 1]);
          i++;
          continue;
        } catch (final CommandLine.TypeConversionException ignored) {
          normalized.add(arg);
          normalized.add("true");
          continue;
        }
      }
      normalized.add(arg);
    }
    return normalized.toArray(String[]::new);
  }

  private static boolean parseBooleanOption(final String raw) {
    if (raw == null || raw.isBlank()) {
      return true;
    }
    return switch (raw.trim().toLowerCase(Locale.ROOT)) {
      case "true", "yes", "y", "1", "on" -> true;
      case "false", "no", "n", "0", "off" -> false;
      default -> throw new CommandLine.TypeConversionException(
        "Expected one of true/false, yes/no, y/n, or 1/0, but got '" + raw + "'"
      );
    };
  }

  static class BooleanOptionConverter implements CommandLine.ITypeConverter<Boolean> {
    @Override
    public Boolean convert(final String value) {
      return parseBooleanOption(value);
    }
  }

  private static boolean shouldUseLauncherGui() {
    if (!launcherGuiRequested()) return false;
    if (GraphicsEnvironment.isHeadless()) {
      System.err.println("HICT_LAUNCHER_MODE=gui was requested, but this Java runtime is headless; starting the server instead.");
      return false;
    }
    return true;
  }

  private static boolean launcherGuiRequested() {
    return "gui".equalsIgnoreCase(firstNonBlank(System.getProperty("HICT_LAUNCHER_MODE"),
      System.getenv("HICT_LAUNCHER_MODE")));
  }

  private static String firstNonBlank(final String... values) {
    for (final var value : values) {
      if (value != null && !value.isBlank()) {
        return value.trim();
      }
    }
    return null;
  }

  private static final class ServerLauncher extends Launcher {
    @Override
    public void handleDeployFailed(final Vertx vertx, final String verticle,
                                   final DeploymentOptions options, final Throwable cause) {
      vertx.close().onComplete(ignored -> System.exit(1));
    }
  }

  @Command(
    name = "start-server",
    mixinStandardHelpOptions = true,
    description = "Start API server with WebUI."
  )
  static class StartServer implements Callable<Integer> {
    @Option(names = "--serve-webui", arity = "0..1", fallbackValue = "true", converter = BooleanOptionConverter.class, description = "Whether to serve WebUI (default: true).")
    Boolean serveWebUi;

    @Override
    public Integer call() {
      if (serveWebUi != null) {
        System.setProperty("SERVE_WEBUI", Boolean.toString(serveWebUi));
      }
      new ServerLauncher().dispatch(new String[]{"run", MainVerticle.class.getName()});
      return 0;
    }
  }

  @Command(
    name = "start-api-server",
    mixinStandardHelpOptions = true,
    description = "Start API server only (no WebUI)."
  )
  static class StartApiServer implements Callable<Integer> {
    @Override
    public Integer call() {
      System.setProperty("SERVE_WEBUI", "false");
      new ServerLauncher().dispatch(new String[]{"run", MainVerticle.class.getName()});
      return 0;
    }
  }

  @Command(
    name = "launcher",
    mixinStandardHelpOptions = true,
    description = "Open the portable graphical launcher."
  )
  static class LauncherGui implements Callable<Integer> {
    @Option(names = "--uninstall", hidden = true)
    private boolean uninstall;

    @Override
    public Integer call() throws Exception {
      if (GraphicsEnvironment.isHeadless()) {
        throw new IllegalStateException("Cannot open the graphical launcher in a headless environment.");
      }
      HictLauncherGui.launchAndBlock(uninstall);
      return 0;
    }
  }

  @Command(
    name = "check-toolchains",
    mixinStandardHelpOptions = true,
    description = "Verify bundled or configured external conversion and dotplot tools."
  )
  static class CheckToolchains implements Callable<Integer> {
    @Option(names = "--require-hictk", arity = "0..1", fallbackValue = "true", converter = BooleanOptionConverter.class, description = "Fail if hictk is not available.")
    boolean requireHictk;

    @Option(names = "--require-dotplot", arity = "0..1", fallbackValue = "true", converter = BooleanOptionConverter.class, description = "Fail if no selected dotplot aligner is available.")
    boolean requireDotplot;

    @Option(names = "--require-sequence-tools", description = "Require and execute SeqKit, upstream ModDotPlot and the HiCT overlay adapter (also BLAST on Linux x86_64).")
    boolean requireSequenceTools;

    @Option(names = "--require-hdf5-native", arity = "0..1", fallbackValue = "true", converter = BooleanOptionConverter.class, description = "Fail if bundled JHDF5/HDF5 native libraries cannot be initialized.")
    boolean requireHdf5Native;

    @Option(names = "--check-available-natives", arity = "0..1", fallbackValue = "true", converter = BooleanOptionConverter.class, description = "Smoke-test available native components without failing for absent or CPU-unsupported optional variants.")
    boolean checkAvailableNatives;

    @Option(names = "--quiet", arity = "0..1", fallbackValue = "true", converter = BooleanOptionConverter.class, description = "Only print errors.")
    boolean quiet;

    @Override
    public Integer call() {
      final var status = new ExternalToolchainManager().inspect();
      if (!quiet) {
        System.out.println(status.summary());
        System.out.println("Platform: " + status.platform());
        System.out.println("Source: " + status.source());
        System.out.println("hictk: " + valueOrNone(status.hictkCommand()));
        System.out.println("minimap2: " + valueOrNone(status.minimap2Command()));
        System.out.println("mm2-plus AVX2: " + valueOrNone(status.mm2PlusAvx2Command()));
        System.out.println("selected dotplot aligner: " + status.selectedDotplotAligner()
          + " (" + valueOrNone(status.selectedDotplotAlignerCommand()) + ")");
      }
      final var failures = new ArrayList<String>();
      if (requireHictk && !status.hictkAvailable()) {
        failures.add("hictk is unavailable");
      }
      if (requireDotplot && status.selectedDotplotAlignerCommand() == null) {
        failures.add("dotplot aligner is unavailable");
      }
      if (requireSequenceTools) {
        final var tools = new ExternalToolchainManager();
        final var names = new ArrayList<>(List.of("seqkit", "moddotplot", "hict-moddotplot"));
        if (status.platform().equals("linux_x86_64")) names.add("blastn");
        for (final var name : names) {
          try {
            final var command = tools.requireSequenceCommand(name);
            smokeCommandIfPresent(name, command.toString(), List.of(name.equals("blastn") ? "-version" : name.equals("seqkit") ? "version" : "--help"), failures);
            if (!quiet) System.out.println(name + ": " + command);
          } catch (final Exception error) {
            failures.add(name + ": " + error.getMessage());
          }
        }
      }
      if (requireHdf5Native) {
        try {
          HDF5LibraryInitializer.initializeHDF5Library();
          final int[] version = new int[3];
          H5.H5get_libversion(version);
          if (!quiet) {
            System.out.println("HDF5 native library: " + version[0] + "." + version[1] + "." + version[2]);
          }
        } catch (final LinkageError | RuntimeException err) {
          failures.add("HDF5 native library is unavailable: " + describeNativeFailure(err));
        }
      }
      if (checkAvailableNatives) {
        smokeHictNativeIfSupported(failures);
        smokeCommandIfPresent("hictk", status.hictkCommand(), List.of("--version"), failures);
        smokeCommandIfPresent("minimap2", status.minimap2Command(), List.of("--version"), failures);
        if (NativeCpuFeatures.supportsAvx2Core()) {
          smokeCommandIfPresent("mm2-plus AVX2", status.mm2PlusAvx2Command(), List.of("--version"), failures);
        } else if (!quiet && status.mm2PlusAvx2Command() != null) {
          System.out.println("mm2-plus AVX2: skipped because this runner does not advertise AVX2");
        }
        if (NativeCpuFeatures.supportsAvx512Core()) {
          smokeCommandIfPresent("mm2-plus AVX-512", status.mm2PlusAvx512Command(), List.of("--version"), failures);
        } else if (!quiet && status.mm2PlusAvx512Command() != null) {
          System.out.println("mm2-plus AVX-512: skipped because this runner does not advertise AVX-512 core features");
        }
      }
      if (!failures.isEmpty()) {
        System.err.println("External toolchain check failed: " + String.join("; ", failures));
        System.err.println(status.summary());
        return 1;
      }
      return 0;
    }

    private static String describeNativeFailure(Throwable failure) {
      final var details = new ArrayList<String>();
      for (var cause = failure; cause != null && details.size() < 8; cause = cause.getCause()) {
        details.add(cause.toString());
      }
      return String.join(" caused by ", details)
        + " [Java=" + System.getProperty("java.home")
        + ", runtime files=" + System.getProperty("java.io.tmpdir")
        + ", HDF5 archive=" + valueOrNone(System.getenv("HICT_JHDF5_NATIVES_ARCHIVE"))
        + ", HDF5 library=" + valueOrNone(System.getProperty("native.libpath.hdf5"))
        + ", JHDF5 library=" + valueOrNone(System.getProperty("native.libpath.jhdf5")) + "]";
    }

    private static String valueOrNone(final String value) {
      return value == null || value.isBlank() ? "none" : value;
    }

    private void smokeHictNativeIfSupported(final List<String> failures) {
      if (!hasBundledHictNativeResource()) {
        if (!quiet) {
          System.out.println("HiCT native processing: not bundled for this runtime platform; skipping");
        }
        return;
      }
      final var status = NativeProcessingService.getInstance().setRequestedEnabled(true);
      if (!status.available()) {
        failures.add("HiCT native processing is unavailable: " + status.reason());
      } else if (!quiet) {
        System.out.println("HiCT native processing: " + status.version() + " from " + status.source());
      }
    }

    private boolean hasBundledHictNativeResource() {
      final var os = System.getProperty("os.name", "").toLowerCase(java.util.Locale.ROOT);
      final var arch = System.getProperty("os.arch", "").toLowerCase(java.util.Locale.ROOT);
      final var is64Bit = arch.contains("64") || arch.equals("amd64") || arch.equals("x86_64");
      if (!is64Bit) {
        return false;
      }
      final String platformDirectory;
      if (os.contains("linux")) {
        platformDirectory = "linux_64";
      } else if (os.contains("win")) {
        platformDirectory = "windows_64";
      } else if (os.contains("mac") || os.contains("darwin")) {
        platformDirectory = "macos_64";
      } else {
        return false;
      }
      for (final var variant : NativeCpuFeatures.preferredNativeVariantOrder()) {
        final String libraryBaseName;
        final String variantDirectory;
        switch (variant) {
          case "avx512" -> {
            libraryBaseName = "hict_native_avx512";
            variantDirectory = "avx512";
          }
          case "avx2" -> {
            libraryBaseName = "hict_native";
            variantDirectory = "avx2";
          }
          case "generic" -> {
            libraryBaseName = "hict_native_sse2";
            variantDirectory = "generic";
          }
          default -> {
            continue;
          }
        }
        final var mappedName = System.mapLibraryName(libraryBaseName);
        if (HictCli.class.getResource("/natives/" + platformDirectory + "/" + variantDirectory + "/native/" + mappedName) != null
          || HictCli.class.getResource("/natives/" + platformDirectory + "/" + mappedName) != null) {
          return true;
        }
      }
      return false;
    }

    private void smokeCommandIfPresent(final String label,
                                       final String command,
                                       final List<String> arguments,
                                       final List<String> failures) {
      if (command == null || command.isBlank()) {
        if (!quiet) {
          System.out.println(label + ": not bundled or configured; skipping");
        }
        return;
      }
      final var commandLine = new ArrayList<String>(1 + arguments.size());
      commandLine.add(command);
      commandLine.addAll(arguments);
      try {
        final var process = new ProcessBuilder(commandLine)
          .redirectErrorStream(true)
          .start();
        if (!process.waitFor(15, TimeUnit.SECONDS)) {
          process.destroyForcibly();
          failures.add(label + " timed out");
          return;
        }
        if (process.exitValue() != 0) {
          failures.add(label + " failed with exit code " + process.exitValue());
        } else if (!quiet) {
          System.out.println(label + ": executable smoke test passed");
        }
      } catch (final Exception err) {
        failures.add(label + " could not be executed: " + err.getMessage());
      }
    }
  }

  @Command(
    name = "toolbox",
    mixinStandardHelpOptions = true,
    description = {
      "Run bundled or configured external tools without manually extracting the portable package.",
      "Examples:",
      "  hict toolbox hictk --help",
      "  hict toolbox minimap2 --help",
      "  hict toolbox mm2-plus --help",
      "  hict toolbox seqkit --help",
      "  hict toolbox moddotplot --help",
      "  hict toolbox hict-moddotplot --version"
    }
  )
  static class Toolbox implements Callable<Integer> {
    @Override
    public Integer call() {
      printToolboxUsage(System.out);
      return 0;
    }
  }

  private static int runToolbox(final String[] args) {
    if (args.length == 0 || isHelpArgument(args[0])) {
      printToolboxUsage(System.out);
      return 0;
    }
    final var rawTool = args[0];
    final var tool = normalizeToolName(rawTool);
    final var manager = new ExternalToolchainManager();
    final var status = manager.inspect();
    final String command;
    try {
      command = switch (tool) {
      case "hictk" -> status.hictkCommand();
      case "minimap2" -> status.minimap2Command();
      case "mm2plus" -> {
        if (NativeCpuFeatures.supportsAvx512Core() && status.mm2PlusAvx512Command() != null && !status.mm2PlusAvx512Command().isBlank()) {
          yield status.mm2PlusAvx512Command();
        }
        if (status.mm2PlusAvx2Command() != null && !status.mm2PlusAvx2Command().isBlank()) {
          yield status.mm2PlusAvx2Command();
        }
        yield status.selectedDotplotAlignerCommand();
      }
      case "mm2plus-avx2" -> status.mm2PlusAvx2Command();
      case "mm2plus-avx512" -> status.mm2PlusAvx512Command();
      case "seqkit", "moddotplot", "hict-moddotplot" -> manager.requireSequenceCommand(tool).toString();
      default -> null;
      };
    } catch (Exception unavailable) {
      System.err.println("HiCT toolbox could not find '" + rawTool + "': " + userFacingMessage(unavailable));
      return 1;
    }
    if (command == null || command.isBlank()) {
      System.err.println("HiCT toolbox could not find a bundled or configured executable for '" + rawTool + "'.");
      System.err.println(status.summary());
      if (!status.limitations().isEmpty()) {
        System.err.println("Limitations: " + String.join("; ", status.limitations()));
      }
      printToolboxUsage(System.err);
      return 1;
    }
    printToolNotice(tool, command);
    final var commandLine = new ArrayList<String>(args.length);
    commandLine.add(command);
    commandLine.addAll(Arrays.asList(args).subList(1, args.length));
    try {
      final var prepared = Set.of("hictk", "minimap2", "mm2plus", "mm2plus-avx2", "mm2plus-avx512").contains(tool)
        ? ru.itmo.ctlab.hict.hict_server.handlers.conversion.BundledToolThreads.toolbox(commandLine, tool, System.err::println)
        : commandLine;
      final var process = new ProcessBuilder(prepared)
        .inheritIO()
        .start();
      return process.waitFor();
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      System.err.println("HiCT toolbox command was interrupted.");
      return 130;
    } catch (final Exception e) {
      System.err.println("HiCT toolbox could not run '" + rawTool + "': " + userFacingMessage(e));
      return 1;
    }
  }

  private static boolean isHelpArgument(final String arg) {
    return "-h".equals(arg) || "--help".equals(arg) || "help".equalsIgnoreCase(arg);
  }

  private static String normalizeToolName(final String raw) {
    final var value = raw == null ? "" : raw.trim().toLowerCase(Locale.ROOT);
    return switch (value) {
      case "mm2-plus", "mm2plus", "mm2-plus-auto" -> "mm2plus";
      case "mm2plus-avx2", "mm2-plus-avx2" -> "mm2plus-avx2";
      case "mm2plus-avx512", "mm2-plus-avx512" -> "mm2plus-avx512";
      default -> value;
    };
  }

  private static void printToolboxUsage(final java.io.PrintStream out) {
    out.println("HiCT toolbox");
    out.println();
    out.println("Usage:");
    out.println("  hict toolbox hictk <hictk arguments...>");
    out.println("  hict toolbox minimap2 <minimap2 arguments...>");
    out.println("  hict toolbox mm2-plus <mm2-plus arguments...>");
    out.println("  hict toolbox mm2-plus-avx2 <mm2-plus arguments...>");
    out.println("  hict toolbox mm2-plus-avx512 <mm2-plus arguments...>");
    out.println("  hict toolbox seqkit <SeqKit arguments...>");
    out.println("  hict toolbox moddotplot <upstream ModDotPlot arguments...>");
    out.println("  hict toolbox hict-moddotplot <--plan FILE | --version>");
    out.println();
    out.println("The command forwards all remaining arguments to the selected executable.");
    out.println("Supported commands default to allocated CPUs; HICT_HICTK_THREADS / HICT_ALIGNMENT_THREADS override auto (-1).");
    out.println("Explicit -t/--threads overrides the environment, bounded by the CPU/Slurm allocation.");
  }

  private static void printToolNotice(final String tool, final String command) {
    System.err.println("HiCT toolbox is launching " + command);
    switch (tool) {
      case "hictk" -> {
        System.err.println("hictk is bundled/configured as an optional .hic/.cool tool and is provided by its upstream authors under its own license.");
        System.err.println("Project: https://github.com/paulsengroup/hictk");
        System.err.println(AttributionInfo.HICTK.text());
      }
      case "minimap2" -> {
        System.err.println("minimap2 is bundled/configured as an optional alignment tool and is provided by its upstream authors under its own license.");
        System.err.println("Project: https://github.com/lh3/minimap2");
        System.err.println(AttributionInfo.MINIMAP2.text());
      }
      case "seqkit" -> {
        System.err.println("SeqKit is provided under the MIT license. Project: https://github.com/shenwei356/seqkit");
        System.err.println(AttributionInfo.SEQKIT.text());
      }
      case "moddotplot", "hict-moddotplot" -> {
        System.err.println("ModDotPlot and ntHash are provided under the MIT license. Project: https://github.com/marbl/ModDotPlot");
        System.err.println(AttributionInfo.MODDOTPLOT.text());
      }
      default -> {
        System.err.println("mm2-plus is bundled/configured as an optional alignment tool and is provided by its upstream authors under its own license.");
        System.err.println("Project: https://github.com/at-cg/mm2-plus");
        System.err.println(AttributionInfo.MM2_PLUS.text());
      }
    }
    System.err.println("Bundled license files, when available, are kept under toolchains/<platform>/share inside the portable package.");
    System.err.println();
  }

  @Command(
    name = "convert",
    mixinStandardHelpOptions = true,
    description = "Run file converters.",
    subcommands = {
      HictCli.HictToMcool.class,
      HictCli.McoolToHict.class,
      HictCli.HicToMcool.class,
      HictCli.HicToHict.class,
      HictCli.ScaffoldConvert.class,
      HictCli.ValidateAgp.class,
      HictCli.AnnotateAgp.class
    }
  )
  static class Convert implements Runnable {
    @Override
    public void run() {
      CommandLine.usage(this, System.out);
    }
  }

  @Command(name = "validate-agp", mixinStandardHelpOptions = true,
    description = "Validate AGP layout and optionally check the components against a FASTA.")
  static class ValidateAgp implements Callable<Integer> {
    @Option(names = "--agp", required = true) Path agp;
    @Option(names = "--fasta", description = "Check component names and coordinate bounds in this FASTA.") Path fasta;

    @Override public Integer call() throws Exception {
      try (final var reader = Files.newBufferedReader(agp)) {
        final var records = AGPProcessor.parseRecordsFromReader(reader);
        if (records.isEmpty()) throw new IllegalArgumentException("AGP contains no records: " + agp);
        if (fasta != null) ru.itmo.ctlab.hict.hict_library.assembly.FASTAProcessor.validateAgpComponents(fasta, records);
        System.out.println("Validated AGP: " + records.size() + " records, " + agp);
      }
      return 0;
    }
  }

  @Command(name = "annotate-agp", mixinStandardHelpOptions = true,
    description = "Restore HiCT component metadata after zoomify, verifying every Cooler chromosome layout first. Does not move pixels.")
  static class AnnotateAgp implements Callable<Integer> {
    @Option(names = "--agp", required = true) Path agp;
    @Option(names = "--input", required = true) Path input;

    @Override public Integer call() throws Exception {
      final List<AGPProcessor.AGPFileRecord> records;
      try (final var reader = Files.newBufferedReader(agp)) {
        records = AGPProcessor.parseRecordsFromReader(reader);
      }
      final var sizes = new LinkedHashMap<String, Long>();
      for (final var record : records) sizes.put(record.getScaffoldName(), record.getInterScaffoldEndIncl());
      if (sizes.isEmpty()) throw new IllegalArgumentException("AGP contains no records: " + agp);
      if (!Files.isRegularFile(input)) throw new IllegalArgumentException("Cooler file not found: " + input);
      HDF5LibraryInitializer.initializeHDF5Library();
      try (final var reader = HDF5Factory.openForReading(input.toFile())) {
        final var roots = reader.object().isGroup("/resolutions")
          ? reader.object().getGroupMembers("/resolutions").stream().map(r -> "/resolutions/" + r).toList()
          : List.of("");
        if (roots.isEmpty()) throw new IllegalArgumentException("Cooler contains no resolutions");
        for (final var root : roots) {
          if (!Arrays.equals(sizes.keySet().toArray(String[]::new), reader.string().readArray(root + "/chroms/name"))
            || !Arrays.equals(sizes.values().stream().mapToLong(Long::longValue).toArray(), reader.int64().readArray(root + "/chroms/length"))) {
            throw new IllegalArgumentException("Cooler chromosome order or lengths do not match AGP at " + root + "; refusing to attach misleading metadata.");
          }
        }
      }
      try (final var writer = HDF5Factory.open(input.toFile())) {
        HictToMcoolConverter.writeHictAgpComponentMetadata(
          writer, records, HDF5IntStorageFeatures.createDeflation(6));
      }
      System.out.println("Verified AGP chromosome layout and restored component metadata: " + input);
      return 0;
    }
  }

  abstract static class BaseConvert implements Callable<Integer> {
    private static final Pattern OVERALL_PROGRESS_PATTERN = Pattern.compile("Overall progress:\\s*(\\d+)%");
    private static final Pattern LOCAL_PROGRESS_PATTERN = Pattern.compile("^[^\\n]*:\\s*(\\d+)%\\s*\\(");

    @Option(names = {"-i", "--input"}, required = true, description = "Input file path.")
    Path input;

    @Option(names = {"-o", "--output"}, required = true, description = "Output file path.")
    Path output;

    @Option(
      names = "--resolutions",
      split = ",",
      description = "Comma-separated list of resolutions to export. Export defaults to the finest available resolution unless --all-resolutions is set."
    )
    List<Long> resolutions = new ArrayList<>();

    @Option(names = "--chunk-size", defaultValue = "8192", description = "HDF5 chunk size (default: 8192).")
    int chunkSize;

    @Option(names = "--compression", defaultValue = "6", description = "Compression level 0..9 (default: 6).")
    int compression;

    @Option(
      names = "--compression-algorithm",
      defaultValue = "DEFLATE",
      description = "Compression algorithm: ${COMPLETION-CANDIDATES} (default: ${DEFAULT-VALUE})."
    )
    ConversionOptions.CompressionAlgorithm compressionAlgorithm;


    @Option(
      names = "--parallelism",
      defaultValue = "-1",
      description = "Worker threads (-1 or 0 = HICT_CONVERSION_THREADS or automatic CPU/Slurm allocation)."
    )
    int parallelism;

    @Option(names = "--converter-engine", description = "Conversion engine: auto or legacy. Overrides HICT_CONVERTER_ENGINE.")
    String converterEngine;

    @Option(
      names = "--all-resolutions",
      arity = "0..1",
      fallbackValue = "true",
      converter = BooleanOptionConverter.class,
      defaultValue = "false",
      description = "Legacy export option. Direct .mcool export already includes every resolution."
    )
    boolean exportAllResolutions;

    @Option(
      names = "--build-resolution-pyramid",
      arity = "0..1",
      fallbackValue = "true",
      converter = BooleanOptionConverter.class,
      defaultValue = "true",
      negatable = true,
      description = "Build a hictk nice-step resolution pyramid when importing Cooler files (default: ${DEFAULT-VALUE})."
    )
    boolean buildResolutionPyramid;

    @Option(
      names = "--balance-input-coolers",
      arity = "0..1",
      fallbackValue = "true",
      converter = BooleanOptionConverter.class,
      defaultValue = "true",
      negatable = true,
      description = "Balance .cool/.mcool inputs with hictk before importing (default: ${DEFAULT-VALUE})."
    )
    boolean balanceInputCoolers;

    @Option(
      names = "--balance-exported-coolers",
      arity = "0..1",
      fallbackValue = "true",
      converter = BooleanOptionConverter.class,
      defaultValue = "true",
      negatable = true,
      description = "Legacy balancing switch for hictk exports. Use --balance or --rebalance for new exports."
    )
    boolean balanceExportedCoolers;

    @Option(names = "--approximate-rebin", arity = "0..1", fallbackValue = "true", converter = BooleanOptionConverter.class,
      description = "Opt in to sequence-overlap float64 Cooler rebinning for exact AGP cuts. Requires --apply-agp and --no-balance-exported-coolers.")
    boolean approximateRebin;

    @Option(
      names = "--export-mode",
      defaultValue = "AUTO",
      description = "Export mode for .hict.hdf5: direct (default) or hictk. Auto and internal are direct aliases."
    )
    ConversionOptions.ExportMode exportMode;

    @Option(names = "--base-resolution", description = "Stored resolution used for hictk rebuild or a single-resolution direct export.")
    Long baseResolution;

    @Option(names = "--balance", description = "Balancing for hictk rebuild: ice (default), scale, vc or none.")
    ConversionOptions.Balancing balancing;

    @Option(names = "--rebalance", description = "Run ICE on every resolution after direct export.")
    boolean rebalanceDirect;

    @Option(names = "--memory-limit-bytes", description = "Override the contact map export memory budget.")
    Long exportMemoryBytes;

    ConversionOptions toOptions(String agpPath, boolean applyAgp) {
      return toOptions(input, output, agpPath, applyAgp);
    }

    ConversionOptions toOptions(final @NotNull Path inputPath,
                                final @NotNull Path outputPath,
                                final String agpPath,
                                final boolean applyAgp) {
      if (approximateRebin && !(this instanceof HictToMcool))
        throw new IllegalArgumentException("Approximate rebinning is available only for hict-to-mcool export");
      return new ConversionOptions(
        inputPath,
        outputPath,
        resolutions,
        chunkSize,
        compression,
        compressionAlgorithm,
        agpPath,
        applyAgp,
        parallelism,
        exportAllResolutions,
        buildResolutionPyramid,
        balanceInputCoolers,
        balanceExportedCoolers,
        exportMode,
        approximateRebin,
        converterEngine == null ? null : ConversionOptions.Engine.parse(converterEngine),
        new ConversionOptions.ExportSettings(baseResolution,
          exportMode == ConversionOptions.ExportMode.HICTK ? resolutions : List.of(), balancing, rebalanceDirect, exportMemoryBytes)
      );
    }

    Consumer<String> stdoutLogger() {
      final boolean verboseEnabled = Boolean.parseBoolean(System.getProperty("HICT_VERBOSE", "false"));
      final Map<String, Integer> lastLocalProgressByPhase = new HashMap<>();
      final Map<String, Integer> lastOverallProgressByPhase = new HashMap<>();
      final Map<String, Long> lastLocalProgressLogNanosByPhase = new HashMap<>();
      final Map<String, Long> lastOverallProgressLogNanosByPhase = new HashMap<>();
      return message -> {
        synchronized (System.out) {
          final var overall = OVERALL_PROGRESS_PATTERN.matcher(message);
          final var local = LOCAL_PROGRESS_PATTERN.matcher(message);
          if (verboseEnabled && overall.find()) {
            System.out.println("[TOTAL " + overall.group(1) + "%] " + message);
          } else if (verboseEnabled && local.find()) {
            System.out.println("[LOCAL " + local.group(1) + "%] " + message);
          } else if (verboseEnabled) {
            System.out.println(message);
          } else {
            final var overallForDefault = OVERALL_PROGRESS_PATTERN.matcher(message);
            final var localForDefault = LOCAL_PROGRESS_PATTERN.matcher(message);
            if (overallForDefault.find()) {
              final int percent = Integer.parseInt(overallForDefault.group(1));
              final var phase = progressPhaseKey(message);
              final int previous = lastOverallProgressByPhase.getOrDefault(phase, -1);
              final long nowNanos = System.nanoTime();
              final long lastPrinted = lastOverallProgressLogNanosByPhase.getOrDefault(phase, 0L);
              if (percent != previous || nowNanos - lastPrinted >= PROGRESS_REPEAT_INTERVAL_NANOS) {
                lastOverallProgressByPhase.put(phase, percent);
                lastOverallProgressLogNanosByPhase.put(phase, nowNanos);
                System.out.println("[TOTAL " + percent + "%] " + message);
              } else {
                return;
              }
            } else if (localForDefault.find()) {
              final int percent = Integer.parseInt(localForDefault.group(1));
              final var phase = progressPhaseKey(message);
              final int previous = lastLocalProgressByPhase.getOrDefault(phase, -1);
              final long nowNanos = System.nanoTime();
              final long lastPrinted = lastLocalProgressLogNanosByPhase.getOrDefault(phase, 0L);
              if (percent != previous || nowNanos - lastPrinted >= PROGRESS_REPEAT_INTERVAL_NANOS) {
                lastLocalProgressByPhase.put(phase, percent);
                lastLocalProgressLogNanosByPhase.put(phase, nowNanos);
                System.out.println("[LOCAL " + percent + "%] " + message);
              } else {
                return;
              }
            } else if (isImportantConversionMessage(message)) {
              System.out.println(message);
            } else {
              return;
            }
          }
          System.out.flush();
        }
      };
    }

    private static @NotNull String progressPhaseKey(final @NotNull String message) {
      final int phaseStart = message.startsWith("IMPORT: ") ? "IMPORT: ".length() : 0;
      final int colonIndex = message.indexOf(':', phaseStart);
      return colonIndex > phaseStart ? message.substring(phaseStart, colonIndex) : message;
    }

    private static boolean isImportantConversionMessage(final @NotNull String message) {
      return message.startsWith("HICT_")
        || message.startsWith("WARNING:")
        || message.startsWith("ERROR:")
        || message.startsWith("Converting ")
        || message.startsWith("Preparing ")
        || message.startsWith("Applied AGP ")
        || message.startsWith("Applied assembly ")
        || message.startsWith("HiCT native processing:")
        || message.startsWith("HiCT tool threads:")
        || message.startsWith("HiCT tool command:")
        || message.startsWith("HiCT tool limitation:")
        || message.startsWith("hictk-assisted export resources:")
        || message.startsWith("Using HiCT -> Cooler temporary directory:")
        || message.startsWith("HiCT export COO sort batch size=")
        || message.startsWith("Clamped HiCT export COO sort batch size")
        || message.startsWith("Ignoring invalid HiCT export COO sort batch size")
        || message.startsWith("Clamped HiCT export COO merge fan-in")
        || message.startsWith("Ignoring invalid HiCT export COO merge fan-in")
        || message.startsWith("COO sort batch size=")
        || message.startsWith("Merging ")
        || message.startsWith("COO merge pass ")
        || message.startsWith("Merged sorted COO records complete:")
        || message.matches("Resolution \\d+ .*: \\d+% .*")
        || message.startsWith("Running hictk")
        || message.startsWith("Skipping hictk")
        || message.startsWith("Finished ")
        || message.startsWith("Created ")
        || message.contains("memory budget=")
        || message.contains("workers=")
        || message.contains("sortBatchSize=");
    }

    void initializeHdf5() {
      HDF5LibraryInitializer.initializeHDF5Library();
    }

    HictkConversionPipeline hictkPipeline() {
      return new HictkConversionPipeline(new ExternalToolchainManager());
    }
  }

  @Command(
    name = "scaffold",
    mixinStandardHelpOptions = true,
    description = "Convert supported Hi-C formats while applying an optional AGP/.assembly scaffolding layout."
  )
  static class ScaffoldConvert extends BaseConvert {
    @Option(names = {"--assembly", "--agp"}, description = "Optional AGP or Juicebox .assembly layout to apply.")
    Path assemblyPath;

    @Option(names = "--fasta", description = "Optional source FASTA. Accepted for workflow compatibility; used by formats that need it in future extensions.")
    Path fastaPath;

    @Option(names = "--bin-table", description = "Bin table for Hi-C Pro .matrix or generic COO hictk load inputs.")
    Path binTablePath;

    @Option(names = "--chrom-sizes", description = "Chrom sizes file for BEDPE/bedGraph2/validPairs hictk load inputs.")
    Path chromSizesPath;

    @Option(names = "--bin-size", description = "Bin size for BEDPE/bedGraph2/validPairs hictk load inputs.")
    Long binSize;

    @Option(names = "--one-based", arity = "0..1", fallbackValue = "true", converter = BooleanOptionConverter.class, description = "Treat hictk-load input coordinates as 1-based.")
    boolean oneBased;

    @Option(names = "--count-as-float", arity = "0..1", fallbackValue = "true", converter = BooleanOptionConverter.class, description = "Load hictk text counts as floating-point values.")
    boolean countAsFloat;

    @Option(names = "--keep-intermediate", arity = "0..1", fallbackValue = "true", converter = BooleanOptionConverter.class, defaultValue = "false", description = "Keep temporary staged files for debugging.")
    boolean keepIntermediate;

    @Override
    public Integer call() throws Exception {
      initializeHdf5();
      final var logger = stdoutLogger();
      if (fastaPath != null) {
        logger.accept("FASTA was provided for scaffold conversion: " + fastaPath + " (currently only formats requiring FASTA consume it directly).");
      }
      if (ConversionDirection.isHictFilename(input)) {
        convertFromHict(input, output, logger);
      } else if (ConversionDirection.isCoolerFilename(input)) {
        convertFromCooler(input, output, logger);
      } else if (ConversionDirection.isHicFilename(input)) {
        convertFromHic(input, output, logger);
      } else if (ConversionDirection.isHictkLoadFilename(input)) {
        convertFromHictkLoad(input, output, logger);
      } else {
        throw new IllegalArgumentException("Unsupported scaffold conversion input format: " + input.getFileName());
      }
      return 0;
    }

    private void convertFromHict(final @NotNull Path source,
                                 final @NotNull Path target,
                                 final @NotNull Consumer<String> logger) throws Exception {
      if (ConversionDirection.isCoolerFilename(target)) {
        exportHictToCooler(source, target, assemblyPath, assemblyPath != null, logger);
        return;
      }
      if (ConversionDirection.isHictFilename(target)) {
        if (assemblyPath == null) {
          Files.copy(source, target, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
          logger.accept("Copied HiCT file without assembly transform: " + target);
          return;
        }
        withTempDirectory(target, tempDir -> {
          final var stagedCooler = tempDir.resolve("scaffolded.mcool");
          exportHictToCooler(source, stagedCooler, assemblyPath, true, logger);
          importCoolerToHict(stagedCooler, target, null, logger);
        });
        return;
      }
      throw new IllegalArgumentException("Scaffold output must be .hict.hdf5, .cool, or .mcool, got " + target.getFileName());
    }

    private void convertFromCooler(final @NotNull Path source,
                                   final @NotNull Path target,
                                   final @NotNull Consumer<String> logger) throws Exception {
      if (ConversionDirection.isHictFilename(target)) {
        importCoolerToHict(source, target, assemblyPath, logger);
        return;
      }
      if (ConversionDirection.isCoolerFilename(target)) {
        withTempDirectory(target, tempDir -> {
          final var stagedHict = tempDir.resolve("scaffolded.hict.hdf5");
          importCoolerToHict(source, stagedHict, assemblyPath, logger);
          exportHictToCooler(stagedHict, target, null, false, logger);
        });
        return;
      }
      throw new IllegalArgumentException("Scaffold output must be .hict.hdf5, .cool, or .mcool, got " + target.getFileName());
    }

    private void convertFromHic(final @NotNull Path source,
                                final @NotNull Path target,
                                final @NotNull Consumer<String> logger) throws Exception {
      if (ConversionDirection.isHictFilename(target)) {
        convertHicToHict(source, target, logger);
        return;
      }
      if (ConversionDirection.isCoolerFilename(target)) {
        withTempDirectory(target, tempDir -> {
          final var stagedHict = tempDir.resolve("scaffolded.hict.hdf5");
          convertHicToHict(source, stagedHict, logger);
          exportHictToCooler(stagedHict, target, null, false, logger);
        });
        return;
      }
      throw new IllegalArgumentException("Scaffold output must be .hict.hdf5, .cool, or .mcool, got " + target.getFileName());
    }

    private void convertFromHictkLoad(final @NotNull Path source,
                                      final @NotNull Path target,
                                      final @NotNull Consumer<String> logger) throws Exception {
      if (ConversionDirection.isHictFilename(target) && assemblyPath == null) {
        loadTextToHict(source, target, logger);
        return;
      }
      if (!ConversionDirection.isHictFilename(target) && !ConversionDirection.isCoolerFilename(target)) {
        throw new IllegalArgumentException("Scaffold output must be .hict.hdf5, .cool, or .mcool, got " + target.getFileName());
      }
      withTempDirectory(target, tempDir -> {
        final var stagedHict = tempDir.resolve("loaded.hict.hdf5");
        loadTextToHict(source, stagedHict, logger);
        if (ConversionDirection.isHictFilename(target)) {
          final var stagedCooler = tempDir.resolve("scaffolded.mcool");
          exportHictToCooler(stagedHict, stagedCooler, assemblyPath, assemblyPath != null, logger);
          importCoolerToHict(stagedCooler, target, null, logger);
        } else {
          exportHictToCooler(stagedHict, target, assemblyPath, assemblyPath != null, logger);
        }
      });
    }

    private void importCoolerToHict(final @NotNull Path source,
                                    final @NotNull Path target,
                                    final Path layoutPath,
                                    final @NotNull Consumer<String> logger) throws Exception {
      final var importOptions = toOptions(
        source,
        target,
        layoutPath == null ? ConversionOptions.NO_AGP : layoutPath.toString(),
        false
      );
      if (importOptions.buildResolutionPyramid() || importOptions.balanceInputCoolers()) {
        final var pipeline = hictkPipeline();
        final var toolchain = pipeline.requireToolchain();
        pipeline.convertCoolerToHictWithPyramid(importOptions, toolchain, logger, process -> {
        }, () -> false);
      } else {
        new McoolToHictConverter().convert(importOptions, logger);
      }
    }

    private void exportHictToCooler(final @NotNull Path source,
                                    final @NotNull Path target,
                                    final Path layoutPath,
                                    final boolean applyLayout,
                                    final @NotNull Consumer<String> logger) throws Exception {
      final var exportOptions = toOptions(
        source,
        target,
        layoutPath == null ? ConversionOptions.NO_AGP : layoutPath.toString(),
        applyLayout
      );
      new HictToMcoolExportPipeline(new ExternalToolchainManager()).convert(exportOptions, logger);
    }

    private void convertHicToHict(final @NotNull Path source,
                                  final @NotNull Path target,
                                  final @NotNull Consumer<String> logger) throws Exception {
      final var pipeline = hictkPipeline();
      final var toolchain = pipeline.requireToolchain();
      pipeline.convert(
        ConversionDirection.HIC_TO_HICT,
        toOptions(source, target, assemblyPath == null ? ConversionOptions.NO_AGP : assemblyPath.toString(), false),
        toolchain,
        logger,
        process -> {
        },
        () -> false
      );
    }

    private void loadTextToHict(final @NotNull Path source,
                                final @NotNull Path target,
                                final @NotNull Consumer<String> logger) throws Exception {
      final var direction = ConversionDirection.defaultForSource(source);
      if (!direction.requiresHictkLoadToolchain()) {
        throw new IllegalArgumentException("Input is not a hictk-loadable text matrix: " + source.getFileName());
      }
      final var pipeline = hictkPipeline();
      final var toolchain = pipeline.requireToolchain();
      pipeline.convert(
        direction,
        toOptions(source, target, ConversionOptions.NO_AGP, false),
        toolchain,
        logger,
        process -> {
        },
        () -> false,
        new HictkLoadOptions(binTablePath, chromSizesPath, binSize, oneBased, countAsFloat)
      );
    }

    private void withTempDirectory(final @NotNull Path target,
                                   final @NotNull TempDirectoryAction action) throws Exception {
      final var parent = target.toAbsolutePath().getParent();
      final var tempParent = parent == null ? Path.of(".").toAbsolutePath() : parent;
      final var tempDir = Files.createTempDirectory(tempParent, ".hict-scaffold-");
      try {
        action.run(tempDir);
      } finally {
        if (keepIntermediate) {
          System.out.println("Kept scaffold conversion temporary directory: " + tempDir);
        } else {
          deleteRecursively(tempDir);
        }
      }
    }

    private static void deleteRecursively(final @NotNull Path path) throws IOException {
      if (!Files.exists(path)) {
        return;
      }
      try (final var paths = Files.walk(path)) {
        final var toDelete = paths.sorted(Comparator.reverseOrder()).toList();
        for (final var item : toDelete) {
          Files.deleteIfExists(item);
        }
      }
    }

    @FunctionalInterface
    private interface TempDirectoryAction {
      void run(@NotNull Path tempDir) throws Exception;
    }
  }

  @Command(
    name = "hict-to-mcool",
    mixinStandardHelpOptions = true,
    description = "Convert .hict.hdf5 to multi-resolution .mcool or single-resolution .cool."
  )
  static class HictToMcool extends BaseConvert {
    @Option(names = "--agp", description = "AGP file path (optional).")
    String agpPath = ConversionOptions.NO_AGP;

    @Option(names = "--apply-agp", arity = "0..1", fallbackValue = "true", converter = BooleanOptionConverter.class, description = "Apply AGP before export.")
    boolean applyAgp;

    @Override
    public Integer call() throws Exception {
      initializeHdf5();
      new HictToMcoolExportPipeline(new ExternalToolchainManager())
        .convert(toOptions(agpPath, applyAgp), stdoutLogger());
      return 0;
    }
  }

  @Command(
    name = "mcool-to-hict",
    mixinStandardHelpOptions = true,
    description = "Convert .mcool to .hict.hdf5."
  )
  static class McoolToHict extends BaseConvert {
    @Override
    public Integer call() throws Exception {
      initializeHdf5();
      final var options = toOptions(ConversionOptions.NO_AGP, false);
      if (options.buildResolutionPyramid() || options.balanceInputCoolers()) {
        final var pipeline = hictkPipeline();
        final var toolchain = pipeline.requireToolchain();
        pipeline.convertCoolerToHictWithPyramid(
          options,
          toolchain,
          stdoutLogger(),
          process -> {
          },
          () -> false
        );
      } else {
        new McoolToHictConverter().convert(options, stdoutLogger());
      }
      return 0;
    }
  }

  @Command(
    name = "hic-to-mcool",
    mixinStandardHelpOptions = true,
    description = "Convert .hic to balanced .mcool through the external hictk pipeline."
  )
  static class HicToMcool extends BaseConvert {
    @Override
    public Integer call() throws Exception {
      final var pipeline = hictkPipeline();
      final var toolchain = pipeline.requireToolchain();
      pipeline.convert(
        ConversionDirection.HIC_TO_MCOOL,
        toOptions(ConversionOptions.NO_AGP, false),
        toolchain,
        stdoutLogger(),
        process -> {
        },
        () -> false
      );
      return 0;
    }
  }

  @Command(
    name = "hic-to-hict",
    mixinStandardHelpOptions = true,
    description = "Convert .hic to .hict.hdf5 through the external hictk pipeline."
  )
  static class HicToHict extends BaseConvert {
    @Override
    public Integer call() throws Exception {
      initializeHdf5();
      final var pipeline = hictkPipeline();
      final var toolchain = pipeline.requireToolchain();
      pipeline.convert(
        ConversionDirection.HIC_TO_HICT,
        toOptions(ConversionOptions.NO_AGP, false),
        toolchain,
        stdoutLogger(),
        process -> {
        },
        () -> false
      );
      return 0;
    }
  }
}
