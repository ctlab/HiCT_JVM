/*
 * MIT License
 *
 * Copyright (c) 2021-2026. Aleksandr Serdiukov, Anton Zamyatin, Aleksandr Sinitsyn, Vitalii Dravgelis, Zakhar Lobanov, Nikita Zheleznov, Pavel Avdeyev, Nikolay Cherkasov and Computer Technologies Laboratory ITMO University team.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */

package ru.itmo.ctlab.hict.hict_server.launcher;

import ru.itmo.ctlab.hict.hict_server.network.TlsTrust;
import com.formdev.flatlaf.ui.FlatEmptyBorder;
import com.formdev.flatlaf.util.UIScale;

import ru.itmo.ctlab.hict.hict_server.util.WindowsPaths;
import ru.itmo.ctlab.hict.hict_server.launcher.core.BrowserBundles;
import ru.itmo.ctlab.hict.hict_server.launcher.core.BrowserBundles.Bundle;
import ru.itmo.ctlab.hict.hict_server.launcher.core.LauncherSettingsStore;
import ru.itmo.ctlab.hict.hict_server.launcher.core.LauncherDpi;
import ru.itmo.ctlab.hict.hict_server.launcher.core.NativeBackends;
import ru.itmo.ctlab.hict.hict_server.launcher.core.ServerProcess;
import ru.itmo.ctlab.hict.hict_server.launcher.core.WindowsShell;
import ru.itmo.ctlab.hict.hict_server.launcher.core.ServerProcess.SessionStatus;
import ru.itmo.ctlab.hict.hict_server.launcher.update.LauncherUpdates;
import ru.itmo.ctlab.hict.hict_server.launcher.update.LauncherUpdateUi;
import ru.itmo.ctlab.hict.hict_server.launcher.update.UpdateClient;
import ru.itmo.ctlab.hict.hict_server.launcher.install.InstallationDialogs;
import ru.itmo.ctlab.hict.hict_server.launcher.install.LauncherInstallation;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.FormBuilder;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.LauncherIcon;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.LauncherSizing;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.PathField;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.ScrollableWidthPanel;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.Theme;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.WrappedText;
import ru.itmo.ctlab.hict.hict_server.launcher.settings.SettingsCatalog;
import ru.itmo.ctlab.hict.hict_server.launcher.settings.SettingsPanel;
import ru.itmo.ctlab.hict.hict_server.launcher.settings.SettingsPanel.Choice;
import ru.itmo.ctlab.hict.hict_server.launcher.settings.SettingDescriptor;
import ru.itmo.ctlab.hict.hict_server.launcher.settings.ToolVersionProbe;
import ru.itmo.ctlab.hict.hict_server.launcher.settings.PerformancePresets;
import ru.itmo.ctlab.hict.hict_server.info.AttributionInfo;
import ru.itmo.ctlab.hict.hict_server.tools.HictCli;
import ru.itmo.ctlab.hict.hict_library.nativeprocessing.NativeCpuFeatures;

import javax.swing.BorderFactory;
import javax.swing.AbstractAction;
import javax.swing.JComboBox;
import javax.swing.JComponent;
import javax.swing.KeyStroke;
import javax.swing.BoxLayout;
import javax.swing.JButton;
import javax.swing.JDialog;
import javax.swing.JCheckBox;
import javax.swing.JFileChooser;
import javax.swing.JFrame;
import javax.swing.JLabel;
import javax.swing.JOptionPane;
import javax.swing.JPanel;
import javax.swing.JPopupMenu;
import javax.swing.JMenuItem;
import javax.swing.JProgressBar;
import javax.swing.JTabbedPane;
import javax.swing.JTextArea;
import javax.swing.JTextField;
import javax.swing.SwingConstants;
import javax.swing.SwingUtilities;
import javax.swing.Timer;
import javax.swing.UIManager;
import javax.swing.WindowConstants;
import javax.swing.event.DocumentEvent;
import javax.swing.event.DocumentListener;
import javax.imageio.ImageIO;
import java.awt.BorderLayout;
import java.awt.Color;
import java.awt.Component;
import java.awt.Cursor;
import java.awt.Desktop;
import java.awt.Dimension;
import java.awt.FlowLayout;
import java.awt.Font;
import java.awt.Image;
import java.awt.HeadlessException;
import java.awt.Insets;
import java.awt.Taskbar;
import java.awt.datatransfer.StringSelection;
import java.awt.event.ActionEvent;
import java.awt.event.KeyEvent;
import java.awt.event.WindowAdapter;
import java.awt.event.WindowEvent;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.UnknownHostException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public final class HictLauncherGui {
  private HictLauncherGui() {
  }

  public static void launchAndBlock() throws InterruptedException {
    launchAndBlock(false);
  }

  public static void launchAndBlock(boolean uninstallRequested) throws InterruptedException {
    LauncherSizing.setSystemTextScale(LauncherDpi.windowsTextScale());
    final var closed = new CountDownLatch(1);
    SwingUtilities.invokeLater(() -> new LauncherWindow(closed, uninstallRequested).showWindow());
    closed.await();
  }

  private record BrowserBundle(String name, String engine, int priority, Path root, Path executable, List<String> arguments) {
    Bundle bundle() {
      return new Bundle(name, engine, priority, root, executable, arguments);
    }
  }

  private enum BrowserMode {
    SYSTEM("system", "System browser"),
    TAURI("tauri", "HiCT window (Tauri)"),
    ELECTRON("electron", "Electron");

    private final String wireName;
    private final String label;

    BrowserMode(final String wireName, final String label) {
      this.wireName = wireName;
      this.label = label;
    }

    private static BrowserMode fromWireName(final String value) {
      if (value == null || value.isBlank()) {
        return SYSTEM;
      }
      final var normalized = value.trim().toLowerCase(Locale.ROOT);
      for (final var mode : values()) {
        if (mode.wireName.equals(normalized)) {
          return mode;
        }
      }
      return SYSTEM;
    }
  }

  private enum NativeProcessingMode {
    JAVA("java", "Java fallback"),
    SSE2("generic", "Native Generic"),
    AVX2("avx2", "Native AVX2"),
    AVX512("avx512", "Native AVX-512");

    private final String wireName;
    private final String label;

    NativeProcessingMode(final String wireName, final String label) {
      this.wireName = wireName;
      this.label = label;
    }

    private static NativeProcessingMode fromWireName(final String value) {
      if (value == null || value.isBlank()) {
        return JAVA;
      }
      final var normalized = value.trim().toLowerCase(Locale.ROOT);
      if ("baseline".equals(normalized) || "sse2".equals(normalized) || "generic".equals(normalized) || "x86_64-v3".equals(normalized)) {
        return SSE2;
      }
      for (final var mode : values()) {
        if (mode.wireName.equals(normalized)) {
          return mode;
        }
      }
      return JAVA;
    }
  }

  static String unexpectedExitMessage(int exitCode, boolean ready) {
    if (!ready) return "HiCT stopped before it was ready. See the log below for the reason.";
    return exitCode == 0 ? null : "Stopped unexpectedly (exit " + exitCode + "). See log.";
  }

  static final class LauncherWindow {
    private static final DateTimeFormatter LOG_TIME_FORMAT = DateTimeFormatter.ofPattern("HH:mm:ss");
    private static final int MAX_LOG_CHARS = 200_000;
    private static final String[] LOG_LEVELS = {"ERROR", "WARN", "INFO", "DEBUG", "TRACE"};
    private static final String SETTINGS_APP_VERSION_KEY = "launcherSettings.appVersion";
    private static final Set<String> VERSION_SCOPED_SETTING_KEYS = Set.of(
      "WEBUI_ROOT",
      "HICT_TOOLCHAIN_DIR"
    );
    private static final Set<String> TOOLCHAIN_EXECUTABLE_SETTING_KEYS = Set.of(
      "HICT_HICTK_BIN",
      "HICT_MINIMAP2_BIN",
      "HICT_MM2PLUS_AVX2_BIN",
      "HICT_MM2PLUS_AVX512_BIN",
      "HICT_COOLER_BIN",
      "HICT_PYTHON_BIN"
    );

    private static final List<SettingDescriptor> ENVIRONMENT_SETTINGS = SettingsCatalog.descriptors().stream()
      .filter(SettingDescriptor::isEnvironmentSetting).toList();

    private final CountDownLatch closed;
    private final boolean uninstallRequested;
    private final Path appHome;
    private final LauncherInstallation installation;
    private final Path jarPath;
    private final String launcherVersion;
    private final Path browserPayloadRoot;
    private final List<Bundle> browserBundles;
    private final List<Process> browserProcesses;
    private final HttpClient httpClient;
    private final ExecutorService backgroundExecutor;
    private final Map<String, JTextField> fields = new LinkedHashMap<>();
    private final Properties settings = new Properties();

    private JFrame frame;
    private InstallationDialogs installationDialogs;
    private JDialog settingsWindow;
    private final ToolVersionProbe toolVersionProbe = new ToolVersionProbe();
    private NativeProcessingMode nativeProcessingMode;
    private boolean openAfterStart;
    private String logLevel;
    private JComboBox<String> logVerbosity;
    private boolean reflectingLogLevel;
    private JPanel mapsRow;
    private JPanel addressRow;
    private WrappedText runningDetails;
    private String displayedMap;
    private JDialog logWindow;
    private Float previewLauncherSize;
    private boolean runningReady;
    private volatile SessionStatus sessionStatus = SessionStatus.EMPTY;
    private volatile java.time.Instant lastAutosave;
    private JPanel statusCards;
    private JPanel launcherBody;
    private JPanel launcherUpdateBanner;
    private JPanel primaryControlRow;
    private JPanel folderActions;
    private JPanel normalStatus;
    private JPanel crashRecovery;
    private JLabel crashTitle;
    private WrappedText crashDetails;

    private JTextArea logArea;
    private JLabel statusLabel;
    private JButton openDataFolderButton;
    private JButton openProgramFolderButton;
    private JProgressBar startProgress;
    private PathField dataFolderPath;
    private JCheckBox followLogCheckbox;
    private JButton webUiLinkButton;
    private JButton startButton;
    private JButton stopButton;
    private Timer statusTimer;
    private Timer updateStartupDeadline;
    private volatile boolean pendingUpdateStart;
    private boolean pendingPortableUpdate;
    private LauncherUpdateUi updateUi;
    private volatile boolean resumePromptShown;
    private volatile boolean restartServerAfterUpdateFailure;
    private volatile Process serverProcess;
    private String serverShutdownToken;
    private URI serverShutdownUri;
    private volatile boolean closing;
    private volatile Integer lastExitCode;
    private volatile Process readyProcess;
    private volatile boolean exitedBeforeReady;
    private volatile boolean stopRequested;
    private String settingsMigrationNotice = "";

    LauncherWindow(final CountDownLatch closed) {
      this(closed, false);
    }

    LauncherWindow(final CountDownLatch closed, boolean uninstallRequested) {
      this.closed = closed;
      this.uninstallRequested = uninstallRequested;
      this.appHome = detectAppHome();
      this.installation = new LauncherInstallation(this.appHome);
      this.jarPath = detectJarPath(this.appHome);
      this.launcherVersion = detectLauncherVersion(this.appHome);
      this.browserPayloadRoot = detectBrowserPayloadRoot(this.appHome);
      this.browserBundles = BrowserBundles.detectBrowserBundles(this.browserPayloadRoot);
      this.browserProcesses = new CopyOnWriteArrayList<>();
      this.httpClient = TlsTrust.httpClient(TlsTrust.Mode.BUNDLED)
        .connectTimeout(Duration.ofMillis(600))
        .build();
      this.backgroundExecutor = Executors.newCachedThreadPool(runnable -> {
        final var thread = new Thread(runnable, "hict-launcher-worker");
        thread.setDaemon(true);
        return thread;
      });
      loadSettings();
      for (SettingDescriptor descriptor : ENVIRONMENT_SETTINGS) {
        this.fields.put(descriptor.key(), new JTextField(resolveInitialValue(descriptor)));
      }
      this.openAfterStart = getBooleanSetting("openAfterStart", true);
      this.logLevel = LOG_LEVELS[resolveInitialLogLevelIndex()];
      this.nativeProcessingMode = resolveInitialNativeProcessingMode();
    }

    void showWindow() {
      WindowsShell.identifyLauncher(this.appHome);
      Theme.fromSetting(this.settings.getProperty("theme")).apply();
      LauncherSizing.initializeDesktopScale();
      LauncherSizing.apply(preferredLauncherSize());

      this.frame = new JFrame("HiCT Launcher");
      applyWindowIcons(this.frame);
      this.frame.setDefaultCloseOperation(WindowConstants.DO_NOTHING_ON_CLOSE);
      this.installationDialogs = new InstallationDialogs(this.frame, this.installation,
        () -> safeNormalizePath(getFieldValue("DATA_DIR")), this::suggestedPortableDataDirectory,
        this::chooseInstallationData, () -> !isProcessAlive(), () -> shutdownAndClose(false));
      this.updateUi = createUpdateUi();
      this.frame.setContentPane(createMainPanel());
      configureShortcuts();
      this.frame.addWindowListener(new WindowAdapter() {
        @Override
        public void windowOpened(final WindowEvent e) {
          fitMainWindow(true);
        }

        @Override
        public void windowClosing(final WindowEvent e) {
          requestStop(true);
        }
      });

      updateStatusLabels(false);
      this.statusTimer = new Timer(1_000, ignored -> pollStatusInBackground());
      this.statusTimer.setInitialDelay(0);
      this.statusTimer.start();

      LauncherSizing.fitMainWindow(this.frame, preferredLauncherSize(), true);
      this.frame.setVisible(true);
      appendLauncherLog("Launcher ready. DATA_DIR=" + getFieldValue("DATA_DIR"));
      final var portableNotice = firstNonBlank(System.getenv("HICT_PORTABLE_NOTICE"));
      if (portableNotice != null) {
        appendLauncherLog("Portable runtime notice: " + portableNotice);
      }
      if (!this.settingsMigrationNotice.isBlank()) {
        appendLauncherLog(this.settingsMigrationNotice);
        JOptionPane.showMessageDialog(
          this.frame,
          this.settingsMigrationNotice,
          "HiCT Launcher",
          JOptionPane.INFORMATION_MESSAGE
        );
      }
      appendLauncherLog("Native processing options: " + nativeProcessingStatusText());
      if (this.browserBundles.isEmpty()) {
        appendLauncherLog("No bundled browser payload was found; the system browser will be used.");
      } else {
        appendLauncherLog("Bundled browsers detected: " + BrowserBundles.browserBundleNames(this.browserBundles));
      }
      this.installationDialogs.opened(this.uninstallRequested);
      beginPendingUpdateStart();
      if (!this.uninstallRequested) this.updateUi.opened();
    }

    LauncherUpdateUi createUpdateUi() {
      return new LauncherUpdateUi(this.frame, this.launcherVersion, this.installation, new LauncherUpdateUi.Host() {
        @Override public UpdateClient.Channel channel() {
          return "development".equals(settings.getProperty("updateChannel", defaultUpdateChannel()))
            ? UpdateClient.Channel.DEVELOPMENT : UpdateClient.Channel.STABLE;
        }

        @Override public boolean checkOnStart() { return getBooleanSetting("updateCheckOnStart", true); }
        @Override public boolean verifyUpdateSignatures() { return getBooleanSetting("verifyUpdateSignatures", true); }
        @Override public TlsTrust.Mode certificateMode() { return TlsTrust.parse(getFieldValue(TlsTrust.ENVIRONMENT_KEY)); }
        @Override public boolean mapOpen() { return isProcessAlive() && sessionStatus.filename() != null; }
        @Override public Path dataDirectory() { return safeNormalizePath(getFieldValue("DATA_DIR")); }
        @Override public void log(String message) { appendLauncherLog(message); }
        @Override public void layoutChanged() { fitMainWindow(false); }

        @Override public void stopForRestart(boolean save) throws IOException, InterruptedException {
          var process = serverProcess;
          restartServerAfterUpdateFailure = false;
          if (process == null || !process.isAlive()) return;
          if (save) {
            new LauncherUpdates(installation).saveOpenSession(httpClient, URI.create(apiUrl("/version")));
          }
          if (serverProcess != process) throw new IOException("The running HiCT server changed. Please try again.");
          stopRequested = true;
          try {
            ServerProcess.stopForUpdate(process, httpClient, serverShutdownUri, serverShutdownToken, this::log);
          } catch (IOException | InterruptedException failure) {
            stopRequested = false;
            throw failure;
          }
          stopBundledBrowsers("before restarting HiCT");
          if (serverProcess == process) serverProcess = null;
          restartServerAfterUpdateFailure = true;
        }

        @Override public void restartFailed() {
          if (restartServerAfterUpdateFailure) {
            restartServerAfterUpdateFailure = false;
            startHiCT();
          }
        }

        @Override public void closeAfterHandoff() {
          if (settingsWindow != null) settingsWindow.dispose();
          shutdownAndClose(false);
        }

        @Override public void browse(URI uri) {
          try {
            openSystemBrowser(uri.toString());
          } catch (IOException failure) {
            showError("Could not open the HiCT release page", failure);
          }
        }

        @Override public void open(Path path) {
          try {
            if (!Files.isRegularFile(path)) throw new IOException("No startup log was saved.");
            Desktop.getDesktop().open(path.toFile());
          } catch (IOException | RuntimeException failure) {
            showError("Could not open the update log", failure);
          }
        }
      });
    }

    private String defaultUpdateChannel() {
      return this.launcherVersion.matches("[0-9]+\\.[0-9]+\\.[0-9]+-ci1-[0-9a-f]{7}") ? "development" : "stable";
    }

    private void beginPendingUpdateStart() {
      var updates = new LauncherUpdates(this.installation);
      try {
        this.pendingPortableUpdate = this.installation.isPortableUpdate(this.launcherVersion);
        if (!this.pendingPortableUpdate && !updates.pendingLaunch(this.launcherVersion)) return;
      } catch (IOException | RuntimeException invalid) {
        appendLauncherLog("Could not read the pending update: " + invalid.getMessage());
        return;
      }
      this.pendingUpdateStart = true;
      if (this.updateUi != null) this.updateUi.updateStarting();
      this.updateStartupDeadline = new Timer(105_000, ignored -> failPendingUpdateStart());
      this.updateStartupDeadline.setRepeats(false);
      this.updateStartupDeadline.start();
      boolean open = this.openAfterStart;
      this.openAfterStart = false;
      try {
        startHiCT();
      } finally {
        this.openAfterStart = open;
      }
    }

    private void failPendingUpdateStart() {
      if (!this.pendingUpdateStart) return;
      this.pendingUpdateStart = false;
      this.updateStartupDeadline.stop();
      appendLauncherLog("HiCT did not start after the update.");
      String log = this.logArea == null ? "" : this.logArea.getText();
      if (!this.pendingPortableUpdate) {
        try {
          new LauncherUpdates(this.installation).recordStartupLog(this.launcherVersion, log);
        } catch (IOException failure) {
          appendLogEarly("Could not save the update startup log: " + failure.getMessage());
        }
      }
      Process process = this.serverProcess;
      if (process != null && process.isAlive()) {
        process.descendants().forEach(ProcessHandle::destroyForcibly);
        process.destroyForcibly();
      }
      // The installed starter sees this failure and restores the previous version.
      System.exit(1);
    }

    JPanel createMainPanel() {
      return createMainPanel(this.updateUi);
    }

    JPanel createMainPanel(LauncherUpdateUi updates) {
      return createMainPanel(updates, this.installationDialogs == null ? null : this.installationDialogs.footer());
    }

    JPanel createMainPanel(LauncherUpdateUi updates, JComponent installationFooter) {
      var panel = new JPanel(new BorderLayout());
      panel.add(createHeader(), BorderLayout.NORTH);
      var body = new JPanel(new BorderLayout(0, LauncherSizing.em(.7)) {
        @Override public void layoutContainer(java.awt.Container parent) {
          placeFolderActions(parent.getWidth());
          super.layoutContainer(parent);
        }
      });
      this.launcherBody = body;
      body.setBorder(LauncherSizing.padding(0, 1, 1, 1));
      this.launcherUpdateBanner = updates == null ? null : updates.banner();
      if (this.launcherUpdateBanner != null) body.add(this.launcherUpdateBanner, BorderLayout.NORTH);
      this.statusCards = new JPanel(new BorderLayout());
      this.normalStatus = createStatusPanel();
      this.crashRecovery = createCrashRecoveryPanel();
      this.statusCards.add(this.normalStatus, BorderLayout.CENTER);
      body.add(this.statusCards, BorderLayout.CENTER);
      this.folderActions = createFolderActions();
      body.add(this.folderActions, BorderLayout.SOUTH);
      panel.add(body, BorderLayout.CENTER);
      var footer = new JPanel(new BorderLayout(LauncherSizing.em(.5), LauncherSizing.em(.2)) {
        private boolean needsSecondRow(java.awt.Container parent) {
          var update = getLayoutComponent(parent, CENTER);
          var installation = getLayoutComponent(parent, EAST);
          return parent.getWidth() > 0 && super.preferredLayoutSize(parent).width > parent.getWidth()
            && update != null && update.isVisible() && installation != null && installation.isVisible();
        }

        @Override public java.awt.Dimension preferredLayoutSize(java.awt.Container parent) {
          if (!needsSecondRow(parent)) return super.preferredLayoutSize(parent);
          var top = getLayoutComponent(parent, CENTER).getPreferredSize();
          var bottom = getLayoutComponent(parent, EAST).getPreferredSize();
          var insets = parent.getInsets();
          return new java.awt.Dimension(Math.max(top.width, bottom.width) + insets.left + insets.right,
            top.height + bottom.height + getVgap() + insets.top + insets.bottom);
        }

        @Override public void layoutContainer(java.awt.Container parent) {
          if (!needsSecondRow(parent)) {
            super.layoutContainer(parent);
            return;
          }
          var insets = parent.getInsets();
          int width = parent.getWidth() - insets.left - insets.right;
          var top = getLayoutComponent(parent, CENTER);
          var bottom = getLayoutComponent(parent, EAST);
          int topHeight = top.getPreferredSize().height;
          var bottomSize = bottom.getPreferredSize();
          top.setBounds(insets.left, insets.top, width, topHeight);
          bottom.setBounds(insets.left + Math.max(0, width - bottomSize.width),
            insets.top + topHeight + getVgap(), Math.min(bottomSize.width, width), bottomSize.height);
        }
      });
      footer.setBorder(BorderFactory.createCompoundBorder(
        BorderFactory.createMatteBorder(1, 0, 0, 0, UIManager.getColor("HiCT.border")),
        LauncherSizing.padding(.5, 1, .5, 1)));
      if (updates != null) footer.add(updates.footer(), BorderLayout.CENTER);
      if (installationFooter != null) footer.add(installationFooter, BorderLayout.EAST);
      panel.add(footer, BorderLayout.SOUTH);
      createLogArea();
      return panel;
    }

    private JPanel createHeader() {
      var header = new JPanel(new BorderLayout(LauncherSizing.em(.6), 0));
      header.setBorder(LauncherSizing.padding(.7, 1, .7, 1));
      var title = new JLabel("HiCT");
      title.putClientProperty("FlatLaf.style", "font: bold 135%");
      title.setIcon(new LauncherBrandIcon());
      var product = new JPanel(new FlowLayout(FlowLayout.LEADING, LauncherSizing.em(.6), 0));
      product.add(title);
      String shortVersion = this.launcherVersion.replaceFirst("^([0-9]+\\.[0-9]+\\.[0-9]+).*$", "$1");
      var version = new JLabel(shortVersion + (this.launcherVersion.contains("-ci") ? " · Development" : ""));
      version.setToolTipText("HiCT " + this.launcherVersion);
      version.setForeground(UIManager.getColor("Label.disabledForeground"));
      version.putClientProperty("FlatLaf.style", "font: 78%");
      product.add(version);
      header.add(product, BorderLayout.WEST);

      var buttons = new JPanel(new FlowLayout(FlowLayout.TRAILING, LauncherSizing.em(.5), 0));
      var settingsButton = LauncherSizing.button("Settings", LauncherIcon.SETTINGS, 2.4);
      settingsButton.addActionListener(event -> toggleConfiguration());
      var help = LauncherSizing.button("Help", LauncherIcon.ABOUT, 2.4);
      var menu = new JPopupMenu();
      addHelpItem(menu, "Show log", this::toggleLog);
      addHelpItem(menu, "About HiCT", this::showAboutDialog);
      addHelpItem(menu, "User guide", this::openUserGuide);
      addHelpItem(menu, "Save diagnostics…", this::saveLogToFile);
      help.addActionListener(event -> menu.show(help, 0, help.getHeight()));
      buttons.add(settingsButton);
      buttons.add(help);
      header.add(buttons, BorderLayout.EAST);
      return header;
    }

    private static void addHelpItem(JPopupMenu menu, String title, Runnable action) {
      var item = new JMenuItem(title);
      item.addActionListener(event -> action.run());
      menu.add(item);
    }

    private void openUserGuide() {
      try (var source = HictLauncherGui.class.getResourceAsStream("/webui/docs/user-guide.md")) {
        if (source == null) {
          openSystemBrowserFromLauncher("https://github.com/ctlab/HiCT_JVM/blob/master/docs/user-guide.md");
          return;
        }
        var guide = new JDialog(this.frame, "HiCT User guide", false);
        var content = createReadOnlyTextArea(new String(source.readAllBytes(), StandardCharsets.UTF_8));
        content.setRows(20);
        guide.setContentPane(ScrollableWidthPanel.scroll(content));
        guide.setDefaultCloseOperation(WindowConstants.DISPOSE_ON_CLOSE);
        LauncherSizing.fitEm(guide, this.frame, 44, LauncherSizing.currentSize(), true);
        guide.setVisible(true);
      } catch (IOException error) {
        showError("Could not open the HiCT user guide", error);
      }
    }

    private static JButton iconButton(LauncherIcon icon, String label, Runnable action) {
      var button = LauncherSizing.button("", icon, 2.4);
      button.setToolTipText(label);
      button.getAccessibleContext().setAccessibleName(label);
      button.addActionListener(ignored -> action.run());
      return button;
    }

    private void configureShortcuts() {
      var root = this.frame.getRootPane();
      root.setDefaultButton(this.startButton);
      int modifier = java.awt.Toolkit.getDefaultToolkit().getMenuShortcutKeyMaskEx();
      bindShortcut(root, KeyStroke.getKeyStroke(KeyEvent.VK_L, modifier), "launcher-log", this::toggleLog);
      bindShortcut(root, KeyStroke.getKeyStroke(KeyEvent.VK_COMMA, modifier), "launcher-settings", this::toggleConfiguration);
    }

    private static void bindShortcut(JComponent root, KeyStroke key, String name, Runnable action) {
      root.getInputMap(JComponent.WHEN_IN_FOCUSED_WINDOW).put(key, name);
      root.getActionMap().put(name, new AbstractAction() {
        @Override public void actionPerformed(ActionEvent event) { action.run(); }
      });
    }

    private void createLogArea() {
      this.logArea = new JTextArea(14, 1);
      this.logArea.setEditable(false);
      this.logArea.setLineWrap(true);
      this.logArea.setWrapStyleWord(true);
      this.logArea.setBackground(new Color(16, 24, 40));
      this.logArea.setForeground(new Color(208, 213, 221));
      this.logArea.setCaretColor(this.logArea.getForeground());
      this.logArea.setFont(new Font(Font.MONOSPACED, Font.PLAIN, this.logArea.getFont().getSize()));
    }

    private JPanel createStatusPanel() {
      var form = new FormBuilder(LauncherSizing.em(.35));
      var card = form.panel();
      card.setBorder(BorderFactory.createCompoundBorder(
        BorderFactory.createLineBorder(UIManager.getColor("HiCT.border"), 1, true),
        LauncherSizing.padding(.9, 1, .45, 1)));
      this.statusLabel = new JLabel("HiCT is not running");
      this.statusLabel.putClientProperty("FlatLaf.style", "font: bold 110%");
      form.add(this.statusLabel);

      this.runningDetails = new WrappedText("", null);
      this.runningDetails.setBorder(LauncherSizing.padding(0, 0, 0, 0));
      this.runningDetails.setForeground(UIManager.getColor("Label.disabledForeground"));
      this.runningDetails.putClientProperty("FlatLaf.style", "font: 90%");
      this.runningDetails.setVisible(false);
      form.add(this.runningDetails);

      this.mapsRow = createDataFolderRow();
      form.add(this.mapsRow);
      this.startButton = LauncherSizing.button("Start HiCT", null, 3);
      this.startButton.putClientProperty("FlatLaf.style", "font: bold 110%; arc: 13");
      this.startButton.setBackground(UIManager.getColor("HiCT.primary"));
      this.startButton.setForeground(Color.WHITE);
      this.startButton.addActionListener(ignored -> {
        if (this.runningReady) openWebUi();
        else startHiCT();
      });
      this.stopButton = LauncherSizing.button("Stop", null, 3);
      this.stopButton.addActionListener(ignored -> requestStop(false));
      this.stopButton.setVisible(false);
      var actions = new JPanel(new BorderLayout(LauncherSizing.em(.5), 0));
      actions.add(this.startButton, BorderLayout.CENTER);
      actions.add(this.stopButton, BorderLayout.EAST);
      this.primaryControlRow = new JPanel(new BorderLayout(LauncherSizing.em(.6), 0));
      this.primaryControlRow.add(actions, BorderLayout.CENTER);
      form.add(this.primaryControlRow);

      this.startProgress = new JProgressBar();
      this.startProgress.setIndeterminate(true);
      this.startProgress.setVisible(false);
      form.add(this.startProgress);

      this.addressRow = new JPanel(new BorderLayout(LauncherSizing.em(.5), 0));
      var address = new JLabel("Address");
      address.setForeground(UIManager.getColor("Label.disabledForeground"));
      this.addressRow.add(address, BorderLayout.WEST);
      this.webUiLinkButton = createLinkButton(webUiUrl());
      this.addressRow.add(this.webUiLinkButton, BorderLayout.CENTER);
      this.addressRow.add(iconButton(LauncherIcon.COPY, "Copy address", this::copyAddress), BorderLayout.EAST);
      this.addressRow.setVisible(false);
      form.add(this.addressRow);

      makePanelsTransparent(card);
      card.setOpaque(true);
      card.setBackground(UIManager.getColor("HiCT.card"));
      return card;
    }

    private JPanel createCrashRecoveryPanel() {
      var form = new FormBuilder(LauncherSizing.em(.5));
      var card = form.panel();
      var warning = UIManager.getColor("HiCT.warning");
      if (warning == null) warning = new Color(0xC2791A);
      card.setBorder(BorderFactory.createCompoundBorder(
        BorderFactory.createMatteBorder(1, 4, 1, 1, warning),
        LauncherSizing.padding(.9, 1, .9, 1)));
      this.crashTitle = new JLabel();
      this.crashTitle.setIcon(LauncherIcon.WARNING);
      this.crashTitle.setIconTextGap(LauncherSizing.em(.45));
      this.crashTitle.putClientProperty("FlatLaf.style", "font: bold 110%");
      form.add(this.crashTitle);
      this.crashDetails = new WrappedText("", () -> card.getWidth() - card.getInsets().left - card.getInsets().right);
      this.crashDetails.setBorder(LauncherSizing.padding(0, 0, 0, 0));
      form.add(this.crashDetails);
      var actions = new JPanel(new BorderLayout(LauncherSizing.em(.5), 0));
      var start = LauncherSizing.button("Start HiCT", null, 3);
      start.setBackground(UIManager.getColor("HiCT.primary"));
      start.setForeground(Color.WHITE);
      start.addActionListener(ignored -> {
        startHiCT();
        if (isProcessAlive()) showStatusCard(this.normalStatus);
      });
      var log = LauncherSizing.button("Show log", null, 3);
      log.addActionListener(ignored -> toggleLog());
      actions.add(start, BorderLayout.CENTER);
      actions.add(log, BorderLayout.EAST);
      form.add(actions);
      makePanelsTransparent(card);
      card.setOpaque(true);
      card.setBackground(UIManager.getColor("HiCT.card"));
      return card;
    }

    private static String localTime(java.time.Instant timestamp) {
      return java.time.format.DateTimeFormatter.ofPattern("HH:mm").withZone(java.time.ZoneId.systemDefault()).format(timestamp);
    }

    void showCrashRecovery(java.time.Instant stoppedAt, java.time.Instant autosavedAt) {
      if (this.statusCards == null || autosavedAt == null) return;
      this.crashTitle.setText("HiCT stopped unexpectedly at " + localTime(stoppedAt));
      this.crashDetails.setText("Your work up to " + localTime(autosavedAt) +
        " was autosaved. Start HiCT and choose Restore.");
      showStatusCard(this.crashRecovery);
      fitMainWindow(false);
    }

    private void showStatusCard(JPanel card) {
      this.statusCards.removeAll();
      this.statusCards.add(card, BorderLayout.CENTER);
      this.statusCards.revalidate();
      this.statusCards.repaint();
    }

    private static void makePanelsTransparent(JPanel panel) {
      panel.setOpaque(false);
      for (Component child : panel.getComponents()) {
        if (child instanceof JPanel nested) makePanelsTransparent(nested);
      }
    }

    private void copyAddress() {
      try {
        java.awt.Toolkit.getDefaultToolkit().getSystemClipboard()
          .setContents(new StringSelection(webUiUrl()), null);
      } catch (IllegalStateException ex) {
        appendLauncherLog("Could not copy the address to the clipboard: " + ex.getMessage());
      }
    }

    private JButton createLinkButton(final String url) {
      final var button = new JButton(url);
      button.setHorizontalAlignment(SwingConstants.LEFT);
      button.setBorderPainted(false);
      button.setContentAreaFilled(false);
      button.setFocusPainted(false);
      button.setOpaque(false);
      button.setMargin(new Insets(0, 0, 0, 0));
      button.setForeground(UIManager.getColor("HiCT.link"));
      button.setCursor(Cursor.getPredefinedCursor(Cursor.HAND_CURSOR));
      button.setToolTipText("Open in the system default browser");
      button.addActionListener(ignored -> openSystemBrowserFromLauncher(button.getText()));
      return button;
    }

    private JPanel createLogToolsRow() {
      final var row = new JPanel(new BorderLayout(4, 0));
      var label = new JLabel("Log");
      label.setFont(label.getFont().deriveFont(Font.BOLD));
      row.add(label, BorderLayout.WEST);
      var controls = new JPanel(new FlowLayout(FlowLayout.RIGHT, 4, 4));
      this.logVerbosity = new JComboBox<>(new String[]{"Errors only", "Normal", "Detailed", "Debug"});
      this.logVerbosity.setToolTipText("Log level for the next server start");
      this.logVerbosity.setEnabled(environmentValue("logLevel") == null);
      reflectLogLevel();
      this.logVerbosity.addActionListener(ignored -> {
        if (this.reflectingLogLevel) return;
        this.logLevel = switch (this.logVerbosity.getSelectedIndex()) {
          case 0 -> "WARN";
          case 2 -> "DEBUG";
          case 3 -> "TRACE";
          default -> "INFO";
        };
        saveSettings();
      });
      controls.add(this.logVerbosity);
      this.followLogCheckbox = new JCheckBox("Follow", true);
      this.followLogCheckbox.setToolTipText("Scroll to the newest log line as it arrives");
      final var copy = new JButton("Copy");
      copy.addActionListener(ignored -> {
        try {
          java.awt.Toolkit.getDefaultToolkit().getSystemClipboard()
            .setContents(new StringSelection(this.logArea.getText()), null);
        } catch (final IllegalStateException | HeadlessException ex) {
          appendLauncherLog("Could not copy the log to the clipboard: " + ex.getMessage());
        }
      });
      final var save = new JButton("Save\u2026");
      save.addActionListener(ignored -> saveLogToFile());
      final var clear = new JButton("Clear");
      clear.addActionListener(ignored -> this.logArea.setText(""));
      controls.add(this.followLogCheckbox);
      controls.add(copy);
      controls.add(save);
      controls.add(clear);
      row.add(controls, BorderLayout.EAST);

      return row;
    }

    private void saveLogToFile() {
      final var chooser = new JFileChooser();
      chooser.setSelectedFile(new java.io.File("hict-launcher.log"));
      if (chooser.showSaveDialog(this.frame) != JFileChooser.APPROVE_OPTION) {
        return;
      }
      final var target = chooser.getSelectedFile().toPath();
      final var text = systemInformation() + "\n\n" + this.logArea.getText();
      this.backgroundExecutor.submit(() -> {
        try {
          Files.writeString(target, text, StandardCharsets.UTF_8);
          appendLauncherLog("Log saved to " + target);
        } catch (final IOException ex) {
          showError("Could not save the log", ex);
        }
      });
    }

    private JPanel createDataFolderRow() {
      var row = new JPanel(new BorderLayout(0, 4));
      String title = "Data folder (maps, sessions, results)";
      var label = new JLabel(title);
      row.add(label, BorderLayout.NORTH);
      var controls = new JPanel(new BorderLayout(6, 0));
      this.dataFolderPath = new PathField(title, null);
      label.setLabelFor(this.dataFolderPath);
      controls.add(this.dataFolderPath, BorderLayout.CENTER);
      final var dataField = this.fields.get("DATA_DIR");
      refreshDataFolderLabel();
      dataField.getDocument().addDocumentListener(new DocumentListener() {
        @Override public void insertUpdate(final DocumentEvent e) { refreshDataFolderLabel(); }
        @Override public void removeUpdate(final DocumentEvent e) { refreshDataFolderLabel(); }
        @Override public void changedUpdate(final DocumentEvent e) { refreshDataFolderLabel(); }
      });
      var change = LauncherSizing.button("Change…", null, 2.4);
      change.setEnabled(environmentValue("DATA_DIR") == null);
      change.addActionListener(ignored -> {
        final var spec = ENVIRONMENT_SETTINGS.stream().filter(candidate -> "DATA_DIR".equals(candidate.key())).findFirst().orElseThrow();
        browsePath(spec, dataField);
      });
      var buttons = new JPanel(new FlowLayout(FlowLayout.RIGHT, 6, 0));
      buttons.add(change);
      controls.add(buttons, BorderLayout.EAST);
      row.add(controls, BorderLayout.CENTER);
      return row;
    }

    private void refreshDataFolderLabel() {
      String folder = getFieldValue("DATA_DIR");
      if (this.dataFolderPath != null) {
        this.dataFolderPath.setPath(folder);
      }
      if (this.openDataFolderButton != null) {
        String fileManager = switch (this.installation.manager().paths().platform()) {
          case WINDOWS -> "File Explorer";
          case MAC -> "Finder";
          case LINUX -> "the file manager";
        };
        setFolderDescription(this.openDataFolderButton, "Open data folder", "Opens " + folder + " in " + fileManager
          + ". Copy your .hict.hdf5 or .mcool maps, FASTA and track files here, and find HiCT's results and saved sessions.");
      }
    }

    private JPanel createFolderActions() {
      var row = new JPanel(new BorderLayout(LauncherSizing.em(.5), 0));
      this.openDataFolderButton = LauncherSizing.button(dataFolderCaption(false), LauncherIcon.OPEN_FOLDER, 3);
      this.openDataFolderButton.setHorizontalAlignment(SwingConstants.LEFT);
      this.openDataFolderButton.addActionListener(ignored -> openFolder(safeNormalizePath(getFieldValue("DATA_DIR")), true));
      refreshDataFolderLabel();
      boolean installed = this.installation.installed();
      Path program = installed ? this.installation.manager().paths().root() : this.installation.portableFiles();
      String label = installed ? "Program folder" : "Show portable files";
      var openProgram = LauncherSizing.button(label, LauncherIcon.INSTALLATION, 2.4);
      this.openProgramFolderButton = openProgram;
      setFolderDescription(openProgram, label, installed
        ? "Opens where HiCT itself is installed (" + program
          + "). You rarely need this. It holds the program and its logs, not your maps. Don't put data here: updates replace it."
        : "Opens the folder containing the portable HiCT files (" + program + ").");
      openProgram.addActionListener(ignored -> openFolder(program, false));
      row.add(this.openDataFolderButton, BorderLayout.CENTER);
      row.add(openProgram, BorderLayout.EAST);
      return row;
    }

    private static String dataFolderCaption(boolean running) {
      return running ? "Open data folder"
        : "<html><b>Open data folder</b><br><small>Put your maps, FASTA and tracks here</small></html>";
    }

    private static void setFolderDescription(JButton button, String name, String description) {
      button.setToolTipText(description);
      button.getAccessibleContext().setAccessibleName(name);
      button.getAccessibleContext().setAccessibleDescription(description);
    }

    private void openFolder(Path folder, boolean create) {
      if (folder == null) {
        showErrorMessage("Could not open the folder", "Choose a valid data folder first.");
        return;
      }
      try {
        if (create) Files.createDirectories(folder);
        Desktop.getDesktop().open(folder.toFile());
      } catch (IOException | UnsupportedOperationException failure) {
        showError("Could not open " + folder, failure);
      }
    }

    private int resolveInitialLogLevelIndex() {
      final var configured = firstNonBlank(
        System.getenv("HICT_LOG_LEVEL"),
        this.settings.getProperty("logLevel"),
        System.getProperty("HICT_LOG_LEVEL")
      );
      if (configured != null) {
        final var normalized = configured.trim().toUpperCase(Locale.ROOT);
        for (int i = 0; i < LOG_LEVELS.length; i++) {
          if (LOG_LEVELS[i].equals(normalized)) {
            return i;
          }
        }
      }
      return 2;
    }

    private String selectedLogLevel() { return this.logLevel; }

    private void reflectLogLevel() {
      if (this.logVerbosity == null) return;
      int choice = switch (this.logLevel) {
        case "ERROR", "WARN" -> 0;
        case "DEBUG" -> 2;
        case "TRACE" -> 3;
        default -> 1;
      };
      this.reflectingLogLevel = true;
      try {
        this.logVerbosity.setSelectedIndex(choice);
      } finally {
        this.reflectingLogLevel = false;
      }
    }

    private void toggleLog() {
      if (this.logWindow != null && this.logWindow.isShowing()) {
        this.logWindow.toFront();
        return;
      }
      var dialog = new JDialog(this.frame, "HiCT log", false);
      this.logWindow = dialog;
      var content = new JPanel(new BorderLayout(0, LauncherSizing.em(.5)));
      content.add(createLogToolsRow(), BorderLayout.NORTH);
      content.add(ScrollableWidthPanel.scroll(this.logArea), BorderLayout.CENTER);
      dialog.setContentPane(content);
      dialog.setDefaultCloseOperation(WindowConstants.DISPOSE_ON_CLOSE);
      LauncherSizing.fitEm(dialog, this.frame, 44, LauncherSizing.currentSize(), true);
      dialog.setVisible(true);
    }

    private void requestStop(boolean close) {
      requestStop(close, false);
    }

    private void requestStop(boolean close, boolean restart) {
      if (!isProcessAlive()) {
        if (close) shutdownAndClose();
        return;
      }
      Process process = this.serverProcess;
      this.backgroundExecutor.submit(() -> {
        SessionStatus session = ServerProcess.sessionStatus(this.httpClient, apiUrl("/launcher/session?saveDetails=1"));
        var autosaveTime = ServerProcess.lastAutosave(this.httpClient, apiUrl("/session/autosave/status"));
        SwingUtilities.invokeLater(() -> {
          if (this.serverProcess != process) {
            if (close && !isProcessAlive()) shutdownAndClose();
            return;
          }
          var status = session == SessionStatus.EMPTY ? this.sessionStatus : session;
          if (status.pendingEdits()) {
            int count = status.pendingEditCount();
            var actions = new String[]{"Save session…", "Cancel", "Stop HiCT"};
            int answer = JOptionPane.showOptionDialog(this.frame,
              autosaveTime == null ? "Stopping HiCT ends the session. Save a session to keep your edits."
                : "Stopping HiCT ends the session. Your edits up to " + localTime(autosaveTime)
                  + " are in an autosave you can restore next time, but save a session to keep them for sure.",
              "Stop HiCT with " + count + (count == 1 ? " unsaved edit?" : " unsaved edits?"),
              JOptionPane.DEFAULT_OPTION, JOptionPane.WARNING_MESSAGE, null, actions, actions[1]);
            if (answer == 0) saveSessionBeforeStop(process, status, close, restart);
            if (answer != 2) return;
          }
          stopConfirmedProcess(process, close, restart);
        });
      });
    }

    private void saveSessionBeforeStop(Process process, SessionStatus status, boolean close, boolean restart) {
      var chooser = new JFileChooser();
      chooser.setDialogTitle("Save session…");
      chooser.setSelectedFile(new java.io.File("hict_session.json"));
      if (chooser.showSaveDialog(this.frame) != JFileChooser.APPROVE_OPTION) return;
      var destination = chooser.getSelectedFile().toPath().toAbsolutePath().normalize();
      if (Files.exists(destination) && JOptionPane.showConfirmDialog(this.frame,
          "Replace the existing session file?", "Save session…", JOptionPane.YES_NO_OPTION) != JOptionPane.YES_OPTION) return;
      var sessionUrl = URI.create(apiUrl("/version"));
      this.backgroundExecutor.submit(() -> {
        try {
          new LauncherUpdates(this.installation).saveOpenSessionTo(this.httpClient, sessionUrl, status, destination);
          SwingUtilities.invokeLater(() -> stopConfirmedProcess(process, close, restart));
        } catch (IOException failure) {
          SwingUtilities.invokeLater(() -> JOptionPane.showMessageDialog(this.frame,
            failure.getMessage(), "Save session…", JOptionPane.ERROR_MESSAGE));
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
        }
      });
    }

    private void stopConfirmedProcess(Process process, boolean close, boolean restart) {
      if (this.serverProcess != process) return;
      if (close) {
        shutdownAndClose();
        return;
      }
      this.stopRequested = true;
      updateStatusLabels(this.runningReady);
      if (restart) {
        this.backgroundExecutor.submit(() -> {
          stopHiCT();
          if (!process.isAlive()) SwingUtilities.invokeLater(this::startHiCT);
        });
      } else stopHiCTInBackground(false);
    }

    void toggleConfiguration() {
      if (this.settingsWindow != null && this.settingsWindow.isDisplayable()) {
        this.settingsWindow.toFront();
        return;
      }
      var dialog = new JDialog(this.frame, "HiCT Settings", false);
      this.settingsWindow = dialog;
      var panel = createSettingsPanel(dialog::dispose);
      if (this.installationDialogs != null) panel.setPageContent(SettingDescriptor.Page.INSTALLATION,
        this.installationDialogs.settingsPage(dialog));
      if (this.updateUi != null) panel.setPageContent(SettingDescriptor.Page.UPDATES, this.updateUi.settingsPage());
      dialog.setContentPane(panel);
      dialog.setDefaultCloseOperation(WindowConstants.DO_NOTHING_ON_CLOSE);
      dialog.getRootPane().setDefaultButton(panel.saveButton());
      dialog.addWindowListener(new WindowAdapter() {
        @Override public void windowClosed(WindowEvent event) {
          settings.setProperty("settingsWindowWidth", Integer.toString(dialog.getWidth()));
          settings.setProperty("settingsWindowHeight", Integer.toString(dialog.getHeight()));
          saveSettings();
          previewLauncherSize = null;
          fitMainWindow(false);
        }

        @Override public void windowClosing(WindowEvent event) {
          if (!panel.changed()) {
            dialog.dispose();
            return;
          }
          String[] choices = {"Save", "Discard", "Cancel"};
          int choice = JOptionPane.showOptionDialog(dialog, "Save changes?", "HiCT Settings",
            JOptionPane.DEFAULT_OPTION, JOptionPane.QUESTION_MESSAGE, null, choices, choices[0]);
          if (choice == 0) panel.save();
          if (choice == 1) dialog.dispose();
        }
      });
      LauncherSizing.fitSettings(dialog, this.frame, preferredLauncherSize(), true, rememberedSettingsSize(),
        panel::preferredWindowContents);
      panel.showScaleFallback(LauncherSizing.currentSize() + .01f < preferredLauncherSize());
      dialog.setVisible(true);
    }

    private Dimension rememberedSettingsSize() {
      try {
        int width = Integer.parseInt(settings.getProperty("settingsWindowWidth", "0"));
        int height = Integer.parseInt(settings.getProperty("settingsWindowHeight", "0"));
        return width > 0 && height > 0 ? new Dimension(width, height) : null;
      } catch (NumberFormatException invalid) {
        return null;
      }
    }

    SettingsPanel createSettingsPanel(Runnable close) {
      var defaults = new LinkedHashMap<String, String>();
      var current = new LinkedHashMap<String, String>();
      var environment = new LinkedHashMap<String, String>();
      for (var descriptor : SettingsCatalog.descriptors()) {
        String key = descriptor.key();
        defaults.put(key, defaultSettingValue(descriptor));
        current.put(key, currentSettingValue(descriptor));
        var value = environmentValue(key);
        if (value != null) environment.put(key, value);
      }
      var actions = new LinkedHashMap<String, Runnable>();
      actions.put("Reset WebUI settings and cache…", this::resetWebUi);
      actions.put("Reset all Launcher settings…", () -> resetLauncher(close));
      actions.put("Open the settings file", this::openSettingsFile);
      actions.put("Copy system information", this::copySystemInformation);
      return new SettingsPanel(new SettingsPanel.Context(defaults, current, environment, settingChoices(),
        this.toolVersionProbe, this::bundledTool, port -> isProcessAlive() && port == parsePort() ? null
          : checkPortBindable(getFieldValue("HICT_BIND_HOST"), port),
        actions, draft -> applySettings(draft, current, close), close, this::previewSize, this::isProcessAlive,
        draft -> { if (applySettings(draft, current, close)) requestStop(false, true); }));
    }

    private void previewSize(String value) {
      this.previewLauncherSize = LauncherSizing.Size.fromSetting(value).factor();
      fitMainWindow(false);
      if (this.settingsWindow != null && this.settingsWindow.getContentPane() instanceof SettingsPanel panel) {
        LauncherSizing.fitSettings(this.settingsWindow, this.frame, preferredLauncherSize(), false,
          this.settingsWindow.getSize(), panel::preferredWindowContents);
        panel.showScaleFallback(LauncherSizing.currentSize() + .01f < preferredLauncherSize());
      }
    }

    private Map<String, List<Choice>> settingChoices() {
      var options = new LinkedHashMap<String, List<Choice>>();
      options.put("browserMode", java.util.Arrays.stream(BrowserMode.values()).filter(this::hasBrowserMode)
        .map(mode -> new Choice(mode.wireName, mode == BrowserMode.TAURI ? "HiCT window" : mode.label)).toList());
      options.put("theme", List.of(new Choice("system", "System"), new Choice("light", "Light"),
        new Choice("dark", "Dark")));
      options.put("launcherSize", java.util.Arrays.stream(LauncherSizing.Size.values())
        .map(size -> new Choice(size.value(), size.label())).toList());
      options.put("HICT_AUTOSAVE_MINUTES", List.of(new Choice("0", "Off"), new Choice("5", "5 min"),
        new Choice("10", "10 min"), new Choice("30", "30 min")));
      options.put("updateChannel", List.of(new Choice("stable", "Stable (recommended)"),
        new Choice("development", "Development")));
      options.put(TlsTrust.ENVIRONMENT_KEY, List.of(new Choice("system", "System"), new Choice("bundled", "Built-in"),
        new Choice(TlsTrust.Mode.INSECURE.value(), TlsTrust.Mode.INSECURE.label())));
      options.put("logLevel", List.of(new Choice("WARN", "Errors only"), new Choice("INFO", "Normal"), new Choice("DEBUG", "Detailed"), new Choice("TRACE", "Debug")));
      var nativeChoices = new ArrayList<Choice>();
      nativeChoices.add(new Choice("auto", "Fastest available — " + resolveInitialNativeProcessingMode().label));
      for (var nativeMode : NativeProcessingMode.values()) {
        if (hasNativeProcessingMode(nativeMode)) nativeChoices.add(new Choice(nativeMode.wireName, nativeMode.label));
      }
      options.put("nativeProcessingMode", List.copyOf(nativeChoices));
      options.put("HICT_DOTPLOT_ALIGNER", List.of(new Choice("auto", "Automatic (mm2-plus, fastest for this CPU)"),
        new Choice("mm2plus", "mm2-plus"), new Choice("mm2plus-avx2", "mm2-plus AVX2"),
        new Choice("mm2plus-avx512", "mm2-plus AVX-512"), new Choice("minimap2", "minimap2")));
      return options;
    }

    private String currentSettingValue(SettingDescriptor descriptor) {
      return switch (descriptor.key()) {
        case "openAfterStart" -> Boolean.toString(this.openAfterStart);
        case "theme" -> this.settings.getProperty("theme", "system");
        case "launcherSize" -> LauncherSizing.Size.fromSetting(this.settings.getProperty("launcherSize")).value();
        case "browserMode" -> selectedBrowserMode().wireName;
        case "logLevel" -> this.logLevel;
        case "nativeProcessingMode" -> this.settings.getProperty("nativeProcessingMode", "auto");
        case "updateCheckOnStart", "verifyUpdateSignatures", "joinRunningSessionOnOpen" ->
          Boolean.toString(getBooleanSetting(descriptor.key(), true));
        case "updateChannel" -> this.settings.getProperty(descriptor.key(), defaultUpdateChannel());
        default -> getFieldValue(descriptor.key());
      };
    }

    private String environmentValue(String key) {
      if (key.equals("DATA_DIR")) {
        String preferred = firstNonBlank(System.getenv("HICT_DATA_DIR"));
        return preferred != null ? preferred : "1".equals(System.getenv("HICT_LAUNCHER_DEFAULT_DATA_DIR"))
          ? null : firstNonBlank(System.getenv("DATA_DIR"));
      }
      if (key.equals("updateCheckOnStart")) return "1".equals(System.getenv("HICT_UPDATE_DISABLE")) ? "false" : null;
      return firstNonBlank(System.getenv(SettingsCatalog.environmentKey(key)));
    }

    private boolean applySettings(Map<String, String> draft, Map<String, String> initial, Runnable close) {
      String trustKey = TlsTrust.ENVIRONMENT_KEY;
      String trust = draft.get(trustKey);
      if (environmentValue(trustKey) == null && !java.util.Objects.equals(trust, initial.get(trustKey))
          && TlsTrust.parse(trust) == TlsTrust.Mode.INSECURE
          && JOptionPane.showOptionDialog(this.settingsWindow,
            "HiCT cannot verify which server it connects to in this mode.\n"
              + "Someone on the network could read or change downloads. This setting is separate from update signatures.",
            "Turn off certificate verification?", JOptionPane.DEFAULT_OPTION, JOptionPane.WARNING_MESSAGE,
            null, new String[]{"Cancel", "Turn off verification"}, "Cancel") != 1) return false;
      String signatures = "verifyUpdateSignatures";
      if ("true".equals(initial.get(signatures)) && "false".equals(draft.get(signatures))
          && JOptionPane.showOptionDialog(this.settingsWindow,
            "HiCT will skip the Launcher checks for the release manifest and portable download signatures.\n"
              + "Updates will still require verified HTTPS and SHA-256 checks.\n"
              + "The installer will still verify the package signature and its signing keys.",
            "Turn off update signature verification?", JOptionPane.DEFAULT_OPTION, JOptionPane.WARNING_MESSAGE,
            null, new String[]{"Cancel", "Turn off verification"}, "Cancel") != 1) return false;
      for (var descriptor : SettingsCatalog.descriptors()) {
        String key = descriptor.key();
        String value = draft.get(key);
        if (value == null || value.equals(initial.get(key)) || environmentValue(key) != null) continue;
        switch (key) {
          case "openAfterStart" -> this.openAfterStart = Boolean.parseBoolean(value);
          case "browserMode" -> selectBrowserMode(BrowserMode.fromWireName(value));
          case "theme" -> {
            this.settings.setProperty("theme", value);
            Theme.fromSetting(value).apply();
            SwingUtilities.updateComponentTreeUI(this.frame);
          }
          case "logLevel" -> {
            this.logLevel = value;
            reflectLogLevel();
          }
          case "nativeProcessingMode" -> {
            this.settings.setProperty("nativeProcessingMode", value);
            this.nativeProcessingMode = resolveInitialNativeProcessingMode();
          }
          case "updateCheckOnStart", "updateChannel", "verifyUpdateSignatures", "launcherSize", "joinRunningSessionOnOpen" ->
            this.settings.setProperty(key, value);
          default -> {
            if (descriptor.type() == SettingDescriptor.Kind.MEMORY && !value.isBlank()) {
              long memory = PerformancePresets.memoryBytes(value);
              value = memory == Long.MAX_VALUE ? "unlimited" : Long.toString(memory);
            }
            this.fields.get(key).setText(value.strip());
          }
        }
      }
      saveSettings();
      if (this.updateUi != null) this.updateUi.settingsChanged();
      appendLauncherLog("Settings saved.");
      close.run();
      fitMainWindow(false);
      return true;
    }

    private void resetWebUi() {
      if (JOptionPane.showConfirmDialog(this.settingsWindow,
        "Close bundled browsers and clear their settings, cookies and cache on their next launch? Exported files and the running assembly are not changed.",
        "Reset WebUI", JOptionPane.OK_CANCEL_OPTION) != JOptionPane.OK_OPTION) return;
      this.backgroundExecutor.submit(() -> {
        stopBundledBrowsers("before resetting WebUI data");
        SwingUtilities.invokeLater(() -> {
          this.settings.setProperty("resetBrowser.electron", "true");
          this.settings.setProperty("resetBrowser.tauri", "true");
          saveSettings();
          appendLauncherLog("WebUI reset scheduled for the next launch of each bundled browser.");
        });
      });
    }

    private void resetLauncher(Runnable close) {
      if (JOptionPane.showConfirmDialog(this.settingsWindow,
        "Restore Launcher defaults? Maps, sessions and cached files will be kept.",
        "Reset all Launcher settings", JOptionPane.OK_CANCEL_OPTION) != JOptionPane.OK_OPTION) return;
      for (var descriptor : ENVIRONMENT_SETTINGS) {
        String key = descriptor.key();
        if (!key.equals("DATA_DIR") && !key.equals("PROCESSED_DIR")) {
          this.fields.get(key).setText(resolveEnvironmentOrDefault(descriptor));
        }
      }
      this.settings.remove("theme");
      this.settings.remove("nativeProcessingMode");
      this.settings.remove("logLevel");
      this.settings.remove("browserMode");
      this.settings.remove("updateCheckOnStart");
      this.settings.remove("updateChannel");
      this.nativeProcessingMode = resolveInitialNativeProcessingMode();
      this.logLevel = LOG_LEVELS[resolveInitialLogLevelIndex()];
      this.openAfterStart = true;
      selectBrowserMode(resolveInitialBrowserMode());
      reflectLogLevel();
      Theme.SYSTEM.apply();
      SwingUtilities.updateComponentTreeUI(this.frame);
      saveSettings();
      if (this.updateUi != null) this.updateUi.settingsChanged();
      appendLauncherLog("Launcher settings reset. Restart HiCT to apply them.");
      close.run();
    }

    private void openSettingsFile() {
      try {
        if (!Files.isRegularFile(settingsPath())) saveSettings();
        Desktop.getDesktop().open(settingsPath().toFile());
      } catch (IOException | UnsupportedOperationException error) {
        showError("Could not open the settings file", error);
      }
    }

    private String systemInformation() {
      return "HiCT " + this.launcherVersion + "\n"
        + "JVM " + ru.itmo.ctlab.hict.hict_server.util.BuildVersion.backendRevision() + "\n"
        + "WebUI " + ru.itmo.ctlab.hict.hict_server.util.BuildVersion.webuiRevision() + "\n"
        + System.getProperty("os.name") + " " + System.getProperty("os.version") + " " + System.getProperty("os.arch")
        + "\nJava " + System.getProperty("java.version") + "\n" + nativeProcessingStatusText();
    }

    private void copySystemInformation() {
      java.awt.Toolkit.getDefaultToolkit().getSystemClipboard().setContents(new StringSelection(systemInformation()), null);
    }

    private Path bundledTool(String key) {
      String tool = switch (key) {
        case "HICT_MM2PLUS_AVX2_BIN" -> "mm2plus_avx2";
        case "HICT_MM2PLUS_AVX512_BIN" -> "mm2plus_avx512";
        case "HICT_MODDOTPLOT_BIN" -> "hict-moddotplot";
        case "HICT_MODDOTPLOT_CLI_BIN" -> "moddotplot";
        default -> key.replaceFirst("^HICT_", "").replaceFirst("_BIN$", "").toLowerCase(Locale.ROOT);
      };
      var candidates = new ArrayList<Path>();
      var selected = safeNormalizePath(getFieldValue("HICT_TOOLCHAIN_DIR"));
      if (selected != null && !getFieldValue("HICT_TOOLCHAIN_DIR").isBlank()) candidates.add(selected);
      String platform = isMac() ? "darwin_" + (System.getProperty("os.arch").contains("aarch64") ? "arm64" : "x86_64") : platformId();
      candidates.add(this.appHome.resolve("toolchains").resolve(platform));
      for (Path root : candidates) {
        try {
          var file = root.resolve("manifest.json");
          if (!Files.isRegularFile(file)) continue;
          var manifest = new io.vertx.core.json.JsonObject(Files.readString(file));
          var value = manifest.getJsonObject("commands", new io.vertx.core.json.JsonObject()).getString(tool);
          if (value == null) continue;
          Path path = root.resolve(value).normalize();
          if (path.startsWith(root) && Files.isRegularFile(path)) return path;
        } catch (IOException | IllegalArgumentException | io.vertx.core.json.DecodeException ignored) {
          // Fall through to the bundled manifest or report unavailable.
        }
      }
      return null;
    }

    private void showAboutDialog() {
      final var tabs = new JTabbedPane();
      tabs.addTab("About", createAboutPanel());
      tabs.addTab("Attribution", ScrollableWidthPanel.scroll(attributionPanel()));
      tabs.setPreferredSize(LauncherSizing.size(32, 20));
      var dialog = new JDialog(this.frame, "About HiCT", true);
      var content = new JPanel(new BorderLayout());
      content.setBorder(new FlatEmptyBorder(8, 12, 6, 12));
      content.add(tabs, BorderLayout.CENTER);
      var actions = new JPanel(new FlowLayout(FlowLayout.TRAILING));
      var copy = new JButton("Copy");
      copy.getAccessibleContext().setAccessibleDescription("Copy the version and both revisions");
      copy.addActionListener(ignored -> java.awt.Toolkit.getDefaultToolkit().getSystemClipboard()
        .setContents(new StringSelection(buildIdentity()), null));
      actions.add(copy);
      var close = new JButton("Close");
      close.addActionListener(ignored -> dialog.dispose());
      actions.add(close);
      content.add(actions, BorderLayout.SOUTH);
      dialog.setContentPane(content);
      dialog.setDefaultCloseOperation(WindowConstants.DISPOSE_ON_CLOSE);
      dialog.getRootPane().setDefaultButton(close);
      bindShortcut(dialog.getRootPane(), KeyStroke.getKeyStroke(KeyEvent.VK_ESCAPE, 0), "close-about", dialog::dispose);
      float ownerSize = LauncherSizing.currentSize();
      LauncherSizing.fit(dialog, this.frame, 560, ownerSize, true);
      dialog.setVisible(true);
      dialog.dispose();
      LauncherSizing.apply(ownerSize);
    }

    JPanel createAboutPanel() {
      var about = new JPanel(new BorderLayout(0, LauncherSizing.em(.4)));
      var heading = new JPanel(new BorderLayout(0, LauncherSizing.em(.4)));
      heading.setBorder(LauncherSizing.padding(.4, .5, 0, .5));
      var title = new JLabel("HiCT", new LauncherBrandIcon(), SwingConstants.LEADING);
      title.putClientProperty("FlatLaf.style", "font: bold 135%");
      heading.add(title, BorderLayout.NORTH);
      var version = new WrappedText(buildIdentity(), heading::getWidth);
      version.setFont(UIManager.getFont("Label.font"));
      heading.add(version, BorderLayout.CENTER);
      about.add(heading, BorderLayout.NORTH);
      var details = new ScrollableWidthPanel(new BorderLayout());
      details.add(createReadOnlyTextArea(aboutText()), BorderLayout.NORTH);
      var scroll = ScrollableWidthPanel.scroll(details);
      scroll.setBorder(null);
      about.add(scroll, BorderLayout.CENTER);
      return about;
    }

    private JTextArea createReadOnlyTextArea(final String text) {
      final var textArea = new JTextArea(text);
      textArea.setEditable(false);
      textArea.setLineWrap(true);
      textArea.setWrapStyleWord(true);
      textArea.setFont(UIManager.getFont("Label.font"));
      textArea.setBorder(BorderFactory.createEmptyBorder(
        8,
        8,
        8,
        8
      ));
      textArea.setCaretPosition(0);
      return textArea;
    }

    private String aboutText() {
      return "Hi-C scaffolding and visualization workstation." + System.lineSeparator()
        + System.lineSeparator() + "Authors:" + System.lineSeparator()
        + AttributionInfo.authorsLine() + System.lineSeparator()
        + "License: " + AttributionInfo.licenseLine() + System.lineSeparator()
        + System.lineSeparator()
        + "Portable home: " + this.appHome + System.lineSeparator()
        + "Default data directory: " + defaultDataDir();
    }

    private String buildIdentity() {
      return "Version: " + this.launcherVersion + System.lineSeparator()
        + "JVM revision: " + ru.itmo.ctlab.hict.hict_server.util.BuildVersion.backendRevision() + System.lineSeparator()
        + "WebUI revision: " + ru.itmo.ctlab.hict.hict_server.util.BuildVersion.webuiRevision();
    }

    private JPanel attributionPanel() {
      var form = new FormBuilder();
      form.add(createReadOnlyTextArea("Used software\n\n" + String.join("\n", AttributionInfo.usedSoftwareLines())
        + "\n\nFull third-party notices are kept in package metadata, portable licenses/, runtime/legal, and toolchains/<platform>/share when bundled."));
      for (var publication : AttributionInfo.publications()) {
        var heading = new JLabel(publication.heading());
        heading.putClientProperty("FlatLaf.style", "font: bold");
        form.add(heading);
        form.add(createReadOnlyTextArea(publication.citation()));
        var doi = new JButton("<html><u>" + publication.doi() + "</u></html>");
        doi.getAccessibleContext().setAccessibleName(publication.doi());
        doi.setForeground(UIManager.getColor("HiCT.link"));
        doi.setHorizontalAlignment(SwingConstants.LEADING);
        doi.setContentAreaFilled(false);
        doi.addActionListener(ignored -> openSystemBrowserFromLauncher(publication.doi()));
        form.add(doi);
      }
      return form.panel();
    }

    private float preferredLauncherSize() {
      return this.previewLauncherSize != null ? this.previewLauncherSize
        : LauncherSizing.Size.fromSetting(this.settings.getProperty("launcherSize")).factor();
    }

    private void fitMainWindow(boolean center) {
      if (this.frame != null && this.frame.isShowing())
        LauncherSizing.fitMainWindow(this.frame, preferredLauncherSize(), center);
    }

    private void browsePath(final SettingDescriptor spec, final JTextField field) {
      final var chooser = new JFileChooser();
      chooser.setFileSelectionMode(spec.type() == SettingDescriptor.Kind.DIR
        ? JFileChooser.DIRECTORIES_ONLY
        : JFileChooser.FILES_ONLY);
      final var current = field.getText();
      final var currentPath = current == null || current.isBlank() ? null : safeNormalizePath(current);
      if (currentPath != null) {
        chooser.setSelectedFile(currentPath.toFile());
      }
      if (chooser.showOpenDialog(this.frame) == JFileChooser.APPROVE_OPTION) {
        field.setText(chooser.getSelectedFile().toPath().toAbsolutePath().normalize().toString());
        if ("DATA_DIR".equals(spec.key()) && getFieldValue("PROCESSED_DIR").isBlank()) {
          fields.get("PROCESSED_DIR").setText(chooser.getSelectedFile().toPath().resolve("processed").toString());
        }
      }
    }

    private void startHiCT() {
      if (isProcessAlive()) {
        toggleLog();
        appendLauncherLog("HiCT is already running.");
        return;
      }
      try {
        for (final String key : List.of("HICT_CONVERSION_THREADS", "HICT_HICTK_THREADS", "HICT_ALIGNMENT_THREADS",
          "HICT_SEQUENCE_THREADS", "HICT_MODDOTPLOT_THREADS")) {
          ru.itmo.ctlab.hict.hict_library.util.ProcessingThreads.parse(getFieldValue(key), key);
        }
      } catch (IllegalArgumentException ex) {
        showError("Invalid thread count: use -1 for automatic CPU allocation or a positive integer", ex);
        return;
      }
      try {
        final var gap = getFieldValue("HICT_EXPORT_GAP_LENGTH_BP");
        ru.itmo.ctlab.hict.hict_library.assembly.AssemblyExportSettings.requireGapLength(
          gap.isBlank() ? 1000L : Long.parseLong(gap.trim()));
      } catch (IllegalArgumentException ex) {
        showError("AGP / FASTA output gap length must be a non-negative integer in base pairs", ex);
        return;
      }
      if (!validateBeforeStart()) {
        return;
      }
      saveSettings();

      final Path dataDir;
      final Path tempDir;
      final Path processedDir;
      dataDir = normalizePath(getFieldValue("DATA_DIR"));
      try {
        tempDir = selectExecutableRuntimeTempDir(dataDir);
      } catch (final IOException ex) {
        showWorkingFolderRecovery("HiCT could not use its working folder.", "HICT_TEMP_DIR", ex);
        return;
      }
      try {
        final var defaultProcessed = dataDir.resolve("processed");
        final var configuredProcessed = getFieldValue("PROCESSED_DIR");
        final var requestedProcessed = configuredProcessed.isBlank() ? defaultProcessed : normalizePath(configuredProcessed);
        processedDir = prepareProcessedDirectory(requestedProcessed, defaultProcessed, tempDir);
      } catch (final IOException | RuntimeException ex) {
        showWorkingFolderRecovery("HiCT could not use its processed-data folder.", "PROCESSED_DIR", ex);
        return;
      }

      final var command = buildServerCommand(tempDir);
      final var processBuilder = ServerProcess.builder(command, dataDir);
      final var env = processBuilder.environment();
      applyEnvironment(env, dataDir, tempDir);
      env.put("PROCESSED_DIR", processedDir.toString());
      this.serverShutdownToken = java.util.UUID.randomUUID().toString();
      this.serverShutdownUri = URI.create("http://127.0.0.1:" + normalizedPort("HICT_PORT", "8080") + "/shutdown");
      env.put("HICT_LAUNCHER_SHUTDOWN_TOKEN", this.serverShutdownToken);
      env.remove("HICT_UPDATE_STATE_FILE");
      if (this.updateUi != null && !"1".equals(System.getenv("HICT_UPDATE_DISABLE"))) {
        env.put("HICT_UPDATE_STATE_FILE", this.updateUi.statusFile().toString());
      }

      appendLauncherLog("Starting HiCT with DATA_DIR=" + dataDir);
      appendLauncherLog("Runtime temp directory: " + tempDir);
      appendLauncherLog("Processed/cache directory: " + processedDir);
      appendLauncherLog("Native processing launch mode: " + selectedNativeProcessingMode().label);
      appendLauncherLog("Command: " + String.join(" ", command));

      this.lastExitCode = null;
      this.lastAutosave = null;
      this.stopRequested = false;
      this.sessionStatus = SessionStatus.EMPTY;
      this.readyProcess = null;
      this.exitedBeforeReady = false;
      try {
        this.serverProcess = processBuilder.start();
        readProcessOutput(this.serverProcess);
      } catch (final IOException ex) {
        this.serverProcess = null;
        showError("Failed to start HiCT", ex);
        return;
      }

      updateButtons();
      if (this.openAfterStart) {
        waitAndOpenWebUi(this.serverProcess);
      }
    }

    private int parsePort() {
      final var text = normalizedPort("HICT_PORT", "8080");
      final int port;
      try {
        port = Integer.parseInt(text.trim());
      } catch (final NumberFormatException ex) {
        throw new IllegalArgumentException("Port must be an integer from 1024 to 65535 (got '" + text + "').");
      }
      if (port < 1024 || port > 65535) {
        throw new IllegalArgumentException("Port must be an integer from 1024 to 65535 (got " + port + ").");
      }
      return port;
    }

    private String checkPortBindable(final String host, final int port) {
      try (var socket = new ServerSocket()) {
        if (!isWindows()) {
          socket.setReuseAddress(true);
        }
        final InetAddress address = host.isBlank() ? null : InetAddress.getByName(host);
        socket.bind(new InetSocketAddress(address, port));
        return null;
      } catch (final UnknownHostException ex) {
        return "Bind host '" + host + "' cannot be resolved.";
      } catch (final IOException | RuntimeException ex) {
        return "Port " + port + " is used by another program. Choose another port, for example 8765, or stop that program.";
      }
    }

    /** Checks everything that commonly makes the server fail right after start; reports the first problem. */
    private boolean validateBeforeStart() {
      final int port;
      try {
        port = parsePort();
      } catch (final IllegalArgumentException ex) {
        showErrorMessage("Invalid port", ex.getMessage());
        return false;
      }
      final var host = getFieldValue("HICT_BIND_HOST");
      final var portProblem = checkPortBindable(host, port);
      if (portProblem != null) {
        showErrorMessage("Cannot start HiCT", portProblem);
        return false;
      }
      final var dataDir = safeNormalizePath(getFieldValue("DATA_DIR"));
      if (dataDir == null) {
        showErrorMessage("Cannot start HiCT", "DATA_DIR is not a valid path.");
        return false;
      }
      try {
        Files.createDirectories(dataDir);
      } catch (final IOException | RuntimeException ex) {
        showErrorMessage("Cannot start HiCT", "DATA_DIR cannot be created: " + dataDir + " (" + ex.getMessage() + ")");
        return false;
      }
      if (!Files.isReadable(dataDir)) {
        showErrorMessage("Cannot start HiCT", "The data directory cannot be read: " + dataDir);
        return false;
      }
      boolean loopback;
      try {
        loopback = !host.isBlank() && InetAddress.getByName(host).isLoopbackAddress();
      } catch (final UnknownHostException ex) {
        loopback = false;
      }
      if (!loopback) {
        return JOptionPane.showConfirmDialog(
          this.frame,
          "The server will listen on " + (host.isBlank() ? "all interfaces" : host)
            + ", not only on this computer." + System.lineSeparator()
            + "Anyone on the network can open this session. Continue?",
          "Network access",
          JOptionPane.YES_NO_OPTION,
          JOptionPane.WARNING_MESSAGE
        ) == JOptionPane.YES_OPTION;
      }
      return true;
    }

    private List<String> buildServerCommand(final Path tempDir) {
      final var command = new ArrayList<String>();
      command.add(resolveJavaExecutable());
      final long usable = PerformancePresets.system().physicalBytes();
      command.add("-Xmx" + ru.itmo.ctlab.hict.hict_server.workers.WorkerMemoryBudget.serverHeapBytes(usable));
      command.add("-DAUTO_OPEN_BROWSER=false");
      command.add("-DSERVE_WEBUI=true");
      final boolean windows = isWindows();
      if (!windows) command.add("-Djava.io.tmpdir=" + tempDir);
      final var extraJvmOptions = splitCommandLine(getFieldValue("HICT_JAVA_OPTS"));
      if (extraJvmOptions.isEmpty() && System.getProperty("os.name", "").startsWith("Linux")) {
        command.addAll(List.of("-Xms64m", "-XX:MinHeapFreeRatio=15", "-XX:MaxHeapFreeRatio=30"));
      } else {
        command.addAll(extraJvmOptions);
      }
      if (windows) {
        command.add("-Djava.io.tmpdir=" + tempDir);
        command.add("-Dvertx.cacheDirBase=" + tempDir.resolve("vertx-cache"));
      }
      command.add("-DHICT_LOG_LEVEL=" + selectedLogLevel());

      if (this.jarPath != null && Files.isRegularFile(this.jarPath)) {
        command.add("-jar");
        command.add(this.jarPath.toString());
      } else {
        command.add("-cp");
        command.add(System.getProperty("java.class.path"));
        command.add(HictCli.class.getName());
      }
      command.add("start-server");
      return command;
    }

    private Path selectExecutableRuntimeTempDir(final Path dataDir) throws IOException {
      final var candidates = new ArrayList<Path>();
      addTempCandidate(candidates, firstNonBlank(getFieldValue("HICT_TEMP_DIR"), System.getenv("HICT_EXEC_TEMP_DIR")));
      if (isWindows()) {
        final var localAppData = safeNormalizePath(System.getenv("LOCALAPPDATA"));
        if (localAppData != null) {
          addTempCandidate(candidates, localAppData.resolve("HiCT/runtime").toString());
        }
      }
      addTempCandidate(candidates, dataDir.resolve("tmp").toString());
      addTempCandidate(
        candidates,
        Path.of(System.getProperty("java.io.tmpdir", "."))
          .resolve("hict-runtime-" + Integer.toHexString(Objects.hash(this.appHome.toString())))
          .toString()
      );
      addTempCandidate(candidates, this.appHome.resolve("tmp").toString());

      final var windowsPaths = new WindowsPaths(System::getenv);
      for (final var candidate : candidates) {
        final var normalizedCandidate = candidate.toAbsolutePath().normalize();
        final var selected = windowsPaths.runtimeTemp(normalizedCandidate, LauncherWindow::prepareRuntimeDirectory);
        if (selected != null) {
          if (!selected.equals(normalizedCandidate)) {
            final var note = "Contains non-ASCII characters. HiCT uses " + selected + " for Java temporary files instead.";
            appendLauncherLog(note);
          }
          return selected;
        }
        appendLauncherLog("Runtime temp candidate is unusable, trying the next folder: " + normalizedCandidate);
      }

      throw new IOException("No usable runtime temp directory was found. Check the HiCT working folder or HICT_TEMP_DIR.");
    }

    private static Path prepareProcessedDirectory(Path requested, Path defaultDirectory, Path runtime) throws IOException {
      try {
        Files.createDirectories(requested);
        Files.delete(Files.createTempFile(requested, "hict-write-test-", ".tmp"));
        return requested;
      } catch (IOException unavailable) {
        if (!requested.equals(defaultDirectory)) {
          throw new IOException("Choose a writable Processed/cache directory: " + requested, unavailable);
        }
        final var fallback = runtime.resolve("processed");
        Files.createDirectories(fallback);
        Files.delete(Files.createTempFile(fallback, "hict-write-test-", ".tmp"));
        return fallback;
      }
    }

    private void addTempCandidate(final List<Path> candidates, final String rawPath) {
      if (rawPath == null || rawPath.isBlank()) {
        return;
      }
      final var candidate = safeNormalizePath(rawPath);
      if (candidate == null) return;
      if (candidates.stream().noneMatch(existing -> existing.equals(candidate))) {
        candidates.add(candidate);
      }
    }

    private void showWorkingFolderRecovery(String message, String key, Exception failure) {
      final var details = new java.io.StringWriter();
      failure.printStackTrace(new java.io.PrintWriter(details));
      appendLauncherLog(message + " " + failure);
      final var actions = new String[]{"Choose working folder…", "Copy details", "Cancel"};
      while (true) {
        final int action = JOptionPane.showOptionDialog(this.frame,
          message + System.lineSeparator() + "Choose a folder you can write to, then retry.",
          "HiCT Launcher", JOptionPane.DEFAULT_OPTION, JOptionPane.ERROR_MESSAGE,
          null, actions, actions[0]);
        if (action == 0) {
          final var chooser = new JFileChooser();
          chooser.setDialogTitle("Choose a working folder for HiCT");
          chooser.setFileSelectionMode(JFileChooser.DIRECTORIES_ONLY);
          if (chooser.showDialog(this.frame, "Use folder and retry") == JFileChooser.APPROVE_OPTION) {
            this.fields.get(key).setText(chooser.getSelectedFile().toPath().toAbsolutePath().normalize().toString());
            SwingUtilities.invokeLater(this::startHiCT);
          }
          return;
        }
        if (action != 1) return;
        try {
          java.awt.Toolkit.getDefaultToolkit().getSystemClipboard()
            .setContents(new StringSelection(message + System.lineSeparator() + details), null);
        } catch (IllegalStateException busy) {
          appendLauncherLog("The clipboard is temporarily unavailable. See Console logs for details.");
        }
      }
    }

    private static boolean prepareRuntimeDirectory(final Path directory) {
      try {
        Files.createDirectories(directory);
        return canUseRuntimeDirectory(directory);
      } catch (final IOException ex) {
        return false;
      }
    }

    private static boolean canUseRuntimeDirectory(final Path directory) {
      Path probe = null;
      try {
        if (isWindows()) {
          probe = Files.createTempFile(directory, "hict-write-test-", ".tmp");
          Files.writeString(probe, "HiCT", StandardCharsets.UTF_8);
          return true;
        }
        probe = Files.createTempFile(directory, "hict-exec-test-", ".sh");
        Files.writeString(probe, "#!/bin/sh\nexit 0\n", StandardCharsets.UTF_8);
        probe.toFile().setExecutable(true, true);
        return runProbe(new ProcessBuilder(probe.toString()));
      } catch (final IOException ex) {
        return false;
      } finally {
        if (probe != null) {
          try {
            Files.deleteIfExists(probe);
          } catch (final IOException ignored) {
            // Best-effort cleanup only.
          }
        }
      }
    }

    private static boolean runProbe(final ProcessBuilder processBuilder) throws IOException {
      processBuilder.redirectOutput(ProcessBuilder.Redirect.DISCARD);
      processBuilder.redirectError(ProcessBuilder.Redirect.DISCARD);
      final var process = processBuilder.start();
      try {
        if (!process.waitFor(5, TimeUnit.SECONDS)) {
          process.destroyForcibly();
          return false;
        }
        return process.exitValue() == 0;
      } catch (final InterruptedException ex) {
        Thread.currentThread().interrupt();
        process.destroyForcibly();
        return false;
      }
    }

    private void applyEnvironment(final Map<String, String> env, final Path dataDir, final Path tempDir) {
      putIfNotBlank(env, "DATA_DIR", dataDir.toString());
      for (final var spec : ENVIRONMENT_SETTINGS) {
        if ("DATA_DIR".equals(spec.key()) || "HICT_JAVA_OPTS".equals(spec.key())) {
          continue;
        }
        putIfNotBlank(env, spec.key(), effectiveConfigValueForEnvironment(spec.key()));
      }
      env.put("SERVE_WEBUI", "true");
      env.put("AUTO_OPEN_BROWSER", "false");
      env.put("HICT_LOG_LEVEL", selectedLogLevel());
      env.put("HICT_TEMP_DIR", tempDir.toString());
      if (isWindows()) {
        env.put("TMP", tempDir.toString());
        env.put("TEMP", tempDir.toString());
      } else {
        env.putIfAbsent("TMP", tempDir.toString());
        env.putIfAbsent("TEMP", tempDir.toString());
      }
      final var nativeProcessingMode = selectedNativeProcessingMode();
      if (nativeProcessingMode == NativeProcessingMode.JAVA) {
        env.put("HICT_NATIVE_PROCESSING", "0");
        env.remove("HICT_NATIVE_VARIANT");
        env.remove("HICT_NATIVE_DISABLE_AVX512");
      } else {
        env.put("HICT_NATIVE_PROCESSING", "1");
        env.put("HICT_NATIVE_VARIANT", nativeProcessingMode.wireName);
        if (nativeProcessingMode == NativeProcessingMode.AVX2) {
          env.put("HICT_NATIVE_DISABLE_AVX512", "1");
        } else {
          env.remove("HICT_NATIVE_DISABLE_AVX512");
        }
      }
      env.putIfAbsent("HICT_BIND_HOST", "127.0.0.1");
      env.put("HICT_PORT", normalizedPort("HICT_PORT", "8080"));
      env.remove("VXPORT");
      env.remove("WEBUI_PORT");
      env.put("HICT_APP_HOME", this.appHome.toString());
      if (this.jarPath != null) {
        env.put("HICT_JAR_PATH", this.jarPath.toString());
      }

      final var webUiRoot = this.appHome.resolve("webui");
      if (getFieldValue("WEBUI_ROOT").isBlank() && Files.isRegularFile(webUiRoot.resolve("index.html"))) {
        env.put("WEBUI_ROOT", webUiRoot.toString());
      }
      final var platformToolchain = this.appHome.resolve("toolchains").resolve(platformId());
      if (getFieldValue("HICT_TOOLCHAIN_DIR").isBlank() && Files.isRegularFile(platformToolchain.resolve("manifest.json"))) {
        env.put("HICT_TOOLCHAIN_DIR", platformToolchain.toString());
      }
      if (!this.browserBundles.isEmpty()) {
        env.put("HICT_BROWSER_DIR", this.browserPayloadRoot.toString());
      }
    }

    private String effectiveConfigValueForEnvironment(final String key) {
      final var value = getFieldValue(key);
      if (isManagedVersionScopedSetting(key)) {
        return effectiveManagedPathValue(key, value);
      }
      if (TOOLCHAIN_EXECUTABLE_SETTING_KEYS.contains(key)) {
        return effectiveExternalExecutableValue(value);
      }
      return value;
    }

    private String effectiveManagedPathValue(final String key, final String rawValue) {
      final var managed = managedDefaultValue(key);
      if (managed.isBlank()) {
        return rawValue;
      }
      if (rawValue == null || rawValue.isBlank()) {
        return managed;
      }
      final var configured = safeNormalizePath(rawValue);
      if (configured == null) {
        return managed;
      }
      final var managedPath = safeNormalizePath(managed);
      if (managedPath != null && configured.equals(managedPath)) {
        return managed;
      }
      if (isStalePortableManagedPath(configured) || !isUsableManagedPath(key, configured)) {
        return managed;
      }
      return rawValue;
    }

    private String effectiveExternalExecutableValue(final String rawValue) {
      if (rawValue == null || rawValue.isBlank()) {
        return "";
      }
      final var configured = safeNormalizePath(rawValue);
      if (configured == null || isStalePortableManagedPath(configured) || !Files.isRegularFile(configured)) {
        return "";
      }
      return rawValue;
    }

    private boolean isUsableManagedPath(final String key, final Path path) {
      return switch (key) {
        case "WEBUI_ROOT" -> Files.isRegularFile(path.resolve("index.html"));
        case "HICT_TOOLCHAIN_DIR" -> Files.isRegularFile(path.resolve("manifest.json"));
        default -> true;
      };
    }

    private boolean isStalePortableManagedPath(final Path path) {
      final var normalized = path.toString().replace('\\', '/');
      return normalized.contains("/HiCT.portable/")
        || normalized.contains("/hict-toolchains/")
        || normalized.contains("/.mount_HiCT-");
    }

    private Path safeNormalizePath(final String rawValue) {
      try {
        return normalizePath(rawValue);
      } catch (final RuntimeException ignored) {
        return null;
      }
    }

    void applyWindowIcons(final JFrame targetFrame) {
      final var icons = loadApplicationIcons();
      if (icons.isEmpty()) {
        return;
      }
      targetFrame.setIconImages(icons);
      try {
        if (Taskbar.isTaskbarSupported()) {
          Taskbar.getTaskbar().setIconImage(icons.get(icons.size() - 1));
        }
      } catch (final UnsupportedOperationException | SecurityException ignored) {
        // Some desktops expose no taskbar/dock icon API to Java.
      }
    }

    private List<Image> loadApplicationIcons() {
      final var icons = new ArrayList<Image>();
      for (int size : new int[]{16, 20, 24, 32, 40, 48, 64, 256}) {
        final var resource = "/icons/hict-app-" + size + ".png";
        try (var stream = HictLauncherGui.class.getResourceAsStream(resource)) {
          if (stream == null) {
            continue;
          }
          final var image = ImageIO.read(stream);
          if (image != null) {
            icons.add(image);
          }
        } catch (final IOException ignored) {
          // Icon loading must never prevent the launcher from starting.
        }
      }
      return List.copyOf(icons);
    }

    private void putIfNotBlank(final Map<String, String> env, final String key, final String value) {
      if (value != null && !value.isBlank()) {
        env.put(key, value.trim());
      }
    }

    private void readProcessOutput(final Process process) {
      this.backgroundExecutor.submit(() -> {
        try {
          ServerProcess.readOutput(process, this::appendServerLog);
        } catch (final IOException ex) {
          appendLauncherLog("Failed to read server output: " + ex.getMessage());
        } finally {
          final int exitCode;
          try {
            exitCode = process.waitFor();
            if (this.serverProcess == process) {
              this.exitedBeforeReady = this.readyProcess != process;
              this.lastExitCode = exitCode;
              if (this.exitedBeforeReady && !this.stopRequested && !this.closing) {
                appendLauncherLog(unexpectedExitMessage(exitCode, false));
              }
            }
            appendLauncherLog("HiCT server process exited with code " + exitCode + ".");
          } catch (final InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            appendLauncherLog("HiCT server process output reader was interrupted.");
          }
          if (this.serverProcess == process) {
            this.serverProcess = null;
          }
          stopBundledBrowsers("because the HiCT server process exited");
          SwingUtilities.invokeLater(() -> {
            if (!this.stopRequested && !this.closing && this.serverProcess == null) {
              updateStatusLabels(false);
              if (this.lastExitCode != null && this.lastExitCode != 0)
                showCrashRecovery(java.time.Instant.now(), this.lastAutosave);
            }
            updateButtons();
          });
        }
      });
    }

    private void waitAndOpenWebUi(final Process process) {
      this.backgroundExecutor.submit(() -> {
        final var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
        while (!this.closing && this.serverProcess == process && process.isAlive() && System.nanoTime() < deadline) {
          if (probeReadiness(process)) {
            SwingUtilities.invokeLater(() -> {
              if (this.serverProcess == process && process.isAlive()) openWebUi();
            });
            return;
          }
          sleepQuietly(800);
        }
        if (this.serverProcess != process || !process.isAlive()) {
          appendLauncherLog("HiCT stopped before the WebUI became reachable; not opening a browser.");
          return;
        }
        appendLauncherLog("WebUI did not become reachable within 90 seconds; use Re-open WebUI after startup completes.");
      });
    }

    private void openWebUi() {
      final var url = webUiLaunchUrl();
      final var selectedMode = selectedBrowserMode();
      final var bundledCandidates = BrowserBundles.select(this.browserBundles, selectedMode.wireName);
      appendLauncherLog("Opening WebUI. Requested browser mode=" + selectedMode.label + ", url=" + url);
      if (!bundledCandidates.isEmpty()) {
        appendLauncherLog("Bundled browser candidates: " + BrowserBundles.browserBundleNames(bundledCandidates));
        for (final var bundle : bundledCandidates) {
          if (tryOpenBundledBrowser(bundle, url)) {
            return;
          }
        }
        appendLauncherLog("Selected bundled browser failed, falling back to the system browser.");
      } else if (selectedMode != BrowserMode.SYSTEM) {
        appendLauncherLog(selectedMode.label + " browser is not bundled, falling back to the system browser.");
      }

      try {
        openSystemBrowser(url);
        appendLauncherLog("Opened WebUI in the system browser: " + url);
      } catch (final Exception ex) {
        showError("Failed to open WebUI", ex);
      }
    }

    private boolean tryOpenBundledBrowser(final BrowserBundle bundle, final String url) {
      return tryOpenBundledBrowser(bundle.bundle(), url);
    }

    private boolean tryOpenBundledBrowser(final Bundle bundle, final String url) {
      final var command = new ArrayList<String>();
      command.add(bundle.executable().toString());
      command.addAll(bundle.arguments());
      command.add(url);
      final var processBuilder = new ProcessBuilder(command)
        .directory(bundle.root().toFile())
        .redirectErrorStream(true);
      processBuilder.environment().put("HICT_ELECTRON_URL", url);
      processBuilder.environment().put("HICT_TAURI_URL", url);
      final var resetKey = "resetBrowser." + (BrowserBundles.isTauriBundle(bundle) ? "tauri" : "electron");
      final boolean resetRequested = getBooleanSetting(resetKey, false);
      if (resetRequested) processBuilder.environment().put("HICT_RESET_WEBUI", "1");
      try {
        appendLauncherLog("Starting bundled browser " + bundle.name()
          + " [engine=" + bundle.engine()
          + ", exe=" + bundle.executable()
          + ", cwd=" + bundle.root() + "]");
        final var process = processBuilder.start();
        if (process.waitFor(1_200, TimeUnit.MILLISECONDS)) {
          final var output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
          appendLauncherLog("Bundled browser " + bundle.name() + " exited immediately with code " + process.exitValue() + ".");
          if (!output.isBlank()) {
            appendLauncherLog(output);
            if (resetRequested) output.lines().forEach(line -> acknowledgeBrowserReset(resetKey, line));
          }
          if (process.exitValue() == 0) {
            appendLauncherLog("Bundled browser can hand off to a GUI child process and exit cleanly; treating this launch as successful.");
            return true;
          }
          return false;
        }
        registerBrowserProcess(process, bundle.name(), resetRequested ? resetKey : null);
        appendLauncherLog("Opened WebUI in bundled browser " + bundle.name() + ": " + url);
        return true;
      } catch (final IOException ex) {
        appendLauncherLog("Bundled browser " + bundle.name() + " failed to start: " + ex.getMessage()
          + " (pathLength=" + bundle.executable().toString().length() + ")");
        return false;
      } catch (final InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        appendLauncherLog("Interrupted while starting bundled browser " + bundle.name() + ".");
        return false;
      }
    }

    private void stopHiCTInBackground(final boolean closeAfterStop) {
      this.backgroundExecutor.submit(() -> {
        stopHiCT();
        if (closeAfterStop) {
          SwingUtilities.invokeLater(() -> {
            this.frame.dispose();
            this.closed.countDown();
          });
        } else {
          SwingUtilities.invokeLater(() -> {
            // Do not hide a failed shutdown behind the ready-to-start card.
            if ((this.serverProcess == null || !this.serverProcess.isAlive())
              && this.browserProcesses.stream().noneMatch(Process::isAlive)) {
                      updateButtons();
            }
          });
        }
      });
    }

    private void stopHiCT() {
      this.stopRequested = true;
      final var process = this.serverProcess;
      if (process == null) {
        appendLauncherLog("No HiCT server process is owned by this launcher.");
        stopBundledBrowsers("because Stop HiCT was requested");
        return;
      }

      stopBundledBrowsers("before stopping HiCT");
      appendLauncherLog("Stopping HiCT server process...");
      try {
        ServerProcess.stop(process, this.httpClient, this.serverShutdownUri, this.serverShutdownToken, this::appendLauncherLog);
      } finally {
        if (this.serverProcess == process) {
          this.serverProcess = null;
        }
        SwingUtilities.invokeLater(this::updateButtons);
      }
    }

    private void acknowledgeBrowserReset(final String resetKey, final String line) {
      // Process survival or GUI handoff does not prove asynchronous data clearing
      // succeeded. Older wrappers without acknowledgements retain the request.
      if (resetKey == null || !"HICT_WEBUI_RESET_COMPLETE".equals(line)) return;
      SwingUtilities.invokeLater(() -> {
        if (this.settings.remove(resetKey) != null) {
          saveSettings();
          appendLauncherLog("Browser storage reset completed: " + resetKey);
        }
      });
    }

    private void registerBrowserProcess(final Process process, final String browserName, final String resetKey) {
      this.browserProcesses.add(process);
      this.backgroundExecutor.submit(() -> {
        try (var reader = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
          String line;
          while ((line = reader.readLine()) != null) {
            appendBrowserLog(browserName, line);
            acknowledgeBrowserReset(resetKey, line);
          }
        } catch (final IOException ex) {
          if (process.isAlive()) {
            appendLauncherLog("Failed to read bundled browser output from " + browserName + ": " + ex.getMessage());
          }
        }
      });
      this.backgroundExecutor.submit(() -> {
        try {
          final var exitCode = process.waitFor();
          appendLauncherLog("Bundled browser " + browserName + " exited with code " + exitCode + ".");
        } catch (final InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          appendLauncherLog("Interrupted while waiting for bundled browser " + browserName + " to exit.");
        } finally {
          this.browserProcesses.remove(process);
        }
      });
    }

    private void stopBundledBrowsers(final String reason) {
      final var runningBrowsers = this.browserProcesses.stream()
        .filter(Process::isAlive)
        .toList();
      if (runningBrowsers.isEmpty()) {
        return;
      }

      appendLauncherLog("Stopping " + runningBrowsers.size() + " bundled browser process(es) " + reason + ".");
      for (final var browserProcess : runningBrowsers) {
        browserProcess.destroy();
      }
      for (final var browserProcess : runningBrowsers) {
        try {
          if (!browserProcess.waitFor(2, TimeUnit.SECONDS) && browserProcess.isAlive()) {
            browserProcess.destroyForcibly();
            browserProcess.waitFor(2, TimeUnit.SECONDS);
          }
        } catch (final InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          appendLauncherLog("Interrupted while stopping bundled browser processes.");
          return;
        }
      }
      this.browserProcesses.removeIf(process -> !process.isAlive());
    }

    private void shutdownAndClose() {
      shutdownAndClose(true);
    }

    private void shutdownAndClose(boolean save) {
      if (this.closing) {
        return;
      }
      this.closing = true;
      if (save) saveSettings();
      if (this.statusTimer != null) {
        this.statusTimer.stop();
      }
      if (this.updateStartupDeadline != null) {
        this.updateStartupDeadline.stop();
      }
      stopHiCTInBackground(true);
      this.backgroundExecutor.shutdown();
    }

    private void pollStatusInBackground() {
      final var process = this.serverProcess;
      this.backgroundExecutor.submit(() -> {
        final var reachable = probeReadiness(process);
        if (this.pendingUpdateStart && process != null && process == this.serverProcess) {
          if (!process.isAlive()) SwingUtilities.invokeLater(this::failPendingUpdateStart);
          else if (reachable) acknowledgePendingUpdate();
        }
        if (!this.pendingUpdateStart && reachable && process != null && process.isAlive()
          && process == this.serverProcess && !this.resumePromptShown && new LauncherUpdates(this.installation).hasSavedSession()) {
          this.resumePromptShown = true;
          SwingUtilities.invokeLater(this::offerSavedSession);
        }
        final SessionStatus session = reachable && process != null
          ? ServerProcess.sessionStatus(this.httpClient, apiUrl("/launcher/session"))
          : SessionStatus.EMPTY;
        var autosave = reachable && process != null && session.filename() != null
          ? ServerProcess.lastAutosave(this.httpClient, apiUrl("/session/autosave/status")) : null;
        SwingUtilities.invokeLater(() -> {
          if (this.serverProcess == process) {
            this.sessionStatus = session;
            if (reachable) this.lastAutosave = autosave;
            updateStatusLabels(reachable);
          }
        });
      });
    }

    private void offerSavedSession() {
      var updates = new LauncherUpdates(this.installation);
      String[] actions = {"Reopen the map", "Don’t reopen"};
      int choice = JOptionPane.showOptionDialog(this.frame, "Reopen the map you had open?", "HiCT Launcher",
        JOptionPane.DEFAULT_OPTION, JOptionPane.QUESTION_MESSAGE, null, actions, actions[0]);
      if (choice < 0) return;
      this.backgroundExecutor.submit(() -> {
        try {
          if (choice == 0) {
            updates.restoreSavedSession(this.httpClient, URI.create(apiUrl("/version")));
            SwingUtilities.invokeLater(this::openWebUi);
          } else updates.discardSavedSession();
        } catch (IOException failure) {
          showError("Could not reopen the HiCT session", failure);
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
        }
      });
    }

    private void acknowledgePendingUpdate() {
      try {
        var update = new LauncherUpdates(this.installation);
        var origin = URI.create(apiUrl("/version"));
        boolean healthy = this.pendingPortableUpdate
          ? update.healthyPortable(this.httpClient, origin, this.launcherVersion)
          : update.healthy(this.httpClient, origin, this.launcherVersion);
        if (healthy) {
          this.pendingUpdateStart = false;
          SwingUtilities.invokeLater(() -> {
            this.updateStartupDeadline.stop();
            appendLauncherLog("HiCT " + this.launcherVersion + " passed its update startup check.");
            if (this.updateUi != null) this.updateUi.updateStarted(this.pendingPortableUpdate && !this.installation.installed());
          });
        }
      } catch (IOException | RuntimeException failure) {
        appendLauncherLog("Waiting for the updated HiCT server: " + failure.getMessage());
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
      }
    }

    private boolean probeReadiness(final Process process) {
      final var reachable = isUrlReachable(apiUrl("/version"));
      if (reachable && process != null && this.serverProcess == process && process.isAlive()) {
        this.readyProcess = process;
      }
      return reachable;
    }

    private void updateStatusLabels(final boolean reachable) {
      renderMainStatus(isProcessAlive(), reachable);
    }

    void renderMainStatus(boolean alive, boolean reachable) {
      renderMainStatus(alive, reachable, this.lastExitCode, this.sessionStatus);
    }

    void renderMainStatus(boolean alive, boolean reachable, Integer exitCode, SessionStatus session) {
      String previousStatus = this.statusLabel.getText();
      this.runningReady = alive && reachable && !this.stopRequested;
      boolean starting = alive && !reachable && !this.stopRequested;
      String failure = exitCode == null || this.stopRequested ? null
        : unexpectedExitMessage(exitCode, !this.exitedBeforeReady);
      String status = "HiCT is not running";
      if (alive) {
        status = this.stopRequested ? "Stopping" : reachable ? "Running" : "Starting (about 10 s)";
      } else if (failure != null) {
        status = "HiCT stopped unexpectedly";
      } else if (reachable) {
        status = "Port in use by another program";
      }
      this.statusLabel.setText(status);
      Color color = failure != null ? new Color(210, 57, 49)
        : this.runningReady ? new Color(18, 183, 106) : starting ? new Color(194, 122, 16) : new Color(152, 162, 179);
      this.statusLabel.setIcon(new javax.swing.Icon() {
        @Override public int getIconWidth() { return LauncherSizing.em(.6); }
        @Override public int getIconHeight() { return LauncherSizing.em(.6); }
        @Override public void paintIcon(Component component, java.awt.Graphics graphics, int x, int y) {
          graphics.setColor(color);
          graphics.fillOval(x, y, getIconWidth(), getIconHeight());
        }
      });
      this.statusLabel.setToolTipText(failure);
      this.startProgress.setVisible(starting || (alive && this.stopRequested));
      this.webUiLinkButton.setText(webUiUrl());
      String detailText = "";
      String name = session.filename();
      if (this.runningReady && name != null && !name.equals(this.displayedMap)) {
        appendLauncherLog("Map: " + name);
      }
      this.displayedMap = this.runningReady ? name : null;
      this.runningDetails.setToolTipText(this.runningReady ? name : null);
      if (this.runningReady) {
        if (name != null) {
          int slash = Math.max(name.lastIndexOf('/'), name.lastIndexOf((char) 92));
          detailText = "Map: " + name.substring(slash + 1).replaceFirst("\\.hict\\.hdf5$", "");
        }
        if (session.heapUsedBytes() > 0) {
          double mb = session.heapUsedBytes() / 1_000_000.0;
          if (!detailText.isEmpty()) detailText += " · ";
          detailText += mb >= 1000 ? String.format(Locale.ROOT, "%.1f GB memory", mb / 1000)
            : String.format(Locale.ROOT, "%.0f MB memory", mb);
        }
      }
      final int previousDetailHeight = this.runningDetails.getPreferredSize().height;
      this.runningDetails.setVisible(!detailText.isBlank());
      if (!detailText.equals(this.runningDetails.getText())) this.runningDetails.setText(detailText);
      updateButtons(alive);
      if (!previousStatus.equals(status) || previousDetailHeight != this.runningDetails.getPreferredSize().height)
        fitMainWindow(false);
    }

    private void updateButtons() {
      updateButtons(isProcessAlive());
    }

    private void updateButtons(boolean alive) {
      this.startButton.setText(this.runningReady ? "Open HiCT" : "Start HiCT");
      this.startButton.setEnabled((this.runningReady || !alive) && !this.closing);
      this.stopButton.setVisible(alive && this.runningReady && !this.closing);
      this.stopButton.setEnabled(!this.stopRequested);
      this.mapsRow.setVisible(!alive);
      this.addressRow.setVisible(this.runningReady);
      if (this.frame != null) this.frame.revalidate();
    }

    private void placeFolderActions(int width) {
      if (this.folderActions == null) return;
      // Use a single control row when the running view fits it but has little height to spare.
      boolean needsRoom = this.runningReady || (this.launcherUpdateBanner != null && this.launcherUpdateBanner.isVisible());
      boolean narrow = needsRoom && width >= LauncherSizing.em(34) && width <= LauncherSizing.em(51)
        && this.normalStatus.getParent() == this.statusCards;
      String caption = dataFolderCaption(narrow);
      if (!caption.equals(this.openDataFolderButton.getText())) this.openDataFolderButton.setText(caption);
      this.openDataFolderButton.setIcon(narrow ? null : LauncherIcon.OPEN_FOLDER);
      this.openProgramFolderButton.setIcon(narrow ? null : LauncherIcon.INSTALLATION);
      boolean inline = narrow;
      if (inline) {
        var layout = (BorderLayout) this.primaryControlRow.getLayout();
        var primary = layout.getLayoutComponent(this.primaryControlRow, BorderLayout.CENTER);
        var body = this.launcherBody.getInsets();
        var card = this.normalStatus.getInsets();
        int available = width - body.left - body.right - card.left - card.right;
        inline = primary.getPreferredSize().width + this.folderActions.getPreferredSize().width + layout.getHgap()
          <= available;
      }
      var parent = inline ? this.primaryControlRow : this.launcherBody;
      if (this.folderActions.getParent() != parent) {
        parent.add(this.folderActions, inline ? BorderLayout.EAST : BorderLayout.SOUTH);
      }
    }

    private NativeProcessingMode selectedNativeProcessingMode() { return this.nativeProcessingMode; }

    private NativeProcessingMode resolveInitialNativeProcessingMode() {
      final var configuredMode = firstNonBlank(
        System.getenv("HICT_LAUNCHER_NATIVE_MODE"),
        this.settings.getProperty("nativeProcessingMode")
      );
      if (configuredMode != null && !configuredMode.isBlank()) {
        if (!"auto".equals(configuredMode.trim().toLowerCase(Locale.ROOT))) {
          final var requested = NativeProcessingMode.fromWireName(configuredMode);
          return hasNativeProcessingMode(requested) ? requested : NativeProcessingMode.JAVA;
        }
      }
      final var nativeProcessingOverride = firstNonBlank(
        System.getenv("HICT_NATIVE_PROCESSING"),
        System.getProperty("hict.native.processing")
      );
      if (nativeProcessingOverride != null && !NativeCpuFeatures.isTruthy(nativeProcessingOverride)) {
        return NativeProcessingMode.JAVA;
      }
      if (nativeProcessingOverride == null || NativeCpuFeatures.isTruthy(nativeProcessingOverride)) {
        final var requestedVariant = firstNonBlank(
          System.getenv("HICT_NATIVE_VARIANT"),
          System.getProperty("hict.native.variant")
        );
        if (requestedVariant != null) {
          if (!"auto".equals(requestedVariant.trim().toLowerCase(Locale.ROOT))) {
            final var requestedMode = NativeProcessingMode.fromWireName(requestedVariant);
            if (hasNativeProcessingMode(requestedMode)) {
              return requestedMode;
            }
          }
        }
        if (hasNativeProcessingMode(NativeProcessingMode.AVX512)) {
          return NativeProcessingMode.AVX512;
        }
        if (hasNativeProcessingMode(NativeProcessingMode.AVX2)) {
          return NativeProcessingMode.AVX2;
        }
        if (hasNativeProcessingMode(NativeProcessingMode.SSE2)) {
          return NativeProcessingMode.SSE2;
        }
      }
      return NativeProcessingMode.JAVA;
    }

    private boolean hasNativeProcessingMode(final NativeProcessingMode mode) {
      return switch (mode) {
        case JAVA -> true;
        case SSE2 -> NativeCpuFeatures.supportsNativeBaseline()
          && (NativeBackends.hasNativeLibraryOverride("hict_native_sse2", this::getFieldValue) || NativeBackends.hasBundledNativeLibrary("hict_native_sse2"));
        case AVX2 -> NativeCpuFeatures.supportsAvx2Core()
          && (NativeBackends.hasNativeLibraryOverride("hict_native", this::getFieldValue) || NativeBackends.hasBundledNativeLibrary("hict_native"));
        case AVX512 -> NativeCpuFeatures.supportsAvx512Core()
          && (NativeBackends.hasNativeLibraryOverride("hict_native_avx512", this::getFieldValue) || NativeBackends.hasBundledNativeLibrary("hict_native_avx512"));
      };
    }

    private String nativeProcessingStatusText() {
      final var sse2 = hasNativeProcessingMode(NativeProcessingMode.SSE2) ? "Generic available" : sse2UnavailableReason();
      final var avx2 = hasNativeProcessingMode(NativeProcessingMode.AVX2) ? "AVX2 available" : avx2UnavailableReason();
      final var avx512 = hasNativeProcessingMode(NativeProcessingMode.AVX512) ? "AVX-512 available" : avx512UnavailableReason();
      return selectedNativeProcessingMode().label + "; " + sse2 + "; " + avx2 + "; " + avx512;
    }

    private String sse2UnavailableReason() {
      if (!NativeCpuFeatures.supportsNativeBaseline()) {
        return "Generic backend unavailable on this CPU/JVM";
      }
      if (!NativeBackends.hasNativeLibraryOverride("hict_native_sse2", this::getFieldValue) && !NativeBackends.hasBundledNativeLibrary("hict_native_sse2")) {
        return "Generic native library unavailable";
      }
      return "Generic backend unavailable";
    }

    private String avx2UnavailableReason() {
      if (!NativeCpuFeatures.supportsAvx2Core()) {
        return "AVX2 unavailable on this CPU/JVM";
      }
      if (!NativeBackends.hasNativeLibraryOverride("hict_native", this::getFieldValue) && !NativeBackends.hasBundledNativeLibrary("hict_native")) {
        return "AVX2 native library unavailable";
      }
      return "AVX2 unavailable";
    }

    private String avx512UnavailableReason() {
      if (!NativeCpuFeatures.supportsAvx512Core()) {
        return "AVX-512 unavailable on this CPU/JVM";
      }
      if (!NativeBackends.hasNativeLibraryOverride("hict_native_avx512", this::getFieldValue) && !NativeBackends.hasBundledNativeLibrary("hict_native_avx512")) {
        return "AVX-512 native library unavailable";
      }
      return "AVX-512 unavailable";
    }

    private BrowserMode selectedBrowserMode() {
      return resolveInitialBrowserMode();
    }

    private BrowserMode resolveInitialBrowserMode() {
      final var configuredMode = firstNonBlank(
        System.getenv("HICT_BROWSER_MODE"),
        this.settings.getProperty("browserMode")
      );
      if (configuredMode != null && !configuredMode.isBlank()) {
        final var requested = BrowserMode.fromWireName(configuredMode);
        return hasBrowserMode(requested) ? requested : preferredBrowserMode();
      }
      return preferredBrowserMode();
    }

    private BrowserMode preferredBrowserMode() {
      if (hasBrowserMode(BrowserMode.TAURI)) {
        return BrowserMode.TAURI;
      }
      if (hasBrowserMode(BrowserMode.ELECTRON)) {
        return BrowserMode.ELECTRON;
      }
      return BrowserMode.SYSTEM;
    }

    private void selectBrowserMode(final BrowserMode mode) {
      this.settings.setProperty("browserMode", (hasBrowserMode(mode) ? mode : preferredBrowserMode()).wireName);
    }

    private boolean hasBrowserMode(final BrowserMode mode) {
      return switch (mode) {
        case SYSTEM -> true;
        case TAURI -> this.browserBundles.stream().anyMatch(BrowserBundles::isTauriBundle);
        case ELECTRON -> this.browserBundles.stream().anyMatch(BrowserBundles::isElectronBundle);
      };
    }

    private void openSystemBrowserFromLauncher(final String url) {
      try {
        openSystemBrowser(url);
        appendLauncherLog("Opened " + url + " in the system browser.");
      } catch (final IOException ex) {
        showError("Failed to open " + url, ex);
      }
    }

    private boolean isProcessAlive() {
      final var process = this.serverProcess;
      return process != null && process.isAlive();
    }

    private boolean isUrlReachable(final String url) {
      try {
        final var request = HttpRequest.newBuilder(URI.create(url))
          .timeout(Duration.ofMillis(800))
          .GET()
          .build();
        final var response = this.httpClient.send(request, HttpResponse.BodyHandlers.discarding());
        return response.statusCode() >= 200 && response.statusCode() < 300;
      } catch (final Exception ignored) {
        return false;
      }
    }

    private String apiUrl(final String path) {
      return "http://" + clientHost() + ":" + normalizedPort("HICT_PORT", "8080") + path;
    }

    private String webUiUrl() {
      return "http://" + clientHost() + ":" + normalizedPort("HICT_PORT", "8080") + "/";
    }

    private String webUiLaunchUrl() {
      var query = getBooleanSetting("joinRunningSessionOnOpen", true) ? "" : "&attach=0";
      return webUiUrl() + "?hict_launch=" + System.currentTimeMillis() + query;
    }

    private String clientHost() {
      final var bindHost = getFieldValue("HICT_BIND_HOST");
      if (bindHost.isBlank() || "0.0.0.0".equals(bindHost) || "::".equals(bindHost) || "[::]".equals(bindHost)) {
        return "127.0.0.1";
      }
      return bindHost;
    }

    private String normalizedPort(final String key, final String fallback) {
      final var value = getFieldValue(key);
      if (value.isBlank()) {
        return fallback;
      }
      return value.trim();
    }

    private String getFieldValue(final String key) {
      final var field = this.fields.get(key);
      return field == null || field.getText() == null ? "" : field.getText().trim();
    }

    private String resolveInitialValue(final SettingDescriptor spec) {
      String env = environmentValue(spec.key());
      if (env != null) return env;
      if ("DATA_DIR".equals(spec.key()) && "1".equals(System.getenv("HICT_LAUNCHER_SELECTED_DATA_DIR"))) {
        return defaultDataDir().toString();
      }
      String saved = "HICT_PORT".equals(spec.key())
        ? this.settings.getProperty(spec.key(), this.settings.getProperty("WEBUI_PORT"))
        : this.settings.getProperty(spec.key());
      return saved != null ? saved : defaultSettingValue(spec);
    }

    private String resolveEnvironmentOrDefault(SettingDescriptor descriptor) {
      var env = environmentValue(descriptor.key());
      return env == null ? defaultSettingValue(descriptor) : env;
    }

    private String defaultSettingValue(SettingDescriptor spec) {
      return switch (spec.key()) {
        case "DATA_DIR" -> defaultDataDir().toString();
        case "PROCESSED_DIR" -> defaultDataDir().resolve("processed").toString();
        case "WEBUI_ROOT", "HICT_TOOLCHAIN_DIR" -> managedDefaultValue(spec.key());
        case "browserMode" -> preferredBrowserMode().wireName;
        case "updateChannel" -> defaultUpdateChannel();
        default -> spec.defaultValue();
      };
    }

    private Path defaultDataDir() {
      var configured = LauncherInstallation.configuredMapsDirectory();
      if (configured != null) return configured;
      final var explicit = firstNonBlank(
        System.getenv("DATA_DIR"),
        System.getenv("HICT_PORTABLE_DATA_DIR")
      );
      if (explicit != null) {
        return normalizePath(explicit);
      }
      if (this.installation.systemWide()) return this.installation.windowsDataDefault().path();
      return this.appHome;
    }

    private Path suggestedPortableDataDirectory() {
      String suggested = firstNonBlank(System.getenv("HICT_PORTABLE_DATA_DIR"));
      return suggested == null ? this.appHome : normalizePath(suggested);
    }

    private void chooseInstallationData(Path selected) {
      this.fields.get("DATA_DIR").setText(selected.toString());
      this.dataFolderPath.setPath(selected.toString());
    }

    private void loadSettings() {
      final var configPath = settingsPath();
      Path readable = configPath;
      if (!Files.isRegularFile(configPath) && this.installation.canInstall()
        && configPath.equals(installedSettingsPath())) {
        readable = defaultDataDir().resolve(".hict-launcher.properties");
      }
      if (!Files.isRegularFile(readable)) {
        this.settings.setProperty(SETTINGS_APP_VERSION_KEY, this.launcherVersion);
        return;
      }
      try {
        LauncherSettingsStore.read(readable, this.settings);
        sanitizeSettingsForCurrentPackage(configPath);
      } catch (final IOException ex) {
        appendLogEarly("Could not load launcher settings from " + configPath + ": " + ex.getMessage());
      }
    }

    private void saveSettings() {
      for (final var spec : ENVIRONMENT_SETTINGS) {
        if (environmentValue(spec.key()) != null) continue;
        final var value = getFieldValue(spec.key());
        if (value.isBlank() && !this.settings.containsKey(spec.key())) continue;
        if (isManagedVersionScopedSetting(spec.key()) && value.equals(managedDefaultValue(spec.key()))) {
          this.settings.remove(spec.key());
        } else {
          this.settings.setProperty(spec.key(), value);
        }
      }
      this.settings.setProperty(SETTINGS_APP_VERSION_KEY, this.launcherVersion);
      this.settings.setProperty("openAfterStart", Boolean.toString(this.openAfterStart));
      if (environmentValue("browserMode") == null) this.settings.setProperty("browserMode", selectedBrowserMode().wireName);
      if (environmentValue("logLevel") == null) this.settings.setProperty("logLevel", selectedLogLevel());
      final var configPath = settingsPath();
      try {
        final var parent = configPath.getParent();
        if (parent != null) {
          Files.createDirectories(parent);
        }
      } catch (final IOException | RuntimeException ex) {
        appendLauncherLog("Could not save launcher settings to " + configPath + ": " + ex.getMessage());
        return;
      }
      try {
        LauncherSettingsStore.saveIfChanged(configPath, this.settings);
      } catch (final IOException ex) {
        appendLauncherLog("Could not save launcher settings to " + configPath + ": " + ex.getMessage());
      }
    }

    private void persistSettingsMigration(final Path configPath) {
      try {
        Files.createDirectories(configPath.getParent());
        LauncherSettingsStore.write(configPath, this.settings);
      } catch (final IOException ex) {
        appendLogEarly("Could not persist launcher settings migration to " + configPath + ": " + ex.getMessage());
      }
    }

    private void sanitizeSettingsForCurrentPackage(final Path configPath) {
      final var resetKeys = new ArrayList<String>();
      for (final var key : VERSION_SCOPED_SETTING_KEYS) {
        final var value = this.settings.getProperty(key);
        if (value == null || value.isBlank()) {
          continue;
        }
        final var effective = effectiveManagedPathValue(key, value);
        if (!Objects.equals(value.trim(), effective.trim())) {
          this.settings.remove(key);
          resetKeys.add(key);
        }
      }
      for (final var key : TOOLCHAIN_EXECUTABLE_SETTING_KEYS) {
        final var value = this.settings.getProperty(key);
        if (value == null || value.isBlank()) {
          continue;
        }
        if (effectiveExternalExecutableValue(value).isBlank()) {
          this.settings.remove(key);
          resetKeys.add(key);
        }
      }
      if (resetKeys.isEmpty()) {
        return;
      }
      this.settingsMigrationNotice = "Launcher settings contained stale paths from an older HiCT package. "
        + "The current bundled paths will be used instead: "
        + String.join(", ", resetKeys)
        + ".";
      persistSettingsMigration(configPath);
    }

    private boolean isManagedVersionScopedSetting(final String key) {
      return VERSION_SCOPED_SETTING_KEYS.contains(key);
    }

    private String managedDefaultValue(final String key) {
      return switch (key) {
        case "WEBUI_ROOT" -> Files.isRegularFile(this.appHome.resolve("webui").resolve("index.html"))
          ? this.appHome.resolve("webui").toString()
          : "";
        case "HICT_TOOLCHAIN_DIR" -> Files.isRegularFile(this.appHome.resolve("toolchains").resolve(platformId()).resolve("manifest.json"))
          ? this.appHome.resolve("toolchains").resolve(platformId()).toString()
          : "";
        default -> "";
      };
    }

    private boolean getBooleanSetting(final String key, final boolean fallback) {
      final var value = this.settings.getProperty(key);
      if (value == null || value.isBlank()) {
        return fallback;
      }
      return "true".equalsIgnoreCase(value) || "1".equals(value) || "yes".equalsIgnoreCase(value);
    }

    private Path settingsPath() {
      if (this.installation.canInstall() && firstNonBlank(System.getenv("HICT_LAUNCHER_CONFIG")) == null) {
        Path existingPortableSettings = defaultDataDir().resolve(".hict-launcher.properties");
        if (!this.installation.installed() && Files.isRegularFile(existingPortableSettings)) return existingPortableSettings;
        return installedSettingsPath();
      }
      return LauncherSettingsStore.path(defaultDataDir());
    }

    private Path installedSettingsPath() {
      return this.installation.manager().paths().config().resolve("launcher.properties");
    }

    private void appendLog(final String message) {
      final var line = "[" + LocalTime.now().format(LOG_TIME_FORMAT) + "] " + message + System.lineSeparator();
      if (this.logArea == null) {
        appendLogEarly(message);
        return;
      }
      SwingUtilities.invokeLater(() -> {
        this.logArea.append(line);
        final var length = this.logArea.getDocument().getLength();
        if (length > MAX_LOG_CHARS) {
          this.logArea.replaceRange("", 0, length - MAX_LOG_CHARS);
        }
        if (this.followLogCheckbox == null || this.followLogCheckbox.isSelected()) {
          this.logArea.setCaretPosition(this.logArea.getDocument().getLength());
        }
      });
    }

    private void appendLauncherLog(final String message) {
      appendLog("Launcher | " + message);
    }

    private void appendServerLog(final String message) {
      appendLog("Server   | " + message);
    }

    private void appendBrowserLog(final String browserName, final String message) {
      appendLog("Browser  | " + browserName + " | " + message);
    }

    private void appendLogEarly(final String message) {
      System.err.println("[HiCT launcher] " + message);
    }

    private void showError(final String title, final Exception ex) {
      appendLauncherLog(title + ": " + ex.getMessage());
      SwingUtilities.invokeLater(() -> JOptionPane.showMessageDialog(
        this.frame,
        title + System.lineSeparator() + ex.getMessage(),
        "HiCT Launcher",
        JOptionPane.ERROR_MESSAGE
      ));
    }

    private void showErrorMessage(final String title, final String message) {
      appendLauncherLog(title + ": " + message);
      SwingUtilities.invokeLater(() -> JOptionPane.showMessageDialog(
        this.frame,
        title + System.lineSeparator() + message,
        "HiCT Launcher",
        JOptionPane.ERROR_MESSAGE
      ));
    }

    private static String detectLauncherVersion(final Path appHome) {
      try (var stream = HictLauncherGui.class.getResourceAsStream("/version.txt")) {
        if (stream != null) {
          final var version = new String(stream.readAllBytes(), StandardCharsets.UTF_8).trim();
          if (!version.isBlank()) {
            return version;
          }
        }
      } catch (final IOException ignored) {
        // Fall through to filesystem/version fallback.
      }
      if (appHome != null) {
        final var versionPath = appHome.resolve("version.txt");
        if (Files.isRegularFile(versionPath)) {
          try {
            final var version = Files.readString(versionPath, StandardCharsets.UTF_8).trim();
            if (!version.isBlank()) {
              return version;
            }
          } catch (final IOException ignored) {
            // Fall through to explicit unknown marker.
          }
        }
      }
      return "unknown";
    }

    private static Path detectAppHome() {
      final var explicit = firstNonBlank(System.getenv("HICT_APP_HOME"), System.getProperty("HICT_APP_HOME"));
      if (explicit != null) {
        return normalizePath(explicit);
      }
      final var jarPath = detectJarPath(null);
      if (jarPath != null) {
        final var parent = jarPath.getParent();
        if (parent != null && "lib".equals(parent.getFileName().toString())) {
          final var appHome = parent.getParent();
          if (appHome != null) {
            return appHome.toAbsolutePath().normalize();
          }
        }
        if (parent != null) {
          return parent.toAbsolutePath().normalize();
        }
      }
      return Path.of(".").toAbsolutePath().normalize();
    }

    private static Path detectJarPath(final Path appHome) {
      final var explicit = firstNonBlank(System.getenv("HICT_JAR_PATH"), System.getProperty("HICT_JAR_PATH"));
      if (explicit != null) {
        final var explicitPath = normalizePath(explicit);
        if (Files.isRegularFile(explicitPath)) {
          return explicitPath;
        }
      }
      if (appHome != null) {
        final var appJar = appHome.resolve("lib").resolve("hict.jar");
        if (Files.isRegularFile(appJar)) {
          return appJar.toAbsolutePath().normalize();
        }
      }
      try {
        final var location = HictCli.class.getProtectionDomain().getCodeSource().getLocation();
        if (location != null && "file".equalsIgnoreCase(location.getProtocol())) {
          final var candidate = Path.of(location.toURI()).toAbsolutePath().normalize();
          if (Files.isRegularFile(candidate) && candidate.getFileName().toString().endsWith(".jar")) {
            return candidate;
          }
        }
      } catch (final Exception ignored) {
        // Gradle/source launches use classpath mode below.
      }
      return null;
    }

    private static Path detectBrowserPayloadRoot(final Path appHome) {
      final var explicit = firstNonBlank(System.getenv("HICT_BROWSER_DIR"), System.getProperty("HICT_BROWSER_DIR"));
      return explicit == null
        ? appHome.resolve("browsers").resolve(platformId())
        : normalizePath(explicit);
    }

    private static String resolveJavaExecutable() {
      final var javaHome = Path.of(System.getProperty("java.home"));
      final var executableName = isWindows() ? "javaw.exe" : "java";
      final var candidate = javaHome.resolve("bin").resolve(executableName);
      if (Files.isRegularFile(candidate)) {
        return candidate.toString();
      }
      return executableName;
    }

    private static void openSystemBrowser(final String url) throws IOException {
      if (Desktop.isDesktopSupported() && Desktop.getDesktop().isSupported(Desktop.Action.BROWSE)) {
        Desktop.getDesktop().browse(URI.create(url));
        return;
      }
      if (isWindows()) {
        new ProcessBuilder("rundll32", "url.dll,FileProtocolHandler", url).start();
        return;
      }
      if (isMac()) {
        new ProcessBuilder("open", url).start();
        return;
      }
      new ProcessBuilder("xdg-open", url).start();
    }

    private static List<String> splitCommandLine(final String value) {
      final var result = new ArrayList<String>();
      if (value == null || value.isBlank()) {
        return result;
      }
      final var current = new StringBuilder();
      boolean inSingleQuote = false;
      boolean inDoubleQuote = false;
      boolean escaping = false;
      for (int i = 0; i < value.length(); i++) {
        final var ch = value.charAt(i);
        if (escaping) {
          current.append(ch);
          escaping = false;
          continue;
        }
        if (ch == '\\') {
          escaping = true;
          continue;
        }
        if (ch == '\'' && !inDoubleQuote) {
          inSingleQuote = !inSingleQuote;
          continue;
        }
        if (ch == '"' && !inSingleQuote) {
          inDoubleQuote = !inDoubleQuote;
          continue;
        }
        if (Character.isWhitespace(ch) && !inSingleQuote && !inDoubleQuote) {
          if (!current.isEmpty()) {
            result.add(current.toString());
            current.setLength(0);
          }
          continue;
        }
        current.append(ch);
      }
      if (!current.isEmpty()) {
        result.add(current.toString());
      }
      return result;
    }

    private static Path normalizePath(final String path) {
      return Path.of(path).toAbsolutePath().normalize();
    }

    private static String firstNonBlank(final String... values) {
      for (final var value : values) {
        if (value != null && !value.isBlank()) {
          return value.trim();
        }
      }
      return null;
    }

    private static String platformId() {
      if (isWindows()) {
        return "windows_x86_64";
      }
      if (isMac()) {
        return "macos_x86_64";
      }
      return "linux_x86_64";
    }

    private static boolean isWindows() {
      return System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("win");
    }

    private static boolean isMac() {
      final var osName = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
      return osName.contains("mac") || osName.contains("darwin");
    }

    private static void sleepQuietly(final long millis) {
      try {
        Thread.sleep(millis);
      } catch (final InterruptedException interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

}
