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

import ru.itmo.ctlab.hict.hict_server.util.WindowsPaths;
import ru.itmo.ctlab.hict.hict_server.launcher.core.BrowserBundles;
import ru.itmo.ctlab.hict.hict_server.launcher.core.BrowserBundles.Bundle;
import ru.itmo.ctlab.hict.hict_server.launcher.core.LauncherSettingsStore;
import ru.itmo.ctlab.hict.hict_server.launcher.core.NativeBackends;
import ru.itmo.ctlab.hict.hict_server.launcher.core.ServerProcess;
import ru.itmo.ctlab.hict.hict_server.launcher.core.ServerProcess.SessionStatus;
import ru.itmo.ctlab.hict.hict_server.launcher.update.LauncherUpdates;
import ru.itmo.ctlab.hict.hict_server.launcher.update.LauncherUpdateUi;
import ru.itmo.ctlab.hict.hict_server.launcher.update.UpdateClient;
import ru.itmo.ctlab.hict.hict_server.launcher.install.InstallationDialogs;
import ru.itmo.ctlab.hict.hict_server.launcher.install.LauncherInstallation;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.FormBuilder;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.LauncherIcon;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.PathField;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.ScrollableWidthPanel;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.Theme;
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
import javax.swing.DefaultListCellRenderer;
import javax.swing.JComboBox;
import javax.swing.JComponent;
import javax.swing.JList;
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
import java.awt.Container;
import java.awt.Cursor;
import java.awt.Desktop;
import java.awt.Dimension;
import java.awt.FlowLayout;
import java.awt.Font;
import java.awt.GraphicsConfiguration;
import java.awt.GraphicsDevice;
import java.awt.GraphicsEnvironment;
import java.awt.Image;
import java.awt.HeadlessException;
import java.awt.Insets;
import java.awt.MouseInfo;
import java.awt.Rectangle;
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
    private JPanel homePanel;
    private JPanel logDrawer;
    private JPanel mapsRow;
    private JPanel addressRow;
    private JPanel opensInRow;
    private JTextArea runningDetails;
    private JButton viewLogButton;
    private JButton logButton;
    private boolean rebuildingBrowserSelection;
    private boolean runningReady;
    private volatile SessionStatus sessionStatus = SessionStatus.EMPTY;
    private JTextArea logArea;
    private JLabel statusLabel;
    private JTextArea runtimeTempNote;
    private JProgressBar startProgress;
    private PathField dataFolderPath;
    private JCheckBox followLogCheckbox;
    private JButton webUiLinkButton;
    private JButton startButton;
    private JButton stopButton;
    private JButton configureButton;
    private JComboBox<BrowserMode> browserPicker;
    private Timer statusTimer;
    private Timer updateStartupDeadline;
    private volatile boolean pendingUpdateStart;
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
      this.httpClient = HttpClient.newBuilder()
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
      Theme.fromSetting(this.settings.getProperty("theme")).apply();

      this.frame = new JFrame("HiCT Launcher");
      applyWindowIcons(this.frame);
      this.frame.setDefaultCloseOperation(WindowConstants.DO_NOTHING_ON_CLOSE);
      this.frame.setMinimumSize(new Dimension(480, 400));
      this.frame.setPreferredSize(new Dimension(560, 430));
      this.installationDialogs = new InstallationDialogs(this.frame, this.installation,
        () -> safeNormalizePath(getFieldValue("DATA_DIR")), this::suggestedPortableDataDirectory,
        this::chooseInstallationData, () -> !isProcessAlive(), () -> shutdownAndClose(false));
      this.updateUi = createUpdateUi();
      this.frame.setContentPane(createMainPanel());
      configureShortcuts();
      this.frame.addWindowListener(new WindowAdapter() {
        @Override
        public void windowClosing(final WindowEvent e) {
          requestStop(true);
        }
      });

      updateBrowserPickerToolTip();
      updateStatusLabels(false);
      this.statusTimer = new Timer(1_000, ignored -> pollStatusInBackground());
      this.statusTimer.setInitialDelay(0);
      this.statusTimer.start();

      this.frame.pack();
      clampFrameToScreen();
      centerFrameOnScreen();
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

    private LauncherUpdateUi createUpdateUi() {
      return new LauncherUpdateUi(this.frame, this.launcherVersion, this.installation, new LauncherUpdateUi.Host() {
        @Override public UpdateClient.Channel channel() {
          return "development".equals(settings.getProperty("updateChannel", defaultUpdateChannel()))
            ? UpdateClient.Channel.DEVELOPMENT : UpdateClient.Channel.STABLE;
        }

        @Override public boolean checkOnStart() { return getBooleanSetting("updateCheckOnStart", true); }
        @Override public boolean mapOpen() { return isProcessAlive() && sessionStatus.filename() != null; }
        @Override public Path dataDirectory() { return safeNormalizePath(getFieldValue("DATA_DIR")); }
        @Override public void log(String message) { appendLauncherLog(message); }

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
        if (!updates.pendingLaunch(this.launcherVersion)) return;
      } catch (IOException | RuntimeException invalid) {
        appendLauncherLog("Could not read the pending update: " + invalid.getMessage());
        return;
      }
      this.pendingUpdateStart = true;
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
      try {
        new LauncherUpdates(this.installation).recordStartupLog(this.launcherVersion, log);
      } catch (IOException failure) {
        appendLogEarly("Could not save the update startup log: " + failure.getMessage());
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
      var panel = new JPanel(new BorderLayout(0, 8));
      var top = new JPanel(new BorderLayout());
      top.add(createHeader(), BorderLayout.NORTH);
      if (this.updateUi != null) top.add(this.updateUi.banner(), BorderLayout.SOUTH);
      panel.add(top, BorderLayout.NORTH);
      panel.add(createCenter(), BorderLayout.CENTER);
      var bottom = new JPanel(new BorderLayout());
      if (this.installationDialogs != null) bottom.add(this.installationDialogs.footer(), BorderLayout.NORTH);
      if (this.updateUi != null) bottom.add(this.updateUi.footer(), BorderLayout.SOUTH);
      panel.add(bottom, BorderLayout.SOUTH);
      return panel;
    }

    private JPanel createHeader() {
      var header = new JPanel(new BorderLayout(8, 0));
      header.setBorder(BorderFactory.createEmptyBorder(12, 16, 8, 16));
      var title = new JLabel("HiCT");
      title.setFont(title.getFont().deriveFont(Font.BOLD, title.getFont().getSize2D() * 1.25f));
      var icons = loadApplicationIcons();
      if (!icons.isEmpty()) {
        title.setIcon(new javax.swing.ImageIcon(icons.getFirst()));
      }
      header.add(title, BorderLayout.WEST);
      var version = new JLabel(this.launcherVersion);
      version.setToolTipText("HiCT " + this.launcherVersion);
      header.add(version, BorderLayout.CENTER);
      var buttons = new JPanel(new FlowLayout(FlowLayout.RIGHT, 6, 0));
      this.logButton = iconButton(LauncherIcon.LOG, "Log", this::toggleLog);
      buttons.add(this.logButton);
      this.configureButton = iconButton(LauncherIcon.SETTINGS, "Settings", this::toggleConfiguration);
      buttons.add(this.configureButton);
      buttons.add(iconButton(LauncherIcon.ABOUT, "About", this::showAboutDialog));
      header.add(buttons, BorderLayout.EAST);
      return header;
    }

    private static JButton iconButton(LauncherIcon icon, String label, Runnable action) {
      var button = new JButton(icon);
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

    private JPanel createCenter() {
      var body = new JPanel(new BorderLayout());
      body.setBorder(BorderFactory.createEmptyBorder(0, 16, 12, 16));
      this.homePanel = new JPanel(new BorderLayout(0, 10));
      this.homePanel.add(createStatusPanel(), BorderLayout.NORTH);

      this.logArea = new JTextArea(7, 1);
      this.logArea.setEditable(false);
      this.logArea.setLineWrap(true);
      this.logArea.setWrapStyleWord(true);
      this.logArea.setBackground(new Color(16, 24, 40));
      this.logArea.setForeground(new Color(208, 213, 221));
      this.logArea.setCaretColor(this.logArea.getForeground());
      this.logArea.setBorder(BorderFactory.createEmptyBorder(6, 8, 6, 8));
      this.logArea.setFont(new Font(Font.MONOSPACED, Font.PLAIN, this.logArea.getFont().getSize()));
      this.logDrawer = new JPanel(new BorderLayout(0, 4));
      this.logDrawer.add(ScrollableWidthPanel.scroll(this.logArea), BorderLayout.CENTER);
      this.logDrawer.add(createLogToolsRow(), BorderLayout.NORTH);
      this.homePanel.add(this.logDrawer, BorderLayout.CENTER);
      this.logDrawer.setVisible(false);

      var viewport = new ScrollableWidthPanel(new BorderLayout());
      viewport.add(this.homePanel, BorderLayout.CENTER);
      var scroll = ScrollableWidthPanel.scroll(viewport);
      scroll.setBorder(null);
      body.add(scroll, BorderLayout.CENTER);
      return body;
    }

    private JPanel createStatusPanel() {
      var form = new FormBuilder();
      var card = form.panel();
      var outline = UIManager.getColor("Component.borderColor");
      if (outline == null) {
        outline = new Color(207, 214, 224);
      }
      card.setBorder(BorderFactory.createCompoundBorder(BorderFactory.createLineBorder(outline, 1, true),
        BorderFactory.createEmptyBorder(14, 14, 6, 14)));

      var indicators = new JPanel(new BorderLayout(6, 3));
      this.statusLabel = new JLabel("HiCT is not running");
      this.statusLabel.setFont(this.statusLabel.getFont().deriveFont(Font.BOLD));
      indicators.add(this.statusLabel, BorderLayout.WEST);
      this.startProgress = new JProgressBar();
      this.startProgress.setIndeterminate(true);
      this.startProgress.setVisible(false);
      indicators.add(this.startProgress, BorderLayout.SOUTH);
      this.runningDetails = new JTextArea();
      this.runningDetails.setEditable(false);
      this.runningDetails.setFocusable(false);
      this.runningDetails.setOpaque(false);
      this.runningDetails.setLineWrap(true);
      this.runningDetails.setWrapStyleWord(true);
      indicators.add(this.runningDetails, BorderLayout.CENTER);
      form.add(indicators);

      this.mapsRow = createDataFolderRow();
      form.add(this.mapsRow);
      this.addressRow = new JPanel(new BorderLayout(8, 0));
      this.addressRow.add(new JLabel("Address"), BorderLayout.WEST);
      this.webUiLinkButton = createLinkButton(webUiUrl());
      this.addressRow.add(this.webUiLinkButton, BorderLayout.CENTER);
      this.addressRow.add(iconButton(LauncherIcon.COPY, "Copy address", this::copyAddress), BorderLayout.EAST);
      this.addressRow.setVisible(false);
      form.add(this.addressRow);

      this.startButton = new JButton("Start HiCT");
      this.startButton.putClientProperty("JButton.buttonType", "roundRect");
      this.startButton.setFont(this.startButton.getFont().deriveFont(Font.BOLD));
      this.startButton.setMargin(new Insets(10, 14, 10, 14));
      this.startButton.setBackground(new Color(37, 99, 235));
      this.startButton.setForeground(Color.WHITE);
      this.startButton.addActionListener(ignored -> {
        if (this.runningReady) openWebUi();
        else startHiCT();
      });
      this.stopButton = new JButton("Stop");
      this.stopButton.addActionListener(ignored -> requestStop(false));
      this.stopButton.setVisible(false);
      var actions = new JPanel(new BorderLayout(8, 0));
      actions.add(this.startButton, BorderLayout.CENTER);
      actions.add(this.stopButton, BorderLayout.EAST);
      form.add(actions);

      this.opensInRow = createBrowserModePanel();
      form.add(this.opensInRow);
      this.viewLogButton = new JButton("View log");
      this.viewLogButton.addActionListener(ignored -> showActivityCard("log"));
      this.viewLogButton.setVisible(false);
      form.add(this.viewLogButton);
      this.runtimeTempNote = new JTextArea();
      this.runtimeTempNote.setEditable(false);
      this.runtimeTempNote.setFocusable(false);
      this.runtimeTempNote.setOpaque(false);
      this.runtimeTempNote.setLineWrap(true);
      this.runtimeTempNote.setWrapStyleWord(true);
      this.runtimeTempNote.setVisible(false);
      form.add(this.runtimeTempNote);

      int installLength = this.appHome.toString().length();
      if (isWindows() && installLength > 150) {
        var warning = new JTextArea("HiCT is installed in a very deep folder (" + installLength
          + " characters). Windows can refuse to load bundled tools there. HiCT starts them through a short link automatically."
          + " If ModDotPlot still fails, move HiCT to a short folder such as C:\\HiCT.");
        warning.setEditable(false);
        warning.setFocusable(false);
        warning.setLineWrap(true);
        warning.setWrapStyleWord(true);
        warning.setOpaque(false);
        form.add(warning);
      }
      makePanelsTransparent(card);
      card.setOpaque(true);
      card.setBackground(com.formdev.flatlaf.FlatLaf.isLafDark() ? new Color(33, 37, 48) : Color.WHITE);
      return card;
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
      button.setForeground(new Color(24, 95, 180));
      button.setCursor(Cursor.getPredefinedCursor(Cursor.HAND_CURSOR));
      button.setToolTipText("Open in the system default browser");
      button.addActionListener(ignored -> openSystemBrowserFromLauncher(button.getText()));
      return button;
    }

    private JPanel createBrowserModePanel() {
      var panel = new JPanel(new FlowLayout(FlowLayout.LEFT, 8, 0));
      var label = new JLabel("Opens in");
      this.browserPicker = new JComboBox<>(new BrowserMode[]{BrowserMode.TAURI, BrowserMode.ELECTRON, BrowserMode.SYSTEM});
      label.setLabelFor(this.browserPicker);
      this.browserPicker.setRenderer(new DefaultListCellRenderer() {
        @Override public Component getListCellRendererComponent(JList<?> list, Object value,
                                                                 int index, boolean selected, boolean focus) {
          var component = (JLabel) super.getListCellRendererComponent(list, value, index, selected, focus);
          var mode = (BrowserMode) value;
          if (mode != null) {
            component.setText(mode.label);
            component.setEnabled(hasBrowserMode(mode));
            component.setToolTipText(browserAvailability(mode));
          }
          return component;
        }
      });
      this.browserPicker.setSelectedItem(resolveInitialBrowserMode());
      this.browserPicker.setEnabled(environmentValue("browserMode") == null);
      this.browserPicker.addActionListener(ignored -> {
        if (this.rebuildingBrowserSelection) return;
        if (hasBrowserMode(selectedBrowserMode())) onBrowserModeChanged();
        else selectBrowserMode(BrowserMode.fromWireName(this.settings.getProperty("browserMode",
          preferredBrowserMode().wireName)));
      });
      panel.add(label);
      panel.add(this.browserPicker);
      return panel;
    }

    private String browserAvailability(BrowserMode mode) {
      if (!hasBrowserMode(mode)) return mode.label + " is not bundled in this package";
      return mode == BrowserMode.SYSTEM ? mode.label : BrowserBundles.browserBundleNames(
        BrowserBundles.select(this.browserBundles, mode.wireName));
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
      final var text = this.logArea.getText();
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
      var label = new JLabel("Maps folder");
      row.add(label, BorderLayout.NORTH);
      var controls = new JPanel(new BorderLayout(6, 0));
      this.dataFolderPath = new PathField("Maps folder", null);
      label.setLabelFor(this.dataFolderPath);
      controls.add(this.dataFolderPath, BorderLayout.CENTER);
      final var dataField = this.fields.get("DATA_DIR");
      refreshDataFolderLabel();
      dataField.getDocument().addDocumentListener(new DocumentListener() {
        @Override public void insertUpdate(final DocumentEvent e) { refreshDataFolderLabel(); }
        @Override public void removeUpdate(final DocumentEvent e) { refreshDataFolderLabel(); }
        @Override public void changedUpdate(final DocumentEvent e) { refreshDataFolderLabel(); }
      });
      var change = new JButton("Change…");
      change.setEnabled(environmentValue("DATA_DIR") == null);
      change.addActionListener(ignored -> {
        final var spec = ENVIRONMENT_SETTINGS.stream().filter(candidate -> "DATA_DIR".equals(candidate.key())).findFirst().orElseThrow();
        browsePath(spec, dataField);
      });
      var buttons = new JPanel(new FlowLayout(FlowLayout.RIGHT, 6, 0));
      buttons.add(change);
      buttons.add(iconButton(LauncherIcon.OPEN_FOLDER, "Open folder", this::openDataFolder));
      controls.add(buttons, BorderLayout.EAST);
      row.add(controls, BorderLayout.CENTER);
      return row;
    }

    private void refreshDataFolderLabel() {
      if (this.dataFolderPath != null) {
        this.dataFolderPath.setPath(getFieldValue("DATA_DIR"));
      }
    }

    private void openDataFolder() {
      final var dir = safeNormalizePath(getFieldValue("DATA_DIR"));
      if (dir == null) {
        showErrorMessage("Cannot open folder", "DATA_DIR is not a valid path.");
        return;
      }
      this.backgroundExecutor.submit(() -> {
        try {
          Files.createDirectories(dir);
          if (!Desktop.isDesktopSupported() || !Desktop.getDesktop().isSupported(Desktop.Action.OPEN)) {
            throw new IOException("Opening folders is not supported on this system: " + dir);
          }
          Desktop.getDesktop().open(dir.toFile());
        } catch (final Exception ex) {
          showError("Cannot open folder", ex);
        }
      });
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
      showActivityCard(this.logDrawer.isVisible() ? "start" : "log");
    }

    private void showActivityCard(String card) {
      boolean show = "log".equals(card);
      this.logDrawer.setVisible(show);
      this.logButton.putClientProperty("JButton.buttonType", show ? "roundRect" : null);
      if (show && this.frame.getHeight() < 560) {
        this.frame.setSize(this.frame.getWidth(), Math.min(560, usableScreenBounds().height));
      }
      this.frame.revalidate();
      this.frame.repaint();
    }

    private void requestStop(boolean close) {
      if (!isProcessAlive()) {
        if (close) shutdownAndClose();
        return;
      }
      Process process = this.serverProcess;
      this.backgroundExecutor.submit(() -> {
        SessionStatus session = ServerProcess.sessionStatus(this.httpClient, apiUrl("/launcher/session"));
        SwingUtilities.invokeLater(() -> {
          if (this.serverProcess != process) {
            if (close && !isProcessAlive()) shutdownAndClose();
            return;
          }
          boolean pendingEdits = (session == SessionStatus.EMPTY ? this.sessionStatus : session).pendingEdits();
          if (pendingEdits && JOptionPane.showConfirmDialog(this.frame,
            "Stop HiCT? Unsaved assembly edits are kept in the session history.",
            "Stop HiCT", JOptionPane.YES_NO_OPTION, JOptionPane.WARNING_MESSAGE) != JOptionPane.YES_OPTION) return;
          if (close) shutdownAndClose();
          else {
            this.stopRequested = true;
            updateStatusLabels(this.runningReady);
            stopHiCTInBackground(false);
          }
        });
      });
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
      var screen = usableScreenBounds();
      dialog.setMinimumSize(new Dimension(480, 420));
      dialog.setSize(Math.max(480, Math.min(860, (int) (screen.width * .9))),
        Math.max(420, Math.min(620, (int) (screen.height * .9))));
      dialog.setLocationRelativeTo(this.frame);
      dialog.setVisible(true);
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
        actions, draft -> applySettings(draft, current, close), close));
    }

    private Map<String, List<Choice>> settingChoices() {
      var options = new LinkedHashMap<String, List<Choice>>();
      options.put("browserMode", java.util.Arrays.stream(BrowserMode.values()).filter(this::hasBrowserMode)
        .map(mode -> new Choice(mode.wireName, mode == BrowserMode.TAURI ? "HiCT window (recommended)" : mode.label)).toList());
      options.put("theme", List.of(new Choice("system", "System"), new Choice("light", "Light"),
        new Choice("dark", "Dark")));
      options.put("updateChannel", List.of(new Choice("stable", "Stable (recommended)"),
        new Choice("development", "Development")));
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
        case "browserMode" -> selectedBrowserMode().wireName;
        case "logLevel" -> this.logLevel;
        case "nativeProcessingMode" -> this.settings.getProperty("nativeProcessingMode", "auto");
        case "updateCheckOnStart" -> Boolean.toString(getBooleanSetting(descriptor.key(), true));
        case "updateChannel" -> this.settings.getProperty(descriptor.key(), defaultUpdateChannel());
        default -> getFieldValue(descriptor.key());
      };
    }

    private String environmentValue(String key) {
      if (key.equals("DATA_DIR") && "1".equals(System.getenv("HICT_LAUNCHER_DEFAULT_DATA_DIR"))) return null;
      if (key.equals("updateCheckOnStart")) return "1".equals(System.getenv("HICT_UPDATE_DISABLE")) ? "false" : null;
      return firstNonBlank(System.getenv(SettingsCatalog.environmentKey(key)));
    }

    private void applySettings(Map<String, String> draft, Map<String, String> initial, Runnable close) {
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
          case "updateCheckOnStart", "updateChannel" -> this.settings.setProperty(key, value);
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

    private void copySystemInformation() {
      String message = "HiCT " + this.launcherVersion + "\n"
        + "JVM " + ru.itmo.ctlab.hict.hict_server.util.BuildVersion.backendRevision() + "\n"
        + "WebUI " + ru.itmo.ctlab.hict.hict_server.util.BuildVersion.webuiRevision() + "\n"
        + System.getProperty("os.name") + " " + System.getProperty("os.version") + " " + System.getProperty("os.arch")
        + "\nJava " + System.getProperty("java.version") + "\n" + nativeProcessingStatusText();
      java.awt.Toolkit.getDefaultToolkit().getSystemClipboard().setContents(new StringSelection(message), null);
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
      tabs.addTab("About", ScrollableWidthPanel.scroll(createReadOnlyTextArea(aboutText())));
      tabs.addTab("Attribution", ScrollableWidthPanel.scroll(createReadOnlyTextArea(attributionText())));
      tabs.setPreferredSize(new Dimension(520, 360));
      JOptionPane.showMessageDialog(this.frame, tabs, "About HiCT", JOptionPane.INFORMATION_MESSAGE);
    }

    private JTextArea createReadOnlyTextArea(final String text) {
      final var textArea = new JTextArea(text);
      textArea.setEditable(false);
      textArea.setLineWrap(true);
      textArea.setWrapStyleWord(true);
      textArea.setFont(new Font(Font.SANS_SERIF, Font.PLAIN, UIManager.getFont("Label.font").getSize()));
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
      return "HiCT - Hi-C scaffolding and visualization workstation." + System.lineSeparator()
        + System.lineSeparator()
        + "Authors:" + System.lineSeparator()
        + AttributionInfo.authorsLine() + System.lineSeparator()
        + System.lineSeparator()
        + "License: " + AttributionInfo.licenseLine() + System.lineSeparator()
        + System.lineSeparator()
        + "Portable home: " + this.appHome + System.lineSeparator()
        + "Default data directory: " + defaultDataDir() + System.lineSeparator()
        + System.lineSeparator()
        + "Full third-party notices are kept in package metadata, portable licenses/, runtime/legal, and toolchains/<platform>/share when bundled.";
    }

    private String attributionText() {
      final var builder = new StringBuilder();
      builder.append("Used software").append(System.lineSeparator());
      builder.append(System.lineSeparator());
      for (final var line : AttributionInfo.usedSoftwareLines()) {
        builder.append("- ").append(line).append(System.lineSeparator());
      }
      builder.append(System.lineSeparator());
      builder.append("Optional hictk citation: Rossini R, Paulsen J. Bioinformatics 2024;40(7):btae408.");
      return builder.toString();
    }

    private void clampFrameToScreen() {
      final var bounds = usableScreenBounds();
      final var preferred = this.frame.getSize();
      final var width = Math.min(preferred.width, Math.max(480, bounds.width));
      final var height = Math.min(preferred.height, Math.max(400, bounds.height));
      this.frame.setSize(width, height);
    }

    private void centerFrameOnScreen() {
      final var bounds = usableScreenBounds();
      final var size = this.frame.getSize();
      this.frame.setLocation(
        bounds.x + Math.max(0, (bounds.width - size.width) / 2),
        bounds.y + Math.max(0, (bounds.height - size.height) / 2)
      );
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
        showActivityCard("log");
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
      showActivityCard("start");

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
      command.add("-XX:MaxRAMPercentage=50.0");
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

      this.runtimeTempNote.setVisible(false);
      final var windowsPaths = new WindowsPaths(System::getenv);
      for (final var candidate : candidates) {
        final var normalizedCandidate = candidate.toAbsolutePath().normalize();
        final var selected = windowsPaths.runtimeTemp(normalizedCandidate, LauncherWindow::prepareRuntimeDirectory);
        if (selected != null) {
          if (!selected.equals(normalizedCandidate)) {
            final var note = "Contains non-ASCII characters. HiCT uses " + selected + " for Java temporary files instead.";
            this.runtimeTempNote.setText(note);
            this.runtimeTempNote.setVisible(true);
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

    private void applyWindowIcons(final JFrame targetFrame) {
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
      for (final var resource : List.of(
        "/icons/hict-icon-16.png",
        "/icons/hict-icon-32.png",
        "/icons/hict-icon-64.png",
        "/icons/hict-icon-128.png",
        "/icons/hict-icon-256.png"
      )) {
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
              showActivityCard(this.exitedBeforeReady ? "log" : "start");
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
              showActivityCard("start");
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
        SwingUtilities.invokeLater(() -> {
          if (this.serverProcess == process) {
            this.sessionStatus = session;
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
        if (new LauncherUpdates(this.installation).healthy(this.httpClient, URI.create(apiUrl("/version")),
            this.launcherVersion)) {
          this.pendingUpdateStart = false;
          SwingUtilities.invokeLater(() -> {
            this.updateStartupDeadline.stop();
            appendLauncherLog("HiCT " + this.launcherVersion + " passed its update startup check.");
            if (this.updateUi != null) this.updateUi.updateStarted();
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
      boolean alive = isProcessAlive();
      this.runningReady = alive && reachable && !this.stopRequested;
      boolean starting = alive && !reachable && !this.stopRequested;
      var exitCode = this.lastExitCode;
      String failure = exitCode == null || this.stopRequested ? null
        : unexpectedExitMessage(exitCode, !this.exitedBeforeReady);
      String status = "HiCT is not running";
      if (alive) {
        status = this.stopRequested ? "Stopping…" : reachable ? "Running" : "Starting…";
      } else if (failure != null) {
        status = "HiCT stopped unexpectedly";
      } else if (reachable) {
        status = "Port in use by another program";
      }
      this.statusLabel.setText(status);
      Color color = failure != null ? new Color(210, 57, 49)
        : this.runningReady ? new Color(28, 155, 87) : new Color(136, 146, 161);
      this.statusLabel.setIcon(new javax.swing.Icon() {
        @Override public int getIconWidth() { return 8; }
        @Override public int getIconHeight() { return 8; }
        @Override public void paintIcon(Component component, java.awt.Graphics graphics, int x, int y) {
          graphics.setColor(color);
          graphics.fillOval(x, y, getIconWidth(), getIconHeight());
        }
      });
      this.statusLabel.setToolTipText(failure);
      this.startProgress.setVisible(starting || (alive && this.stopRequested));
      this.viewLogButton.setVisible(failure != null);
      this.webUiLinkButton.setText(webUiUrl());
      this.runningDetails.setText("");
      if (this.runningReady) {
        var name = this.sessionStatus.filename();
        var detail = name == null ? "" : " · map open: " + name;
        if (this.sessionStatus.heapUsedBytes() > 0) {
          double decimalMegabytes = this.sessionStatus.heapUsedBytes() / 1_000_000.0;
          detail += decimalMegabytes >= 1000
            ? String.format(Locale.ROOT, " · %.1f GB heap", decimalMegabytes / 1000.0)
            : String.format(Locale.ROOT, " · %.0f MB heap", decimalMegabytes);
        }
        this.runningDetails.setText(detail);
      }
      updateButtons();
    }

    private void updateBrowserPickerToolTip() {
      if (this.browserPicker != null) {
        this.browserPicker.setToolTipText(browserAvailability(selectedBrowserMode()));
      }
    }

    private void updateButtons() {
      boolean alive = isProcessAlive();
      this.startButton.setText(this.runningReady ? "Open HiCT" : "Start HiCT");
      this.startButton.setEnabled((this.runningReady || !alive) && !this.closing);
      this.stopButton.setVisible(alive && !this.closing);
      this.stopButton.setEnabled(alive && !this.stopRequested && !this.closing);
      this.mapsRow.setVisible(!alive);
      this.opensInRow.setVisible(!this.runningReady);
      this.addressRow.setVisible(this.runningReady);
      if (this.frame != null) this.frame.revalidate();
    }

    private void onBrowserModeChanged() {
      this.settings.setProperty("browserMode", selectedBrowserMode().wireName);
      updateBrowserPickerToolTip();
      saveSettings();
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
      return this.browserPicker == null ? resolveInitialBrowserMode() : (BrowserMode) this.browserPicker.getSelectedItem();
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
      this.rebuildingBrowserSelection = true;
      try {
        this.browserPicker.setSelectedItem(hasBrowserMode(mode) ? mode : BrowserMode.SYSTEM);
      } finally {
        this.rebuildingBrowserSelection = false;
      }
      updateBrowserPickerToolTip();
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
      return webUiUrl() + "?hict_launch=" + System.currentTimeMillis();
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
      final var explicit = firstNonBlank(
        System.getenv("DATA_DIR"),
        System.getenv("HICT_PORTABLE_DATA_DIR")
      );
      if (explicit != null) {
        return normalizePath(explicit);
      }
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
      final var executableName = isWindows() ? "java.exe" : "java";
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

    private static Rectangle usableScreenBounds() {
      try {
        final GraphicsEnvironment environment = GraphicsEnvironment.getLocalGraphicsEnvironment();
        GraphicsDevice device = null;
        try {
          final var pointer = MouseInfo.getPointerInfo();
          if (pointer != null) {
            device = pointer.getDevice();
          }
        } catch (final HeadlessException | SecurityException ignoredPointer) {
          // fall back to the default screen
        }
        if (device == null) {
          device = environment.getDefaultScreenDevice();
        }
        final GraphicsConfiguration configuration = device.getDefaultConfiguration();
        final Rectangle bounds = new Rectangle(configuration.getBounds());
        final Insets insets = java.awt.Toolkit.getDefaultToolkit().getScreenInsets(configuration);
        bounds.x += insets.left;
        bounds.y += insets.top;
        bounds.width = Math.max(480, bounds.width - insets.left - insets.right);
        bounds.height = Math.max(400, bounds.height - insets.top - insets.bottom);
        return bounds;
      } catch (final Exception ignored) {
        return new Rectangle(0, 0, 1280, 720);
      }
    }
}
