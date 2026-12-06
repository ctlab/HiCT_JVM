package ru.itmo.ctlab.hict.hict_server.launcher;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.Theme;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.FormBuilder;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.LauncherSizing;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.WrappedText;
import ru.itmo.ctlab.hict.hict_server.launcher.core.ServerProcess.SessionStatus;
import ru.itmo.ctlab.hict.hict_server.launcher.install.InstallationDialogs;
import ru.itmo.ctlab.hict.hict_server.launcher.install.InstallPaths;
import ru.itmo.ctlab.hict.hict_server.launcher.install.LauncherInstallation;
import ru.itmo.ctlab.hict.hict_server.launcher.settings.SettingsPanel;
import ru.itmo.ctlab.hict.hict_server.launcher.update.LauncherUpdateUi;
import ru.itmo.ctlab.hict.hict_server.launcher.update.UpdateClient;
import ru.itmo.ctlab.hict.hict_server.launcher.update.UpdateProgressPanel;
import ru.itmo.ctlab.hict.hict_server.launcher.update.UpdateProgressPanel.Step;
import java.awt.Color;
import javax.swing.JPanel;
import javax.swing.UIManager;
import ru.itmo.ctlab.hict.hict_server.launcher.settings.SettingDescriptor.Page;

import java.awt.Component;
import java.awt.Container;
import java.awt.Dimension;
import java.awt.FontMetrics;
import java.awt.Font;
import java.awt.GraphicsEnvironment;
import java.awt.Point;
import java.awt.Rectangle;
import java.awt.image.BufferedImage;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import javax.imageio.ImageIO;
import javax.swing.AbstractButton;
import javax.swing.JFrame;
import javax.swing.JLabel;
import javax.swing.JComboBox;
import javax.swing.JList;
import javax.swing.JScrollPane;
import javax.swing.SwingUtilities;
import javax.swing.JTextField;
import javax.swing.plaf.FontUIResource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class LauncherLayoutTest {
  private static final Set<String> PERFORMANCE_CONTROLS = Set.of("Automatic", "Light", "Heavy", "Custom",
    "Custom limits");
  private static final int[][] WORK_AREAS = {
    {1366, 768}, {1920, 1080}, {3840, 2160}
  };
  private static final String[] DISPLAY_SCALES = {"1", "1.25", "1.5", "2"};
  private static final String LONG_MAP_NAME = "idAnoQuad.Orlando2.1.pri."
    + "a-very-long-sample-name-that-does-not-fit-at-large-display-scales.mapq0.1000";
  private static final String REFERENCE_MAP_NAME = "idAnoQuad.Orlando2.1.pri.mapq0.1000";
  // The reference designs retain these full action captions, including their punctuation.
  private static final Set<String> AUTHORED_ELLIPSES = Set.of("Install…", "Change…", "What's new…");
  private enum State {
    STOPPED, STARTING, RUNNING, UPDATE_AVAILABLE, READY_TO_RESTART, ERROR, RUNNING_WITH_UPDATE,
    PORT_CONFLICT, INSTALLED_UP_TO_DATE, AUTOSAVE_RECOVERY;
    boolean running() { return this == RUNNING || this == RUNNING_WITH_UPDATE; }
    String map() { return this == RUNNING ? LONG_MAP_NAME : REFERENCE_MAP_NAME; }
    String primary() { return running() ? "Open HiCT" : "Start HiCT"; }
  }

  @TempDir Path home;

  @Test
  void launcherSizesOverrideTheDesktopBaseFontAndKeepAccessibilityScale() throws Exception {
    SwingUtilities.invokeAndWait(() -> {
      var previous = UIManager.get("defaultFont");
      float previousSize = LauncherSizing.currentSize();
      try {
        Theme.LIGHT.apply();
        for (float desktopSize : new float[]{12, 15}) {
          LauncherSizing.apply(LauncherSizing.Size.COMPACT.factor());
          var font = UIManager.getFont("defaultFont");
          UIManager.put("defaultFont", new FontUIResource(font.deriveFont(desktopSize)));
          Theme.LIGHT.apply();
          LauncherSizing.apply(LauncherSizing.Size.COMPACT.factor());
          assertEquals(13, UIManager.getFont("Label.font").getSize());
          LauncherSizing.apply(LauncherSizing.Size.LARGE.factor());
          assertEquals(18, UIManager.getFont("Label.font").getSize());
        }
        LauncherSizing.setSystemTextScale(1.5f);
        LauncherSizing.apply(LauncherSizing.Size.LARGE.factor());
        assertEquals(27, UIManager.getFont("Label.font").getSize());
      } finally {
        LauncherSizing.setSystemTextScale(1);
        LauncherSizing.apply(previousSize);
        UIManager.put("defaultFont", previous);
      }
    });
  }

  @Test
  void longSettingsLabelWrapsInsideTheForm() throws Exception {
    SwingUtilities.invokeAndWait(() -> {
      var form = new FormBuilder();
      var field = new JTextField();
      String text = "External upstream ModDotPlot executable";
      var group = form.add(text, field, "");
      form.panel().setSize(180, 160);
      layOut(form.panel());
      layOut(form.panel());
      var label = (JLabel) group.getComponent(0);
      var metrics = label.getFontMetrics(label.getFont());
      assertEquals(field, label.getLabelFor());
      assertTrue(metrics.stringWidth(text) > label.getWidth(), "The fixture must need a second line");
      assertTrue(label.getHeight() >= metrics.getHeight() * 2, "The label must have room for wrapped text");
    });
  }

  @Test
  void freshLauncherUsesTheLargeMainWindowOnTheCurrentDisplay() throws Exception {
    org.junit.jupiter.api.Assumptions.assumeFalse(GraphicsEnvironment.isHeadless());
    SwingUtilities.invokeAndWait(() -> {
      Theme.LIGHT.apply();
      var size = LauncherSizing.Size.fromSetting(null);
      assertEquals(LauncherSizing.Size.LARGE, size);
      var launcher = new HictLauncherGui.LauncherWindow(new CountDownLatch(1));
      var frame = new JFrame();
      try {
        LauncherSizing.apply(size.factor());
        frame.setContentPane(launcher.createMainPanel());
        launcher.applyWindowIcons(frame);
        assertEquals(java.util.List.of(16, 20, 24, 32, 40, 48, 64, 256),
          frame.getIconImages().stream().map(icon -> icon.getWidth(null)).toList());
        var workArea = LauncherSizing.workArea(frame);
        LauncherSizing.fitMainWindow(frame, size.factor(), true);
        assertEquals(Math.min(LauncherSizing.em(62), workArea.width * 9 / 10), frame.getWidth());
        assertTrue(frame.getHeight() >= Math.min(LauncherSizing.em(37), workArea.height * 9 / 10));
        assertWindowWithinWorkArea(frame, workArea, "current display");
      } finally {
        frame.dispose();
      }
    });
  }

  @Test
  void freshWindowFitsWithinNinetyPercentAtEveryDisplayScale() throws Exception {
    org.junit.jupiter.api.Assumptions.assumeFalse(GraphicsEnvironment.isHeadless());
    SwingUtilities.invokeAndWait(() -> {
      Theme.LIGHT.apply();
      var size = LauncherSizing.Size.fromSetting(null);
      for (String scaleValue : DISPLAY_SCALES) {
        double scale = Double.parseDouble(scaleValue);
        for (int[] pixels : WORK_AREAS) {
          // AWT window bounds use logical pixels. The input represents the work area after taskbar insets.
          var workArea = new Rectangle(27, 35, (int) (pixels[0] / scale), (int) (pixels[1] / scale));
          var frame = new JFrame();
          try {
            LauncherSizing.apply(size.factor());
            var launcher = new HictLauncherGui.LauncherWindow(new CountDownLatch(1));
            frame.setContentPane(launcher.createMainPanel());
            LauncherSizing.fitMainWindow(frame, workArea, size.factor(), true);
            var scenario = "%d×%d at %.0f%%".formatted(pixels[0], pixels[1], 100 * scale);
            assertFalse(frame.isDisplayable(), "Fitting a fresh Launcher must not create a native window: " + scenario);
            assertWindowWithinWorkArea(frame, workArea, scenario);
            System.out.printf("Fresh Launcher %s: %dx%d logical pixels in %dx%d%n", scenario,
              frame.getWidth(), frame.getHeight(), workArea.width, workArea.height);
          } finally {
            frame.dispose();
          }
        }
      }
    });
  }

  private static void assertWindowWithinWorkArea(JFrame frame, Rectangle workArea, String scenario) {
    assertTrue(frame.getWidth() * 10 <= workArea.width * 9, "Window exceeds 90% of work-area width: " + scenario);
    assertTrue(frame.getHeight() * 10 <= workArea.height * 9, "Window exceeds 90% of work-area height: " + scenario);
    assertTrue(workArea.contains(frame.getBounds()),
      () -> "Window " + frame.getBounds() + " lies outside " + workArea + ": " + scenario);
  }

  @Test
  void switchingSettingsPageResetsTheViewportAfterLayout() throws Exception {
    var target = new java.util.concurrent.atomic.AtomicReference<JScrollPane>();
    SwingUtilities.invokeAndWait(() -> {
      var launcher = new HictLauncherGui.LauncherWindow(new CountDownLatch(1));
      var settings = launcher.createSettingsPanel(() -> {});
      settings.setSize(480, 240);
      settings.changePage(Page.TOOLS);
      layOut(settings);
      var first = findScrollPane(settings);
      first.getVerticalScrollBar().setValue(120);
      assertTrue(first.getViewport().getViewPosition().y > 0);
      settings.changePage(Page.NETWORK);
      layOut(settings);
      var second = findScrollPane(settings);
      // Reproduce the old scroll position being restored during focus transfer.
      second.getViewport().setViewPosition(first.getViewport().getViewPosition());
      target.set(second);
    });
    SwingUtilities.invokeAndWait(() -> assertEquals(new Point(), target.get().getViewport().getViewPosition()));
  }

  @Test
  void networkPortConflictWrapsAtNarrowWidth() throws Exception {
    var panel = new java.util.concurrent.atomic.AtomicReference<SettingsPanel>();
    String message = "This port is occupied. Choose a different port to start the HiCT server.";
    var checked = new CountDownLatch(1);
    SwingUtilities.invokeAndWait(() -> {
      var options = Map.of("HICT_PORT", "15327");
      var settings = new SettingsPanel(new SettingsPanel.Context(options, options, Map.of(), Map.of(),
        null, ignored -> null, ignored -> { checked.countDown(); return message; },
        Map.of(), ignored -> {}, () -> {}, ignored -> {}));
      settings.changePage(Page.NETWORK);
      settings.setSize(320, 360);
      panel.set(settings);
    });
    assertTrue(checked.await(3, TimeUnit.SECONDS), "Expected a port check");
    var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
    var status = new java.util.concurrent.atomic.AtomicReference<WrappedText>();
    while (status.get() == null && System.nanoTime() < deadline) {
      SwingUtilities.invokeAndWait(() -> status.set(findMessage(panel.get(), message)));
      if (status.get() == null) Thread.sleep(20);
    }
    SwingUtilities.invokeAndWait(() -> {
      var text = status.get();
      assertTrue(text != null, "The conflict message must appear");
      layOut(panel.get());
      layOut(panel.get());
      var metrics = text.getFontMetrics(text.getFont());
      assertTrue(metrics.stringWidth(message) > text.getWidth(), "The fixture must need wrapping");
      assertTrue(text.getHeight() >= metrics.getHeight() * 2, "The full network message must fit");
    });
  }

  @Test
  void settingsShowReadOnlyValuesAndRestartOnlyForServerChanges() throws Exception {
    SwingUtilities.invokeAndWait(() -> {
      Theme.LIGHT.apply();
      var defaults = Map.of("HICT_PORT", "15327", "HICT_BIND_HOST", "127.0.0.1");
      var restarted = new java.util.concurrent.atomic.AtomicReference<Map<String, String>>();
      var settings = new SettingsPanel(new SettingsPanel.Context(defaults, defaults, Map.of("HICT_BIND_HOST", "127.0.0.1"),
        Map.of(), null, ignored -> null, ignored -> null, Map.of(), ignored -> {}, () -> {}, ignored -> {}, () -> true,
        restarted::set));
      settings.changePage(Page.NETWORK);
      var host = components(settings, JTextField.class).stream().filter(field -> "HICT_BIND_HOST".equals(field.getName()))
        .findFirst().orElseThrow();
      assertEquals("Only this computer (127.0.0.1)", host.getText());
      assertTrue(!host.isEditable());
      assertTrue(components(settings, WrappedText.class).stream().anyMatch(text ->
        text.getText().equals("Set by HICT_BIND_HOST. Unset it to change this here.")));
      var restart = components(settings, AbstractButton.class).stream().filter(button -> "Restart now".equals(button.getText()))
        .findFirst().orElseThrow();
      var port = components(settings, JTextField.class).stream().filter(field -> "HICT_PORT".equals(field.getName()))
        .findFirst().orElseThrow();
      assertTrue(!restart.isVisible());
      port.setText("15328");
      assertTrue(restart.isVisible() && restart.isEnabled());
      var reset = components(settings, AbstractButton.class).stream().filter(button -> "Reset Port".equals(
        button.getAccessibleContext().getAccessibleName())).findFirst().orElseThrow();
      reset.doClick(0);
      assertTrue(!restart.isVisible());
      components(settings, JTextField.class).stream().filter(field -> "HICT_PORT".equals(field.getName()))
        .findFirst().orElseThrow().setText("15329");
      restart.doClick(0);
      assertEquals("15329", restarted.get().get("HICT_PORT"));
    });
  }

  private static <T extends Component> java.util.List<T> components(Container root, Class<T> type) {
    var found = new java.util.ArrayList<T>();
    for (var member : root.getComponents()) {
      if (type.isInstance(member)) found.add(type.cast(member));
      if (member instanceof Container nested) found.addAll(components(nested, type));
    }
    return found;
  }

  private static JScrollPane findScrollPane(Container root) {
    for (var child : root.getComponents()) {
      if (child instanceof JScrollPane scroll) return scroll;
      if (child instanceof Container nested) {
        var scroll = findScrollPane(nested);
        if (scroll != null) return scroll;
      }
    }
    return null;
  }

  private static WrappedText findMessage(Container root, String message) {
    for (var child : root.getComponents()) {
      if (child instanceof WrappedText text && message.equals(text.getText())) return text;
      if (child instanceof Container nested) {
        var text = findMessage(nested, message);
        if (text != null) return text;
      }
    }
    return null;
  }

  @Test
  void mainAndConfigurationFitInEveryScaledWindow() throws Exception {
    var report = Files.createDirectories(Path.of("build/reports/launcher-layout")).toAbsolutePath();
    var java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    var classpath = runtimeClasspath();
    Files.writeString(home.resolve("payload-files.sha256"), "");
    for (String scale : DISPLAY_SCALES) {
      var output = report.resolve("scale-" + scale + ".txt");
      Files.writeString(output, "");
      for (Theme theme : new Theme[]{Theme.LIGHT, Theme.DARK}) {
        var process = new ProcessBuilder(java, "-Duser.home=" + home, "-Djava.awt.headless=true",
          "-Dsun.java2d.uiScale=" + scale, "-Dflatlaf.uiScale=1", "-cp", classpath,
          LauncherLayoutTest.class.getName(), report.toString(), scale, theme.name())
          .redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(output.toFile()));
        process.environment().keySet().removeIf(key -> key.startsWith("HICT_") || key.equals("DATA_DIR"));
        for (String key : new String[]{"HOME", "USERPROFILE", "LOCALAPPDATA", "APPDATA", "XDG_DATA_HOME", "XDG_CONFIG_HOME"})
          process.environment().remove(key);
        process.environment().put("HICT_APP_HOME", home.toString());
        process.environment().put("HICT_HOME", home.resolve("installed").toString());
        try (var ephemeral = new java.net.ServerSocket(0)) {
          process.environment().put("HICT_PORT", Integer.toString(ephemeral.getLocalPort()));
        }
        process.environment().put("HICT_LAUNCHER_CONFIG", home.resolve("launcher.properties").toString());
        var child = process.start();
        try {
          assertTrue(child.waitFor(45, TimeUnit.SECONDS),
            () -> "Headless layout pass exceeded 45 seconds at scale " + scale + " with theme " + theme);
          assertEquals(0, child.exitValue(), Files.readString(output, StandardCharsets.UTF_8));
        } finally {
          if (child.isAlive()) child.destroyForcibly();
        }
      }
    }
  }

  public static void main(String[] args) throws Exception {
    // The parent reads this redirected report as UTF-8 on every runner.
    System.setOut(new java.io.PrintStream(System.out, true, StandardCharsets.UTF_8));
    System.setErr(new java.io.PrintStream(System.err, true, StandardCharsets.UTF_8));
    try {
      SwingUtilities.invokeAndWait(() -> {
        var theme = Theme.valueOf(args[2]);
        theme.apply();
        if (System.getProperty("os.name").startsWith("Windows")) {
          var font = new Font("Segoe UI", Font.PLAIN, 13);
          assertEquals("Segoe UI", font.getFamily());
          UIManager.put("defaultFont", new FontUIResource(font));
        }
        verifyContrast();
        int[] fontSizes = {13, 18, 24};
        for (var size : LauncherSizing.Size.values()) {
          LauncherSizing.apply(size.factor());
          assertEquals(fontSizes[size.ordinal()], UIManager.getFont("Label.font").getSize(),
            "Launcher font size at " + size.label());
          for (int[] workArea : WORK_AREAS) {
            for (State state : State.values()) {
              double systemScale = Double.parseDouble(args[1]);
              var cap = new Dimension((int) (workArea[0] * .9 / systemScale), (int) (workArea[1] * .9 / systemScale));
              float effective = size.factor();
              JPanel main;
              do {
                LauncherSizing.apply(effective);
                main = mainInState(state);
                main.setSize(Math.min(cap.width, LauncherSizing.em(LauncherSizing.mainContentWidth(size.factor()))),
                  main.getPreferredSize().height);
                layOut(main);
                main.setSize(main.getWidth(), main.getPreferredSize().height);
                layOut(main);
                if (workArea[0] == 1366 && systemScale == 1.5 && state == State.RUNNING_WITH_UPDATE) {
                  System.out.printf("Fit %s at %.2f with content height %d plus %d for decorations, limit %d%n",
                    size, effective, main.getPreferredSize().height, LauncherSizing.em(1.9), cap.height);
                }
                if (main.getPreferredSize().height + LauncherSizing.em(1.9) <= cap.height) break;
                float smaller = LauncherSizing.smaller(effective);
                if (smaller == effective) {
                  var actions = components(main, AbstractButton.class).stream().filter(AbstractButton::isVisible)
                    .map(action -> action.getAccessibleContext().getAccessibleName() + " " + action.getBounds()).toList();
                  throw new AssertionError("Compact launcher exceeds the working area in " + state + ": "
                    + main.getSize() + " needs " + main.getPreferredSize() + " with " + cap + " available. " + actions);
                }
                effective = smaller;
              } while (true);
              if (size == LauncherSizing.Size.EXTRA_LARGE && systemScale == 1.5
                  && workArea[0] == 1366 && state == State.RUNNING_WITH_UPDATE
                  && Math.abs(effective - LauncherSizing.Size.LARGE.factor()) > .01) {
                throw new AssertionError("At 1366×768 and 150%, Extra large must fall back to Large. Got " + effective);
              }
              verify(main);
              verifyMain(main, state);
              if (size == LauncherSizing.Size.LARGE && (systemScale == 1 || systemScale == 1.5) && workArea[0] == 1920
                  && (state == State.STOPPED || state == State.RUNNING || state == State.INSTALLED_UP_TO_DATE || state == State.PORT_CONFLICT
                      || state == State.AUTOSAVE_RECOVERY)) {
                capture(main, Path.of(args[0], "main-" + theme.name().toLowerCase(java.util.Locale.ROOT)
                  + "-" + (int) (systemScale * 100) + "-" + state.name().toLowerCase(java.util.Locale.ROOT) + ".png"));
              }
              System.out.printf("%s %s %s %sx%s %.2f %dx%d%n", theme, size, state, workArea[0], workArea[1],
                systemScale, main.getWidth(), main.getHeight());
            }
            LauncherSizing.apply(size.factor());
            checkSettings(Path.of(args[0]), theme, size, workArea, Double.parseDouble(args[1]));
            checkUpdateProgress(Path.of(args[0]), theme, size, workArea, Double.parseDouble(args[1]));
          }
        }
        if (theme != Theme.LIGHT) return;
        Theme.LIGHT.apply();
        LauncherSizing.apply(LauncherSizing.Size.LARGE.factor());
        var launcher = new HictLauncherGui.LauncherWindow(new CountDownLatch(1));
        var about = launcher.createAboutPanel();
        int aboutWidth = 560;
        about.setSize(aboutWidth, LauncherSizing.em(20));
        layOut(about);
        layOut(about);
        var heading = (Container) about.getComponent(0);
        var identity = (WrappedText) heading.getComponent(1);
        assertTrue(identity.getText().matches("(?s)Version: .+\\RJVM revision: .+\\RWebUI revision: .+"));
        assertTrue(SwingUtilities.getAncestorOfClass(JScrollPane.class, identity) == null);
        assertTrue(identity.getHeight() >= identity.getPreferredSize().height, "All version lines must be visible");
        checkAndCapture(about, aboutWidth, Path.of(args[0], "about-" + args[1] + ".png"));
        var maps = Path.of(System.getenv("HICT_HOME"), "data").toAbsolutePath().normalize();
        var portable = new LauncherInstallation(Path.of(System.getenv("HICT_APP_HOME")));
        assertEquals(maps, portable.defaultData(null, portable.payload(), false));
        assertEquals(maps, portable.defaultData(null, portable.payload(), true));
      });
    } catch (Throwable error) {
      error.printStackTrace();
      System.exit(1);
    }
  }

  private static void checkUpdateProgress(Path report, Theme theme, LauncherSizing.Size size, int[] workArea,
                                          double scale) {
    LauncherSizing.apply(size.factor());
    var panel = new UpdateProgressPanel("3.0.494-ci1-7399666");
    var fingerprint = "HiCT release key hict3-development-2026-p256 · fingerprint "
      + "4F2A 91C0 3B7E D512 8A06 C4F9 2E71 7D13 E382 468B D280 47AB EBE9 4580 BB23 14BF";
    int width = Math.min(LauncherSizing.em(34), (int) (workArea[0] * .9 / scale) - 24);
    panel.start(Step.SIGNING, "Verifying update information");
    panel.complete(Step.SIGNING, "Update information is signed", fingerprint);
    panel.start(Step.DOWNLOAD, "Downloading");
    panel.advance(Step.DOWNLOAD, "Downloading 188 MB of 412 MB", "10.8 MB/s from github.com", 188, 412);
    panel.fail("Download stopped at 188 of 412 MB", "The connection was lost. HiCT 3.0.494-ci1-7399666 is unchanged.");
    layoutUpdateProgress(panel, width);
    assertTrue(hasUpdateState(panel, "Downloading · Failed"));
    assertTrue(hasUpdateState(panel, "Size and SHA-256 · Waiting"));
    assertUpdateIcon(panel, "Verifying update information · Done", "Done");
    assertUpdateIcon(panel, "Downloading · Failed", "Failed");
    assertUpdateIcon(panel, "Size and SHA-256 · Waiting", "Waiting");
    var capture = size == LauncherSizing.Size.LARGE && workArea[0] == 1920 && (scale == 1 || scale == 1.5);
    String name = theme.name().toLowerCase(java.util.Locale.ROOT) + "-" + (int) (scale * 100);
    if (capture) capture(panel, report.resolve("update-D2-" + name + ".png"));
    panel.start(Step.DOWNLOAD, "Downloading");
    panel.complete(Step.DOWNLOAD, "Downloaded 412 MB", "10.8 MB/s from github.com");
    panel.start(Step.VERIFY, "Size and SHA-256");
    panel.complete(Step.VERIFY, "Size and SHA-256 match", "");
    panel.start(Step.UNPACK, "Unpacking beside 3.0.494");
    panel.advance(Step.UNPACK, "Unpacking beside 3.0.494",
      "1,844 of 3,920 files · 128 files/s\n3.0.494 stays until the new version starts", 1844, 3920);
    layoutUpdateProgress(panel, width);
    assertTrue(hasUpdateState(panel, "Unpacking · Running"));
    assertTrue(hasUpdateState(panel, "Size and SHA-256 · Done"));
    assertUpdateIcon(panel, "Unpacking · Running", "Running");
    assertTrue(components(panel, javax.swing.JProgressBar.class).stream().anyMatch(bar -> bar.isVisible()
      && "Unpacking".equals(bar.getAccessibleContext().getAccessibleName()) && bar.getHeight() > 0));
    assertTrue(components(panel, WrappedText.class).stream().anyMatch(text -> fingerprint.equals(text.getText())));
    if (capture) capture(panel, report.resolve("update-D1-" + name + ".png"));
    panel.complete(Step.UNPACK, "Unpacking beside 3.0.494", "");
    panel.start(Step.RESTART, "Restart HiCT");
    panel.complete(Step.RESTART, "Restart HiCT", "");
    panel.start(Step.STARTUP, "Check that the new version starts");
    assertTrue(hasUpdateState(panel, "Check that the new version starts · Running"));
    panel.complete(Step.STARTUP, "Check that the new version starts", "");
    assertTrue(hasUpdateState(panel, "Check that the new version starts · Done"));
    layoutUpdateProgress(panel, width);
  }

  private static boolean hasUpdateState(JPanel panel, String state) {
    return components(panel, JPanel.class).stream()
      .anyMatch(row -> state.equals(row.getAccessibleContext().getAccessibleName()));
  }

  private static void assertUpdateIcon(JPanel panel, String rowState, String iconState) {
    var row = components(panel, JPanel.class).stream()
      .filter(candidate -> rowState.equals(candidate.getAccessibleContext().getAccessibleName()))
      .findFirst().orElseThrow();
    var icon = components(row, JLabel.class).stream()
      .filter(candidate -> iconState.equals(candidate.getAccessibleContext().getAccessibleName()))
      .findFirst().orElseThrow();
    assertTrue(icon.getIcon() != null && icon.getText().isEmpty(), rowState + " should have a drawn status icon");
    assertTrue(icon.getWidth() >= icon.getIcon().getIconWidth()
      && icon.getHeight() >= icon.getIcon().getIconHeight(), rowState + " should fit its status icon");
  }

  private static void layoutUpdateProgress(JPanel panel, int width) {
    panel.setSize(width, panel.getPreferredSize().height);
    layOut(panel);
    panel.setSize(panel.getWidth(), panel.getPreferredSize().height);
    layOut(panel);
    for (var text : components(panel, WrappedText.class)) {
      if (!text.isVisible() || text.getText().isBlank()) continue;
      var parent = text.getParent();
      var part = text.getBounds();
      assertTrue(part.y >= 0 && part.y + part.height <= parent.getHeight(), text.getText());
      for (var adjacent : parent.getComponents()) {
        assertTrue(adjacent == text || !adjacent.isVisible() || !part.intersects(adjacent.getBounds()), text.getText());
      }
    }
    verify(panel);
    assertTrue(components(panel, JLabel.class).stream().map(JLabel::getText)
      .noneMatch(text -> text != null && (text.contains("…") || text.contains("..."))));
    assertTrue(components(panel, WrappedText.class).stream().map(WrappedText::getText)
      .noneMatch(text -> text.contains("…") || text.contains("...")));
  }

  private static void checkSettings(Path report, Theme theme, LauncherSizing.Size size, int[] workArea, double scale) {
    var launcher = new HictLauncherGui.LauncherWindow(new CountDownLatch(1));
    var panel = launcher.createSettingsPanel(() -> {});
    var cap = LauncherSizing.settingsWorkLimit((int) (workArea[0] / scale), (int) (workArea[1] / scale));
    panel.setSize(panel.preferredWindowContents(cap.width, cap.height - LauncherSizing.em(1.75)));
    for (Page page : Page.values()) {
      panel.changePage(page);
      layOut(panel);
      layOut(panel);
      verify(panel);
      verifySettingsNavigation(panel);
      if (workArea[0] == 3840 && size != LauncherSizing.Size.EXTRA_LARGE
          && (page == Page.GENERAL || page == Page.NETWORK)) {
        assertTrue(!findScrollPane(panel).getVerticalScrollBar().isVisible(), page + " should fit on a 4K display");
      }
      for (var help : components(panel, WrappedText.class)) {
        if (help.isVisible() && help.getWidth() > 0 && help.getText().isBlank()) {
          throw new AssertionError("An empty help box is visible in " + page);
        }
      }
      for (var button : components(panel, AbstractButton.class)) {
        if (!button.isVisible() || button.getWidth() <= 0 || button.getText() == null || button.getText().isEmpty()) continue;
        var margin = button.getInsets();
        int icon = button.getIcon() == null ? 0 : button.getIcon().getIconWidth() + button.getIconTextGap();
        int available = button.getWidth() - margin.left - margin.right - icon;
        if (available < button.getFontMetrics(button.getFont()).stringWidth(button.getText())) {
          throw new AssertionError("Settings button clipped: " + button.getText() + " at " + button.getSize());
        }
      }
      if (size == LauncherSizing.Size.LARGE && (page == Page.NETWORK || page == Page.GENERAL)
          && (scale == 1.5 && workArea[0] == 1920 || scale == 2 && workArea[0] == 3840)) {
        var file = report.resolve("settings-" + page.name() + "-" + theme.name() + "-" + scale + ".png");
        captureSettingsReference(panel.getSize(), page, file);
      }
      System.out.printf("Settings %s %s %s %dx%d %.2f %dx%d%n", theme, size, page, workArea[0], workArea[1],
        scale, panel.getWidth(), panel.getHeight());
    }
  }

  private static void captureSettingsReference(Dimension size, Page page, Path destination) {
    var defaults = new java.util.LinkedHashMap<String, String>();
    for (var descriptor : ru.itmo.ctlab.hict.hict_server.launcher.settings.SettingsCatalog.descriptors())
      defaults.put(descriptor.key(), descriptor.defaultValue());
    var current = new java.util.LinkedHashMap<>(defaults);
    current.put("theme", "light");
    current.put("logLevel", "DEBUG");
    var options = Map.of(
      "launcherSize", java.util.Arrays.stream(LauncherSizing.Size.values())
        .map(value -> new SettingsPanel.Choice(value.value(), value.label())).toList(),
      "theme", java.util.List.of(new SettingsPanel.Choice("system", "System"), new SettingsPanel.Choice("light", "Light"),
        new SettingsPanel.Choice("dark", "Dark")),
      "browserMode", java.util.List.of(new SettingsPanel.Choice("tauri", "HiCT window"), new SettingsPanel.Choice("system", "System browser")),
      "logLevel", java.util.List.of(new SettingsPanel.Choice("WARN", "Errors only"), new SettingsPanel.Choice("INFO", "Normal"),
        new SettingsPanel.Choice("DEBUG", "Detailed"), new SettingsPanel.Choice("TRACE", "Debug")),
      "HICT_TLS_TRUST", java.util.List.of(new SettingsPanel.Choice("system", "System"), new SettingsPanel.Choice("bundled", "Built-in"),
        new SettingsPanel.Choice("insecure", "Don't verify (not secure)")));
    var fixture = new SettingsPanel(new SettingsPanel.Context(defaults, current, Map.of("HICT_BIND_HOST", "127.0.0.1"),
      options, null, ignored -> null, ignored -> null, Map.of(), ignored -> {}, () -> {}, ignored -> {}, () -> true, ignored -> {}));
    fixture.setSize(size);
    fixture.changePage(page);
    if (page == Page.NETWORK) components(fixture, JTextField.class).stream()
      .filter(field -> "HICT_PORT".equals(field.getName())).findFirst().orElseThrow().setText("8765");
    layOut(fixture);
    layOut(fixture);
    verify(fixture);
    capture(fixture, destination);
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  private static void verifySettingsNavigation(SettingsPanel panel) {
    var sidebar = (JList) components(panel, JList.class).stream().filter(list ->
      "Settings categories".equals(list.getAccessibleContext().getAccessibleName())).findFirst().orElseThrow();
    if (sidebar.getParent().isVisible()) {
      assertTrue(sidebar.getCellBounds(0, Page.values().length - 1).height <= sidebar.getHeight(), "Settings sidebar clips a category");
      for (var page : Page.values()) {
        var cell = sidebar.getCellRenderer().getListCellRendererComponent(sidebar, page, page.ordinal(), false, false);
        assertTrue(cell.getPreferredSize().width <= sidebar.getWidth(), "Settings sidebar clips " + page);
      }
    } else {
      var picker = components(panel, JComboBox.class).stream().filter(combo ->
        "Settings category".equals(combo.getAccessibleContext().getAccessibleName())).findFirst().orElseThrow();
      assertEquals(Page.values().length, picker.getItemCount());
      assertTrue(picker.getWidth() > 0 && picker.getHeight() >= picker.getPreferredSize().height);
    }
  }

  private static JPanel mainInState(State state) {
    var launcher = new HictLauncherGui.LauncherWindow(new CountDownLatch(1));
    var updater = launcher.createUpdateUi();
    var home = Path.of(System.getenv("HICT_APP_HOME"));
    var payload = home;
    if (state == State.INSTALLED_UP_TO_DATE) {
      payload = InstallPaths.system().versionDirectory("3.0.440-ci1-d19b912");
      try {
        Files.createDirectories(payload);
        Files.writeString(payload.resolve("payload-files.sha256"), "");
      } catch (java.io.IOException error) {
        throw new java.io.UncheckedIOException(error);
      }
    }
    var installation = new LauncherInstallation(payload);
    assertEquals(state == State.INSTALLED_UP_TO_DATE, installation.installed());
    var install = new InstallationDialogs(null, installation, () -> home,
      () -> home, ignored -> {}, () -> true, () -> {});
    var panel = launcher.createMainPanel(updater, install.footer());
    var file = "folder/deep/workspace/" + state.map() + ".hict.hdf5";
    launcher.renderMainStatus(state.running() || state == State.STARTING, state.running() || state == State.PORT_CONFLICT,
      state == State.ERROR ? 1 : null, new SessionStatus(file, false, 343_000_000));
    if (state == State.AUTOSAVE_RECOVERY) {
      launcher.showCrashRecovery(Instant.parse("2026-12-03T23:44:00Z"), Instant.parse("2026-12-03T23:41:00Z"));
    }
    try {
      var latest = LauncherUpdateUi.class.getDeclaredField("latest");
      latest.setAccessible(true);
      var refresh = LauncherUpdateUi.class.getDeclaredMethod("refresh");
      refresh.setAccessible(true);
      if (state == State.UPDATE_AVAILABLE || state == State.RUNNING_WITH_UPDATE) {
        latest.set(updater, new UpdateClient.Check(UpdateClient.State.AVAILABLE, "3.0.436-ci1-4232ab8", "", null));
        refresh.invoke(updater);
      } else if (state == State.READY_TO_RESTART) {
        var ready = LauncherUpdateUi.class.getDeclaredMethod("readyCard", String.class, Runnable.class, boolean.class);
        ready.setAccessible(true);
        updater.banner().add((JPanel) ready.invoke(null, "3.0.436-ci1-4232ab8", (Runnable) () -> {}, true));
        updater.banner().setVisible(true);
      } else {
        var checked = LauncherUpdateUi.class.getDeclaredField("checkedAt");
        checked.setAccessible(true);
        checked.set(updater, Instant.parse("2026-12-03T15:32:00Z"));
        latest.set(updater, new UpdateClient.Check(UpdateClient.State.CURRENT, null, "", null));
        refresh.invoke(updater);
      }
    } catch (ReflectiveOperationException error) {
      throw new AssertionError(error);
    }
    return panel;
  }

  private static void verifyMain(Container main, State state) {
    var textFailures = new java.util.ArrayList<String>();
    collectMainTextFailures(main, main, textFailures);
    assertTrue(textFailures.isEmpty(), () -> state + ": " + String.join(" | ", textFailures));
    verifyPrimaryAction(main, main, state.primary());
    verifyPrimaryAction(main, main, "Settings");
    verifyPrimaryAction(main, main, "Help");
    for (String name : new String[]{"Open data folder", "Show portable files"}) {
      var button = components(main, AbstractButton.class).stream().filter(action ->
        name.equals(action.getAccessibleContext().getAccessibleName())).findFirst().orElseThrow();
      var bounds = SwingUtilities.convertRectangle(button.getParent(), button.getBounds(), main);
      assertTrue(button.isFocusable() && button.isVisible() && bounds.width > 0 && bounds.height > 0
        && new Rectangle(main.getSize()).contains(bounds), name + " is not fully visible at " + bounds);
      assertEquals(button.getToolTipText(), button.getAccessibleContext().getAccessibleDescription());
    }
    if (state.running()) {
      verifyPrimaryAction(main, main, "Stop");
      assertTrue(components(main, WrappedText.class).stream().anyMatch(text -> text.isVisible()
        && text.getText().equals("Map: " + state.map() + " · 343 MB memory")), "Show the full map name and memory");
    }
    if (state == State.PORT_CONFLICT)
      assertTrue(components(main, JLabel.class).stream().anyMatch(label -> label.isVisible()
        && "Port in use by another program".equals(label.getText())));
    if (state == State.UPDATE_AVAILABLE || state == State.RUNNING_WITH_UPDATE) {
      verifyPrimaryAction(main, main, "Update");
    }
    if (state == State.READY_TO_RESTART) verifyPrimaryAction(main, main, "Restart");
    if (state == State.AUTOSAVE_RECOVERY) {
      verifyPrimaryAction(main, main, "Show log");
      assertTrue(components(main, JLabel.class).stream().anyMatch(label ->
        label.getText() != null && label.getText().startsWith("HiCT stopped unexpectedly at")));
      assertTrue(components(main, WrappedText.class).stream().anyMatch(text ->
        text.getText().endsWith("was autosaved. Start HiCT and choose Restore.")));
    }
    verifyNoScroll(main);
  }

  private static void collectMainTextFailures(Container root, Container parent, java.util.List<String> failures) {
    for (var component : parent.getComponents()) {
      if (!component.isVisible()) continue;
      String text = component instanceof JLabel label ? label.getText()
        : component instanceof AbstractButton button ? button.getText() : null;
      if (component instanceof JLabel || component instanceof AbstractButton) {
        if (component.getWidth() < component.getPreferredSize().width) {
          failures.add("Clipped control: " + text + " at " + component.getWidth() + " px (preferred "
            + component.getPreferredSize().width + " px)");
        }
        var bounds = SwingUtilities.convertRectangle(parent, component.getBounds(), root);
        if (bounds.x < 0 || bounds.x + bounds.width > root.getWidth()) failures.add("Off-screen control: " + text);
        if (text != null && text.contains("…") && !AUTHORED_ELLIPSES.contains(text)) {
          failures.add("Ellipsized text: " + text);
        }
      }
      if (component instanceof Container nested) collectMainTextFailures(root, nested, failures);
    }
  }

  private static void verifyNoScroll(Container root) {
    for (var child : root.getComponents()) {
      if (!child.isVisible()) continue;
      if (child instanceof JScrollPane) throw new AssertionError("Main Launcher contains a scroll pane");
      if (child instanceof Container inner) verifyNoScroll(inner);
    }
  }

  private static void verifyContrast() {
    for (String text : Set.of("Label.foreground", "Label.disabledForeground", "HiCT.link")) {
      for (String background : Set.of("Panel.background", "HiCT.card", "HiCT.notice")) {
        verifyContrast(UIManager.getColor(text), UIManager.getColor(background));
      }
    }
    verifyContrast(Color.WHITE, UIManager.getColor("HiCT.primary"));
  }

  private static void verifyContrast(Color foreground, Color background) {
    double a = luminance(foreground);
    double b = luminance(background);
    if ((Math.max(a, b) + .05) / (Math.min(a, b) + .05) < 4.5) {
      throw new AssertionError("Insufficient text contrast for " + foreground + " on " + background);
    }
  }

  private static double luminance(Color c) {
    return .2126 * linear(c.getRed()) + .7152 * linear(c.getGreen()) + .0722 * linear(c.getBlue());
  }

  private static double linear(int channel) {
    double value = channel / 255.0;
    return value <= .04045 ? value / 12.92 : Math.pow((value + .055) / 1.055, 2.4);
  }

  private static void checkAndCapture(Container root, int logicalWidth, Path output) {
    int width = logicalWidth;
    int height = LauncherSizing.em(30);
    root.setSize(width, height);
    layOut(root);
    verify(root);
    capture(root, output);
  }

  private static void capture(Container root, Path output) {
    var image = new BufferedImage(root.getWidth(), root.getHeight(), BufferedImage.TYPE_INT_RGB);
    var graphics = image.createGraphics();
    try {
      root.printAll(graphics);
      ImageIO.write(image, "png", output.toFile());
      System.out.println(output.getFileName() + " at " + root.getWidth() + " × " + root.getHeight());
    } catch (java.io.IOException ex) {
      throw new java.io.UncheckedIOException(ex);
    } finally {
      graphics.dispose();
    }
  }

  private static void layOut(Container parent) {
    parent.doLayout();
    for (Component child : parent.getComponents()) {
      if (child instanceof Container container) {
        layOut(container);
      }
    }
  }

  private static boolean primaryActionContained(Container root, Container parent, String text) {
    for (var child : parent.getComponents()) {
      if (!child.isVisible()) continue;
      if (child instanceof AbstractButton button && text.equals(button.getText())) {
        var bounds = SwingUtilities.convertRectangle(parent, child.getBounds(), root);
        if (!root.contains(bounds.getLocation()) || bounds.x + bounds.width > root.getWidth()
            || bounds.y + bounds.height > root.getHeight() || !button.isFocusable()
            || button.getHeight() < button.getPreferredSize().height
            || SwingUtilities.getAncestorOfClass(JScrollPane.class, button) != null) {
          throw new AssertionError("Primary control clipped or outside the focus order: " + text + " at " + bounds);
        }
        return true;
      }
      if (child instanceof Container nested && primaryActionContained(root, nested, text)) return true;
    }
    return false;
  }

  private static void verifyPrimaryAction(Container root, Container parent, String text) {
    if (!primaryActionContained(root, parent, text)) throw new AssertionError("Missing primary control: " + text);
  }

  private static void verify(Container parent) {
    for (Component child : parent.getComponents()) {
      if (!child.isVisible()) {
        continue;
      }
      if (child instanceof JScrollPane scroll && (scroll.getHorizontalScrollBarPolicy()
        != JScrollPane.HORIZONTAL_SCROLLBAR_NEVER || scroll.getHorizontalScrollBar().isVisible())) {
        throw new AssertionError("Unexpected horizontal scrollbar");
      }
      if (child instanceof AbstractButton button && button.getText() != null
        && PERFORMANCE_CONTROLS.contains(button.getText())
        && button.getHeight() < button.getMinimumSize().height) {
        throw new AssertionError("Performance control clipped vertically: " + button.getText());
      }
      if (child instanceof JLabel label && label.getText() != null && !label.getText().startsWith("<html>")) {
        FontMetrics metrics = label.getFontMetrics(label.getFont());
        int contentWidth = label.getWidth() - label.getInsets().left - label.getInsets().right;
        int iconWidth = label.getIcon() == null ? 0 : label.getIcon().getIconWidth()
          + (label.getText().isEmpty() ? 0 : label.getIconTextGap());
        if (metrics.stringWidth(label.getText()) + iconWidth > contentWidth && label.getHeight() > 0) {
          throw new AssertionError("Label clipped at width " + contentWidth + " · " + label.getText());
        }
      }
      if (child instanceof WrappedText message && !message.getText().isBlank()
          && message.getHeight() < message.getPreferredSize().height) {
        throw new AssertionError("Message clipped vertically at " + message.getWidth() + " × " + message.getHeight()
          + " (needs " + message.getPreferredSize().height + " px): " + message.getText());
      }
      if (child instanceof Container container) {
        verify(container);
      }
    }
  }

  private static String runtimeClasspath() throws Exception {
    var paths = new LinkedHashSet<String>();
    ClassLoader loader = LauncherLayoutTest.class.getClassLoader();
    for (ClassLoader current = loader; current != null; current = current.getParent()) {
      if (current instanceof URLClassLoader urls) {
        for (var url : urls.getURLs()) {
          if ("file".equals(url.getProtocol())) {
            paths.add(Path.of(url.toURI()).toString());
          }
        }
      }
    }
    paths.add(System.getProperty("java.class.path"));
    return String.join(java.io.File.pathSeparator, paths);
  }
}
