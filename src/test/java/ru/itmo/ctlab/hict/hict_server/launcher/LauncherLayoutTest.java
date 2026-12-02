package ru.itmo.ctlab.hict.hict_server.launcher;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.Theme;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.FormBuilder;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.LauncherSizing;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.WrappedText;
import ru.itmo.ctlab.hict.hict_server.launcher.core.ServerProcess.SessionStatus;
import ru.itmo.ctlab.hict.hict_server.launcher.install.InstallationDialogs;
import ru.itmo.ctlab.hict.hict_server.launcher.install.LauncherInstallation;
import ru.itmo.ctlab.hict.hict_server.launcher.settings.SettingsPanel;
import ru.itmo.ctlab.hict.hict_server.launcher.update.LauncherUpdateUi;
import ru.itmo.ctlab.hict.hict_server.launcher.update.UpdateClient;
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
import javax.swing.JScrollPane;
import javax.swing.SwingUtilities;
import javax.swing.JTextField;
import javax.swing.plaf.FontUIResource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class LauncherLayoutTest {
  private static final Set<String> PERFORMANCE_CONTROLS = Set.of("Automatic", "Light", "Heavy", "Custom",
    "Custom limits");
  private static final int[][] WORK_AREAS = {
    {1366, 768}, {1920, 1080}, {3840, 2160}
  };
  private enum State {
    STOPPED, STARTING, RUNNING, UPDATE_AVAILABLE, READY_TO_RESTART, ERROR, RUNNING_WITH_UPDATE;
    boolean running() { return this == RUNNING || this == RUNNING_WITH_UPDATE; }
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
        var workArea = LauncherSizing.workArea(frame);
        LauncherSizing.fitMainWindow(frame, size.factor(), true);
        assertEquals(Math.min(LauncherSizing.em(62), workArea.width * 9 / 10), frame.getWidth());
        assertTrue(frame.getHeight() >= Math.min(LauncherSizing.em(37), workArea.height * 9 / 10));
        assertTrue(workArea.contains(frame.getBounds()));
      } finally {
        frame.dispose();
      }
    });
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
    for (String scale : new String[]{"1", "1.25", "1.5", "2"}) {
      var output = report.resolve("scale-" + scale + ".txt");
      var process = new ProcessBuilder(java, "-Duser.home=" + home, "-Djava.awt.headless=true",
        "-Dsun.java2d.uiScale=" + scale, "-Dflatlaf.uiScale=1", "-cp", classpath,
        LauncherLayoutTest.class.getName(), report.toString(), scale)
        .redirectErrorStream(true).redirectOutput(output.toFile());
      process.environment().keySet().removeIf(key -> key.startsWith("HICT_") || key.equals("DATA_DIR"));
      process.environment().put("HICT_APP_HOME", home.toString());
      process.environment().put("HICT_HOME", home.resolve("installed").toString());
      try (var ephemeral = new java.net.ServerSocket(0)) {
        process.environment().put("HICT_PORT", Integer.toString(ephemeral.getLocalPort()));
      }
      process.environment().put("HICT_LAUNCHER_CONFIG", home.resolve("launcher.properties").toString());
      var child = process.start();
      try {
        assertTrue(child.waitFor(45, TimeUnit.SECONDS), "Headless layout pass exceeded 45 seconds");
        assertEquals(0, child.exitValue(), Files.readString(output, StandardCharsets.UTF_8));
      } finally {
        if (child.isAlive()) {
          child.destroyForcibly();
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
        for (var theme : new Theme[]{Theme.LIGHT, Theme.DARK}) {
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
                  main.setSize(Math.min(cap.width, LauncherSizing.em(36)), main.getPreferredSize().height);
                  layOut(main);
                  main.setSize(main.getWidth(), main.getPreferredSize().height);
                  layOut(main);
                  if (main.getPreferredSize().height + LauncherSizing.em(1.9) <= cap.height) break;
                  float smaller = LauncherSizing.smaller(effective);
                  if (smaller == effective) throw new AssertionError("Compact launcher exceeds the working area");
                  effective = smaller;
                } while (true);
                if (size == LauncherSizing.Size.EXTRA_LARGE && systemScale == 1.5
                    && workArea[0] == 1366 && state == State.RUNNING_WITH_UPDATE
                    && Math.abs(effective - LauncherSizing.Size.LARGE.factor()) > .01) {
                  throw new AssertionError("At 1366×768 and 150%, Extra large must fall back to Large. Got " + effective);
                }
                verify(main);
                verifyMain(main, state);
                System.out.printf("%s %s %s %sx%s %.2f %dx%d%n", theme, size, state, workArea[0], workArea[1],
                  systemScale, main.getWidth(), main.getHeight());
              }
            }
          }
        }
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
        for (int width : new int[]{480, 640, 860}) {
          var settings = launcher.createSettingsPanel(() -> {});
          for (Page page : Page.values()) {
            settings.changePage(page);
            checkAndCapture(settings, width, Path.of(args[0], page.name().toLowerCase(java.util.Locale.ROOT)
              + "-" + args[1] + "-" + width + ".png"));
          }
        }
      });
    } catch (Throwable error) {
      error.printStackTrace();
      System.exit(1);
    }
  }

  private static JPanel mainInState(State state) {
    var launcher = new HictLauncherGui.LauncherWindow(new CountDownLatch(1));
    var updater = launcher.createUpdateUi();
    var home = Path.of(System.getenv("HICT_APP_HOME"));
    var install = new InstallationDialogs(null, new LauncherInstallation(home), () -> home,
      () -> home, ignored -> {}, () -> true, () -> {});
    var panel = launcher.createMainPanel(updater, install.footer());
    var file = "folder/deep/workspace/idAnoQuad.Orlando2.1.pri."
      + "a-very-long-sample-name-that-does-not-fit-at-large-display-scales.mapq0.1000.hict.hdf5";
    launcher.renderMainStatus(state.running() || state == State.STARTING, state.running(),
      state == State.ERROR ? 1 : null, new SessionStatus(file, false, 343_000_000));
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
    verifyPrimaryAction(main, main, state.primary());
    verifyPrimaryAction(main, main, "Settings");
    verifyPrimaryAction(main, main, "Help");
    if (state.running()) verifyPrimaryAction(main, main, "Stop");
    if (state == State.UPDATE_AVAILABLE || state == State.RUNNING_WITH_UPDATE) {
      verifyPrimaryAction(main, main, "Update");
    }
    if (state == State.READY_TO_RESTART) verifyPrimaryAction(main, main, "Restart");
    verifyNoScroll(main);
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
    var image = new BufferedImage(width, height, BufferedImage.TYPE_INT_RGB);
    var graphics = image.createGraphics();
    try {
      root.printAll(graphics);
      ImageIO.write(image, "png", output.toFile());
      System.out.println(output.getFileName() + " at " + width + " × " + height);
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
        int iconWidth = label.getIcon() == null ? 0 : label.getIcon().getIconWidth() + label.getIconTextGap();
        if (metrics.stringWidth(label.getText()) + iconWidth > contentWidth && label.getHeight() > 0) {
          throw new AssertionError("Label clipped at width " + contentWidth + " · " + label.getText());
        }
      }
      if (child instanceof WrappedText message && !message.getText().isBlank()
          && message.getHeight() < message.getPreferredSize().height) {
        throw new AssertionError("Message clipped vertically: " + message.getText());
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
