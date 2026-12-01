package ru.itmo.ctlab.hict.hict_server.launcher;

import com.formdev.flatlaf.util.UIScale;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.Theme;
import ru.itmo.ctlab.hict.hict_server.launcher.settings.SettingDescriptor.Page;

import java.awt.Component;
import java.awt.Container;
import java.awt.Dimension;
import java.awt.FontMetrics;
import java.awt.image.BufferedImage;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import javax.imageio.ImageIO;
import javax.swing.AbstractButton;
import javax.swing.JLabel;
import javax.swing.JScrollPane;
import javax.swing.SwingUtilities;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class LauncherLayoutTest {
  private static final Set<String> PERFORMANCE_CONTROLS = Set.of("Automatic", "Light", "Heavy", "Custom",
    "Custom limits");
  private static final WorkArea[] WORK_AREAS = {
    new WorkArea(1366, 768, 1.5), new WorkArea(1920, 1080, 1.5),
    new WorkArea(1920, 1080, 1), new WorkArea(3840, 2160, 2)
  };

  private record WorkArea(int width, int height, double displayScale) {
    Dimension cappedSize() {
      return new Dimension((int) (width * .9 / displayScale), (int) (height * .9 / displayScale));
    }
  }

  @TempDir Path home;

  @Test
  void mainAndConfigurationFitInEveryScaledWindow() throws Exception {
    var report = Files.createDirectories(Path.of("build/reports/launcher-layout")).toAbsolutePath();
    var java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    var classpath = runtimeClasspath();
    for (String scale : new String[]{"1", "1.5", "2", "2.5", "3"}) {
      var output = report.resolve("scale-" + scale + ".txt");
      var process = new ProcessBuilder(java, "-Duser.home=" + home, "-Djava.awt.headless=true",
        "-Dflatlaf.uiScale=" + scale, "-cp", classpath, LauncherLayoutTest.class.getName(), report.toString(), scale)
        .redirectErrorStream(true).redirectOutput(output.toFile());
      process.environment().keySet().removeIf(key -> key.startsWith("HICT_") || key.equals("DATA_DIR"));
      process.environment().put("HICT_APP_HOME", home.toString());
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
        Theme.LIGHT.apply();
        for (int width : new int[]{480, 640, 860}) {
          var launcher = new HictLauncherGui.LauncherWindow(new CountDownLatch(1));
          var main = launcher.createMainPanel();
          var name = "-" + args[1] + "-" + width + ".png";
          checkAndCapture(main, width, Path.of(args[0], "home" + name));
          var settings = launcher.createSettingsPanel(() -> {});
          for (Page page : Page.values()) {
            settings.changePage(page);
            checkAndCapture(settings, width, Path.of(args[0], page.name().toLowerCase(java.util.Locale.ROOT) + name));
          }
        }
        for (var workArea : WORK_AREAS) {
          var extent = workArea.cappedSize();
          var launcher = new HictLauncherGui.LauncherWindow(new CountDownLatch(1));
          var panel = launcher.createMainPanel();
          var natural = panel.getPreferredSize();
          if (natural.height > extent.height && UIScale.getUserScaleFactor() > 1.5f) {
            UIScale.setZoomFactor(1.5f / UIScale.getUserScaleFactor());
            SwingUtilities.updateComponentTreeUI(panel);
          }
          panel.setSize(Math.min(extent.width, UIScale.scale(560)), extent.height);
          layOut(panel);
          verify(panel);
          verifyPrimaryAction(panel, panel, "Start HiCT");
          UIScale.setZoomFactor(1);
        }
      });
    } catch (Throwable error) {
      error.printStackTrace();
      System.exit(1);
    }
  }

  private static void checkAndCapture(Container root, int logicalWidth, Path output) {
    int width = UIScale.scale(logicalWidth);
    int height = UIScale.scale(480);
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
