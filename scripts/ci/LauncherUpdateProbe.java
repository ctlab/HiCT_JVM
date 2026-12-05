import javax.imageio.ImageIO;
import javax.swing.AbstractButton;
import javax.swing.JComboBox;
import javax.swing.JComponent;
import javax.swing.JDialog;
import javax.swing.JFrame;
import javax.swing.JLabel;
import javax.swing.JList;
import javax.swing.SwingUtilities;
import javax.swing.text.JTextComponent;
import java.awt.Component;
import java.awt.Container;
import java.awt.Point;
import java.awt.Rectangle;
import java.awt.Robot;
import java.awt.Window;
import java.awt.event.InputEvent;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

/** Controls the actual packaged Swing windows and captures their pixels from the hosted desktop. */
public final class LauncherUpdateProbe {
  private record View(String text, Rectangle bounds, Rectangle updateBounds, int step) { }

  public static void premain(String evidence) {
    if (!launcherRequested()) return;
    Thread.ofPlatform().name("launcher-update-qa").daemon().start(() -> {
      var directory = Path.of(evidence).resolve(Long.toString(ProcessHandle.current().pid()));
      try {
        Files.createDirectories(directory);
        run(directory);
      } catch (Exception failure) {
        try { Files.writeString(directory.resolve("error.txt"), failure.toString()); }
        catch (Exception logFailure) { failure.addSuppressed(logFailure); }
        failure.printStackTrace();
      }
    });
  }

  private static boolean launcherRequested() {
    if (!Boolean.getBoolean("hict.windows.launcher.argv")) {
      return System.getProperty("sun.java.command", "").endsWith(" launcher");
    }
    // The signed Windows stub passes the CLI arguments as length-prefixed UTF-16.
    var arguments = System.getenv("HICT_WINDOWS_LAUNCHER_ARGV");
    var launcher = "launcher";
    return arguments != null && arguments.length() > launcher.length()
      && arguments.charAt(0) == launcher.length() + 1 && arguments.startsWith(launcher, 1);
  }

  private static void run(Path directory) throws Exception {
    var version = LauncherUpdateProbe.class.getClassLoader().getResourceAsStream("version.txt");
    try (version) {
      if (version == null) throw new IllegalStateException("The packaged version resource is unavailable");
      Files.writeString(directory.resolve("version.txt"), new String(version.readAllBytes(), StandardCharsets.UTF_8).strip());
    }
    var robot = new Robot();
    var request = directory.resolve("request.txt");
    var result = directory.resolve("result.txt");
    var snapshot = directory.resolve("view.txt");
    List<Integer> captured = new ArrayList<>();
    while (true) {
      if (Files.isRegularFile(request)) {
        var command = Files.readString(request).strip().split("\t", 3);
        Files.delete(request);
        try {
          switch (command[1]) {
            case "click" -> click(command[2], robot);
            case "updates" -> selectUpdates(robot);
            case "capture" -> {
              var file = directory.resolve(command[2] + ".png");
              for (int attempt = 0; !Files.exists(file) && attempt < 20; attempt++) {
                var screen = view().bounds();
                if (screen != null && capture(robot, screen, file)) break;
                Thread.sleep(100);
              }
              if (!Files.isRegularFile(file)) throw new IllegalStateException("Could not capture a painted Launcher window");
            }
            default -> throw new IllegalArgumentException("Unexpected command " + command[1]);
          }
          Files.writeString(result, command[0] + " OK");
        } catch (Exception failure) {
          Files.writeString(result, command[0] + " ERROR " + failure);
        }
      }
      var view = view();
      // Keep a heartbeat even if no widget changes, so a handoff cannot reuse a dead JVM.
      var temporary = directory.resolve("view.partial");
      Files.writeString(temporary, view.text());
      try { Files.move(temporary, snapshot, StandardCopyOption.REPLACE_EXISTING); }
      catch (java.nio.file.AccessDeniedException pendingRead) {
        // Windows may deny replacement during the controller's concurrent read.
      }
      if (view.step() > 0 && view.updateBounds() != null && !captured.contains(view.step()) &&
          capture(robot, view.updateBounds(), directory.resolve("update-step-" + view.step() + ".png"))) {
        Files.writeString(directory.resolve("update-step-" + view.step() + ".txt"), view.text());
        captured.add(view.step());
      }
      Thread.sleep(120);
    }
  }

  private static List<Window> visibleWindows() {
    return Arrays.stream(Window.getWindows()).filter(Window::isShowing).toList();
  }

  private static List<Component> components(Component component) {
    var result = new ArrayList<Component>();
    if (component.isShowing()) {
      result.add(component);
      if (component instanceof Container container)
        for (var child : container.getComponents()) result.addAll(components(child));
    }
    return result;
  }

  private static String title(Window window) {
    if (window instanceof JFrame frame) return frame.getTitle();
    if (window instanceof JDialog dialog) return dialog.getTitle();
    return "";
  }

  private static View view() throws Exception {
    var answer = new AtomicReference<View>();
    SwingUtilities.invokeAndWait(() -> {
      var windows = visibleWindows();
      Rectangle active = null, update = null;
      int step = 0;
      var text = new StringBuilder();
      for (var window : windows) {
        var title = title(window);
        if (title.isBlank()) continue;
        text.append(title).append('\n');
        active = window.getBounds();
        if (title.startsWith("Updating to HiCT ")) update = active;
        for (var component : components(window)) {
          String value = switch (component) {
            case AbstractButton button -> button.isEnabled() ? "Button: " + button.getText() : "";
            case JLabel label -> label.getText();
            case JTextComponent field -> field.getText();
            case JComponent widget -> widget.getAccessibleContext() == null ? ""
              : widget.getAccessibleContext().getAccessibleName();
            default -> "";
          };
          if (value != null && !value.isBlank()) {
            text.append(value).append('\n');
            if (title.startsWith("Updating to HiCT ") && value.matches("^Step [1-6] of 6.*"))
              step = Character.digit(value.charAt(5), 10);
          }
        }
      }
      answer.set(new View(text.toString(), active, update, step));
    });
    return answer.get();
  }

  private static void click(String text, Robot robot) throws Exception {
    var center = new AtomicReference<Point>();
    var pointerRest = new AtomicReference<Point>();
    SwingUtilities.invokeAndWait(() -> {
      for (var window : visibleWindows().reversed()) {
        for (var component : components(window)) {
          if (component instanceof AbstractButton button && button.isEnabled() && text.equals(button.getText())) {
            button.scrollRectToVisible(new Rectangle(button.getSize()));
            window.toFront();
            var point = button.getLocationOnScreen();
            point.translate(button.getWidth() / 2, button.getHeight() / 2);
            center.set(point);
            if ("Settings".equals(text)) {
              var bounds = window.getBounds();
              pointerRest.set(new Point((int) bounds.getCenterX(), (int) bounds.getCenterY()));
            }
            return;
          }
        }
      }
    });
    if (center.get() == null) throw new IllegalStateException("Missing enabled button " + text);
    if (pointerRest.get() != null) {
      // The cursor can land over the new title bar after restart and open Windows Snap Layouts.
      // Move it away before clicking Settings, which the operating system popup can cover.
      robot.mouseMove(pointerRest.get().x, pointerRest.get().y);
      robot.delay(500);
    }
    clickAt(center.get(), robot);
  }

  private static void selectUpdates(Robot robot) throws Exception {
    var center = new AtomicReference<Point>();
    var selected = new AtomicReference<>(false);
    SwingUtilities.invokeAndWait(() -> {
      for (var window : visibleWindows().reversed()) {
        if (!"HiCT Settings".equals(title(window))) continue;
        for (var component : components(window)) {
          if (component instanceof JList<?> list && "Settings categories".equals(list.getAccessibleContext().getAccessibleName())) {
            for (int i = 0; i < list.getModel().getSize(); i++) {
              if (!"Updates".equals(list.getModel().getElementAt(i).toString())) continue;
              list.ensureIndexIsVisible(i);
              var cell = list.getCellBounds(i, i);
              var point = list.getLocationOnScreen();
              point.translate(cell.x + cell.width / 2, cell.y + cell.height / 2);
              center.set(point);
              return;
            }
          }
          if (component instanceof JComboBox<?> select && "Settings category".equals(select.getAccessibleContext().getAccessibleName())) {
            for (int i = 0; i < select.getItemCount(); i++) {
              if (!"Updates".equals(select.getItemAt(i).toString())) continue;
              select.setSelectedIndex(i);
              selected.set(true);
              return;
            }
          }
        }
      }
    });
    if (center.get() != null) clickAt(center.get(), robot);
    else if (!selected.get()) throw new IllegalStateException("Missing Updates category");
  }

  private static void clickAt(Point point, Robot robot) {
    robot.mouseMove(point.x, point.y);
    robot.mousePress(InputEvent.BUTTON1_DOWN_MASK);
    robot.mouseRelease(InputEvent.BUTTON1_DOWN_MASK);
  }

  private static boolean capture(Robot robot, Rectangle bounds, Path file) throws Exception {
    robot.waitForIdle();
    var image = robot.createScreenCapture(bounds);
    int background = image.getRGB(image.getWidth() / 2, image.getHeight() / 2);
    int different = 0;
    for (int y = 0; y < image.getHeight() && different < 30; y += 2)
      for (int x = 0; x < image.getWidth() && different < 30; x += 2)
        if (image.getRGB(x, y) != background) different++;
    if (different < 30) return false;
    ImageIO.write(image, "png", file.toFile());
    return true;
  }
}
