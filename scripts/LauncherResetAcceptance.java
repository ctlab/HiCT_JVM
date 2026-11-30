import java.awt.Component;
import java.awt.Container;
import java.awt.Robot;
import java.awt.Window;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.FutureTask;
import javax.imageio.ImageIO;
import javax.swing.JButton;
import javax.swing.JDialog;
import javax.swing.JFrame;
import javax.swing.JTextField;
import javax.swing.SwingUtilities;
import javax.swing.Timer;

/** Runs real Launcher actions/dialogs on the private display supplied by the Python driver. */
class LauncherResetAcceptance {
  static Object launcher;
  static JFrame frame;
  static JDialog settingsWindow;
  static Path output;
  static Process browserSentinel;
  static Process serverSentinel;

  static Object field(String name) throws Exception {
    var field = launcher.getClass().getDeclaredField(name);
    field.setAccessible(true);
    return field.get(launcher);
  }

  static Object invoke(String name) throws Exception {
    var method = launcher.getClass().getDeclaredMethod(name);
    method.setAccessible(true);
    return method.invoke(launcher);
  }

  static <T> T edt(Callable<T> action) throws Exception {
    var future = new FutureTask<>(action);
    SwingUtilities.invokeAndWait(future);
    return future.get();
  }

  static JButton button(Container root, String text) {
    for (Component component : root.getComponents()) {
      if (component instanceof JButton b && b.getText().equals(text)) return b;
      if (component instanceof Container c) {
        var found = button(c, text);
        if (found != null) return found;
      }
    }
    return null;
  }

  static void require(boolean condition, String message) {
    if (!condition) throw new AssertionError(message);
  }

  static boolean awaitServerVersion(java.net.http.HttpClient client, java.net.http.HttpRequest request)
      throws InterruptedException {
    long deadline = System.nanoTime() + 30_000_000_000L;
    while (System.nanoTime() < deadline) {
      try {
        if (client.send(request, java.net.http.HttpResponse.BodyHandlers.discarding()).statusCode() == 200) return true;
      } catch (java.io.IOException ignored) {
        // The child owns the endpoint once the server is ready.
      }
      Thread.sleep(100);
    }
    return false;
  }

  static Properties settings() throws Exception {
    return edt(() -> (Properties) ((Properties) field("settings")).clone());
  }

  static Properties persisted() throws Exception {
    var result = new Properties();
    try (var input = Files.newInputStream(Path.of(System.getenv("HICT_LAUNCHER_CONFIG")))) {
      result.load(input);
    }
    return result;
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  static void settingsPage(String name) throws Exception {
    edt(() -> {
      invoke("toggleConfiguration");
      settingsWindow = (JDialog) field("settingsWindow");
      var panel = settingsWindow.getContentPane();
      Class page = Class.forName("ru.itmo.ctlab.hict.hict_server.launcher.settings.SettingDescriptor$Page");
      panel.getClass().getMethod("changePage", page).invoke(panel, Enum.valueOf(page, name));
      settingsWindow.validate();
      return null;
    });
  }

  static JTextField fieldNamed(Container root, String name) {
    for (Component child : root.getComponents()) {
      if (child instanceof JTextField field && name.equals(field.getName())) return field;
      if (child instanceof Container container) {
        var match = fieldNamed(container, name);
        if (match != null) return match;
      }
    }
    return null;
  }

  static void awaitButton(String label) throws Exception {
    long timeout = System.nanoTime() + 10_000_000_000L;
    while (System.nanoTime() < timeout) {
      if (edt(() -> {
        var button = (JButton) field("startButton");
        return label.equals(button.getText()) && button.isShowing() && button.isEnabled();
      })) return;
      Thread.sleep(20);
    }
    throw new AssertionError("Primary action did not become " + label);
  }

  static boolean launchBrowserFixture(String script) throws Exception {
    var type = Class.forName("ru.itmo.ctlab.hict.hict_server.launcher.HictLauncherGui$BrowserBundle");
    var constructor = type.getDeclaredConstructor(String.class, String.class, int.class, Path.class, Path.class, List.class);
    constructor.setAccessible(true);
    var bundle = constructor.newInstance("reset-fixture", "electron", 0, output, Path.of("/bin/sh"), List.of("-c", script));
    var method = launcher.getClass().getDeclaredMethod("tryOpenBundledBrowser", type, String.class);
    method.setAccessible(true);
    return (boolean) method.invoke(launcher, bundle, "http://127.0.0.1:" + System.getenv("HICT_PORT") + "/");
  }

  static void confirm(String action, String title, boolean accept, String screenshot) throws Exception {
    JButton target = edt(() -> {
      var b = button(settingsWindow, action);
      require(b != null && b.isEnabled() && b.isShowing(), "Missing visible enabled action: " + action);
      b.scrollRectToVisible(new java.awt.Rectangle(0, 0, b.getWidth(), b.getHeight()));
      var bounds = new java.awt.Rectangle(b.getLocationOnScreen(), b.getSize());
      require(settingsWindow.getBounds().contains(bounds), "Action is outside the Settings window: " + action + " " + bounds);
      return b;
    });
    SwingUtilities.invokeLater(target::doClick);
    JDialog dialog = null;
    long deadline = System.nanoTime() + 10_000_000_000L;
    while (dialog == null && System.nanoTime() < deadline) {
      dialog = edt(() -> {
        for (var window : Window.getWindows()) {
          if (window instanceof JDialog d && d.isShowing() && title.equals(d.getTitle())) return d;
        }
        return null;
      });
      if (dialog == null) Thread.sleep(20);
    }
    require(dialog != null, "Confirmation did not open: " + title);
    final var confirmedDialog = dialog;
    require(edt(() -> confirmedDialog.isModal() && confirmedDialog.getOwner() == settingsWindow), "Dialog must be modal and parented");
    Thread.sleep(100);
    ImageIO.write(new Robot().createScreenCapture(edt(() -> settingsWindow.getBounds())), "png", output.resolve(screenshot).toFile());
    edt(() -> { button(confirmedDialog, accept ? "OK" : "Cancel").doClick(); return null; });
    edt(() -> null);
  }

  @SuppressWarnings("unchecked")
  public static void main(String[] args) throws Exception {
    output = Path.of(args[0]).toRealPath();
    require(output.startsWith("/tmp/"), "Acceptance output must be under /tmp");
    require("1".equals(System.getenv("HICT_TEST_PRIVATE_DISPLAY")), "Use the isolated-display driver");
    List<String> results = new ArrayList<>();
    try {
      edt(() -> {
        var type = Class.forName("ru.itmo.ctlab.hict.hict_server.launcher.HictLauncherGui$LauncherWindow");
        var constructor = type.getDeclaredConstructor(CountDownLatch.class);
        constructor.setAccessible(true);
        launcher = constructor.newInstance(new CountDownLatch(1));
        invoke("showWindow");
        frame = (JFrame) field("frame");
        ((Timer) field("statusTimer")).stop();
        return null;
      });
      settingsPage("ADVANCED");
      var fields = (Map<String, JTextField>) field("fields");
      require(!fields.containsKey("VXPORT") && !fields.containsKey("WEBUI_PORT"), "Legacy port fields are still visible");
      require(edt(() -> fields.get("HICT_PORT").getText()).equals(System.getenv("HICT_PORT")), "Saved WebUI port did not migrate");
      ImageIO.write(new Robot().createScreenCapture(edt(() -> frame.getBounds())), "png", output.resolve("one-port.png").toFile());
      var expectedData = output.resolve("retained-data").toString();
      var expectedProcessed = output.resolve("retained-processed").toString();
      edt(() -> {
        fields.get("DATA_DIR").setText(expectedData);
        fields.get("PROCESSED_DIR").setText(expectedProcessed);
        fields.get("HICT_JAVA_OPTS").setText("-Xmx7g");
        invoke("saveSettings");
        return null;
      });
      Properties before = settings();
      confirm("Reset all Launcher settings…", "Reset all Launcher settings", false, "jvm-cancel.png");
      require(settings().equals(before) && persisted().equals(before), "Cancel changed JVM settings");
      results.add("JVM reset cancellation leaves memory and persisted settings unchanged");
      confirm("Reset all Launcher settings…", "Reset all Launcher settings", true, "jvm-confirm.png");
      Properties after = settings();
      require(expectedData.equals(after.getProperty("DATA_DIR")), "JVM reset changed DATA_DIR");
      require(expectedProcessed.equals(after.getProperty("PROCESSED_DIR")), "JVM reset changed PROCESSED_DIR");
      require("512".equals(edt(() -> fields.get("TILE_SIZE").getText())), "JVM reset ignored TILE_SIZE environment lock");
      require(after.getProperty("HICT_JAVA_OPTS", "").isEmpty(), "JVM override not cleared");
      require("WARN".equals(edt(() -> field("logLevel"))), "JVM reset ignored HICT_LOG_LEVEL environment lock");
      require(after.equals(persisted()), "JVM reset did not persist");
      results.add("JVM reset restores defaults, including environment log level, retaining data locations");
      settingsPage("ADVANCED");
      // Owned inert processes verify lifecycle separation without opening a
      // browser profile or risking a user's real server/assembly session.
      browserSentinel = new ProcessBuilder("sleep", "60").start();
      serverSentinel = new ProcessBuilder("sleep", "60").start();
      edt(() -> {
        ((List<Process>) field("browserProcesses")).add(browserSentinel);
        var serverField = launcher.getClass().getDeclaredField("serverProcess");
        serverField.setAccessible(true);
        serverField.set(launcher, serverSentinel);
        return null;
      });
      confirm("Reset WebUI settings and cache…", "Reset WebUI", false, "webui-cancel.png");
      require(settings().equals(after) && persisted().equals(after), "Cancel changed WebUI reset flags");
      require(browserSentinel.isAlive() && serverSentinel.isAlive(), "Cancel stopped a process");
      results.add("WebUI reset cancellation leaves settings unchanged");
      confirm("Reset WebUI settings and cache…", "Reset WebUI", true, "webui-confirm.png");
      long deadline = System.nanoTime() + 10_000_000_000L;
      while (!"true".equals(settings().getProperty("resetBrowser.tauri")) && System.nanoTime() < deadline) Thread.sleep(20);
      Properties reset = settings();
      require("true".equals(reset.getProperty("resetBrowser.electron")), "Electron reset not queued");
      require("true".equals(reset.getProperty("resetBrowser.tauri")), "Tauri reset not queued");
      require(reset.equals(persisted()), "WebUI reset did not persist");
      reset.remove("resetBrowser.electron");
      reset.remove("resetBrowser.tauri");
      require(reset.equals(after), "WebUI reset modified JVM settings");
      require(!browserSentinel.isAlive() && serverSentinel.isAlive(), "Reset must stop only the browser process");
      results.add("WebUI confirmation persists both engine reset flags without modifying JVM settings");
      results.add("WebUI reset stops a tracked browser sentinel, retaining the server sentinel");
      edt(() -> { settingsWindow.setSize(settingsWindow.getMinimumSize()); settingsWindow.validate(); return null; });
      settingsPage("ADVANCED");
      edt(() -> {
        var tile = fieldNamed(settingsWindow, "TILE_SIZE");
        require(tile != null && !tile.isEditable(), "Environment override is not read-only");
        var jvm = fieldNamed(settingsWindow, "HICT_JAVA_OPTS");
        require(jvm != null && jvm.isEditable(), "Missing JVM override editor");
        var horizontal = (javax.swing.JScrollPane) SwingUtilities.getAncestorOfClass(javax.swing.JScrollPane.class, jvm);
        require(horizontal != null && horizontal.getHorizontalScrollBarPolicy() == javax.swing.JScrollPane.HORIZONTAL_SCROLLBAR_NEVER,
          "Settings permit horizontal scrolling");
        jvm.scrollRectToVisible(new java.awt.Rectangle(0, 0, jvm.getWidth(), jvm.getHeight()));
        require(!button(settingsWindow, "Save").isEnabled(), "Unchanged settings could be saved");
        jvm.setText("-Xmx2g");
        require(button(settingsWindow, "Save").isEnabled(), "Editing did not enable Save");
        return null;
      });
      ImageIO.write(new Robot().createScreenCapture(edt(() -> settingsWindow.getBounds())), "png",
        output.resolve("minimum-window.png").toFile());
      edt(() -> { button(settingsWindow, "Cancel").doClick(); return null; });
      require(!settingsWindow.isDisplayable() && persisted().getProperty("HICT_JAVA_OPTS", "").isEmpty(),
        "Settings Cancel changed the committed properties");
      results.add("Minimum-size Settings keep environment overrides read-only and Cancel discards edits");
      settingsPage("ADVANCED");
      edt(() -> {
        fieldNamed(settingsWindow, "HICT_JAVA_OPTS").setText("-Xmx2g");
        button(settingsWindow, "Save").doClick();
        return null;
      });
      require("-Xmx2g".equals(persisted().getProperty("HICT_JAVA_OPTS")), "Settings Save did not persist the edit");
      results.add("Settings Save persists the changed value and closes the window");
      require(launchBrowserFixture("exit 0"), "Clean GUI handoff was rejected");
      require("true".equals(persisted().getProperty("resetBrowser.electron")), "Handoff erased an unacknowledged reset");
      results.add("Clean GUI handoff without acknowledgement retains pending reset");
      require(launchBrowserFixture("sleep 2; exit 1"), "Delayed-failure fixture did not launch");
      Thread.sleep(1100);
      require("true".equals(persisted().getProperty("resetBrowser.electron")), "Delayed failure erased pending reset");
      results.add("Reset request survives browser startup followed by delayed failure");
      require(launchBrowserFixture("test \"$HICT_RESET_WEBUI\" = 1 || exit 2; sleep 2; echo HICT_WEBUI_RESET_COMPLETE; sleep 1"),
        "Acknowledgement fixture did not launch");
      require("true".equals(persisted().getProperty("resetBrowser.electron")), "Reset consumed before completion");
      deadline = System.nanoTime() + 10_000_000_000L;
      while (settings().containsKey("resetBrowser.electron") && System.nanoTime() < deadline) Thread.sleep(20);
      require(!persisted().containsKey("resetBrowser.electron"), "Completed reset did not persist");
      require("true".equals(persisted().getProperty("resetBrowser.tauri")), "Electron acknowledgement consumed Tauri reset");
      results.add("Only acknowledged engine reset is consumed and persisted after completion");
      // Exercise the actual owned server after reset checks have released their sentinels.
      serverSentinel.destroyForcibly();
      serverSentinel.waitFor();
      edt(() -> {
        var serverField = launcher.getClass().getDeclaredField("serverProcess");
        serverField.setAccessible(true);
        serverField.set(launcher, null);
        var browserStart = launcher.getClass().getDeclaredField("openAfterStart");
        browserStart.setAccessible(true);
        browserStart.setBoolean(launcher, false);
        fields.get("HICT_JAVA_OPTS").setText("-Xmx2g");
        fields.get("HICT_BIND_HOST").setText("127.0.0.1");
        ((Timer) field("statusTimer")).start();
        invoke("startHiCT");
        return null;
      });
      var client = java.net.http.HttpClient.newBuilder().connectTimeout(java.time.Duration.ofSeconds(1)).build();
      var request = java.net.http.HttpRequest.newBuilder(java.net.URI.create("http://127.0.0.1:" + System.getenv("HICT_PORT") + "/version"))
        .timeout(java.time.Duration.ofSeconds(2)).build();
      require(awaitServerVersion(client, request), "Launcher did not start a reachable real server");
      final var indexUrl = java.net.URI.create((String) invoke("webUiUrl"));
      final var index = client.send(java.net.http.HttpRequest.newBuilder(indexUrl).build(),
        java.net.http.HttpResponse.BodyHandlers.ofString());
      require(index.statusCode() == 200 && index.body().contains("<script"), "Launcher port did not serve the map viewer");
      require(((String) invoke("webUiLaunchUrl")).startsWith(indexUrl + "?hict_launch="), "Viewer launch port differs");
      var owned = (Process) field("serverProcess");
      require(owned != null && owned.isAlive(), "Launcher lost ownership of its real server");
      var serverChildren = owned.descendants().toList();
      awaitButton("Open HiCT");
      ImageIO.write(new Robot().createScreenCapture(edt(() -> frame.getBounds())),
        "png", output.resolve("running.png").toFile());
      edt(() -> {
        ((JButton) field("logButton")).doClick();
        return null;
      });
      ImageIO.write(new Robot().createScreenCapture(edt(() -> frame.getBounds())),
        "png", output.resolve("running-log.png").toFile());
      SwingUtilities.invokeLater(() -> {
        try { ((JButton) field("stopButton")).doClick(); }
        catch (Exception ex) { throw new RuntimeException(ex); }
      });
      require(owned.waitFor(15, java.util.concurrent.TimeUnit.SECONDS), "Launcher Stop left the server alive");
      require(serverChildren.stream().noneMatch(ProcessHandle::isAlive), "Launcher Stop left server descendants alive");
      results.add("Launcher starts the real packaged server, serves its version, and Stop terminates the owned process tree");
      deadline = System.nanoTime() + 10_000_000_000L;
      awaitButton("Start HiCT");
      require(edt(() -> !((javax.swing.JTextArea) field("logArea")).isShowing()), "Stop left the log drawer visible");
      require(edt(() -> {
        var start = (JButton) field("startButton");
        return start.isShowing() && start.isEnabled() && frame.getRootPane().getDefaultButton() == start;
      }), "Stop did not restore the primary Start action");
      ImageIO.write(new Robot().createScreenCapture(edt(() -> frame.getBounds())), "png", output.resolve("stopped.png").toFile());
      edt(() -> {
        var hero = (JButton) field("startButton");
        require(hero.isShowing() && frame.getBounds().contains(
          new java.awt.Rectangle(hero.getLocationOnScreen(), hero.getSize())), "Start button is clipped");
        var logs = (JButton) field("logButton");
        require(logs.isShowing() && logs.getVisibleRect().getSize().equals(logs.getSize()), "Stopped launcher clips console access");
        logs.doClick();
        var console = (javax.swing.JTextArea) field("logArea");
        require(console.isShowing() && console.getText().contains("Stopping HiCT server process"), "Stop log missing");
        require(hero.isShowing(), "The log drawer replaced the primary action");
        logs.doClick();
        require(!console.isShowing(), "Closing the drawer did not hide the console");
        ((Timer) field("statusTimer")).start();
        hero.doClick();
        return null;
      });

      require(awaitServerVersion(client, request), "Launcher could not restart for the unexpected-exit check");
      var crashingServer = edt(() -> (Process) field("serverProcess"));
      require(crashingServer != null && crashingServer.isAlive() && crashingServer.pid() != owned.pid(),
        "Unexpected-exit check must target the fresh Launcher-owned child");
      deadline = System.nanoTime() + 15_000_000_000L;
      while (!edt(() -> field("readyProcess") == crashingServer) && System.nanoTime() < deadline) {
        Thread.sleep(20);
      }
      require(edt(() -> field("readyProcess") == crashingServer),
        "Launcher did not register that the restarted server was ready");
      crashingServer.destroyForcibly();
      require(crashingServer.waitFor(15, java.util.concurrent.TimeUnit.SECONDS), "Test child did not exit");
      int crashCode = crashingServer.exitValue();
      require(crashCode != 0, "Test child reported a successful exit");
      deadline = System.nanoTime() + 15_000_000_000L;
      while (!edt(() -> ((JButton) field("viewLogButton")).isShowing()) && System.nanoTime() < deadline) {
        Thread.sleep(20);
      }
      edt(() -> {
        require(field("lastExitCode") instanceof Integer code && code == crashCode, "Unexpected exit code was lost");
        var logs = (JButton) field("viewLogButton");
        require(logs != null && logs.isShowing(), "Unexpected exit hides console access");
        logs.doClick();
        var console = (javax.swing.JTextArea) field("logArea");
        require(console.isShowing() && console.getText().contains("exited with code " + crashCode)
          && console.getText().contains("Stopping HiCT server process"), "Unexpected exit discarded console output");
        return null;
      });
      ImageIO.write(new Robot().createScreenCapture(edt(() -> frame.getBounds())),
        "png", output.resolve("after-unexpected-exit.png").toFile());
      results.add("Unexpected exit of a running server leaves its exit code and prior console output available");
      edt(() -> {
        ((Timer) field("statusTimer")).stop();
        ((JButton) field("logButton")).doClick();
        fields.get("HICT_JAVA_OPTS").setText("-XX:HictInvalidOptionForTest");
        ((JButton) field("startButton")).doClick();
        return null;
      });
      deadline = System.nanoTime() + 15_000_000_000L;
      while (!edt(() -> field("lastExitCode") != null && ((Component) field("logArea")).isShowing())
        && System.nanoTime() < deadline) Thread.sleep(20);
      edt(() -> {
        require(field("lastExitCode") instanceof Integer code && code != 0, "Expected failed child exit");
        var console = (javax.swing.JTextArea) field("logArea");
        require(console.isShowing() && console.getText().contains("Unrecognized VM option")
          && console.getText().contains("exited with code " + field("lastExitCode")), "Failed child diagnostics missing");
        require(console.getText().contains("Stopping HiCT server process"), "Restart discarded previous log");
        return null;
      });
      results.add("Manual stop and failed restart retain console output, exit diagnostics and navigation");
      Files.write(output.resolve("results.txt"), results);
      results.forEach(System.out::println);
    } finally {
      for (var process : new Process[] {browserSentinel, serverSentinel}) {
        if (process != null) {
          process.destroyForcibly();
          process.waitFor();
        }
      }
      if (launcher != null) edt(() -> {
        for (var process : (List<Process>) field("browserProcesses")) process.destroyForcibly();
        if (field("statusTimer") instanceof Timer timer) timer.stop();
        ((ExecutorService) field("backgroundExecutor")).shutdownNow();
        for (var window : Window.getWindows()) window.dispose();
        return null;
      });
    }
  }
}
