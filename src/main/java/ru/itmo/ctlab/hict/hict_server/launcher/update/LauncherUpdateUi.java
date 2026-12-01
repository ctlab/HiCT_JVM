package ru.itmo.ctlab.hict.hict_server.launcher.update;

import com.formdev.flatlaf.ui.FlatEmptyBorder;
import com.formdev.flatlaf.util.UIScale;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.LauncherSizing;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.WrappedText;

import io.vertx.core.json.JsonObject;
import ru.itmo.ctlab.hict.hict_server.launcher.install.InstallManager;
import ru.itmo.ctlab.hict.hict_server.launcher.install.LauncherInstallation;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.WrappedText;

import javax.swing.BorderFactory;
import javax.swing.BoxLayout;
import javax.swing.JButton;
import javax.swing.JDialog;
import javax.swing.JComponent;
import javax.swing.JLabel;
import javax.swing.JOptionPane;
import javax.swing.JPanel;
import javax.swing.JProgressBar;
import javax.swing.JTextArea;
import javax.swing.SwingUtilities;
import javax.swing.SwingWorker;
import javax.swing.WindowConstants;
import java.awt.BorderLayout;
import java.awt.Color;
import java.awt.Component;
import java.awt.FlowLayout;
import java.awt.GridLayout;
import java.awt.Font;
import java.awt.Toolkit;
import java.awt.Window;
import java.awt.datatransfer.StringSelection;
import java.awt.event.WindowAdapter;
import java.awt.event.WindowEvent;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;

public final class LauncherUpdateUi {
  public interface Host {
    UpdateClient.Channel channel();
    boolean checkOnStart();
    boolean mapOpen();
    Path dataDirectory();
    void stopForRestart(boolean saveSession) throws IOException, InterruptedException;
    void restartFailed();
    void closeAfterHandoff();
    void browse(URI uri);
    void open(Path path);
    void log(String message);
    default void layoutChanged() {}
  }

  private enum RestartChoice { SAVE, DISCARD, CANCEL }
  private static final DateTimeFormatter CHECK_TIME =
    DateTimeFormatter.ofPattern("HH:mm").withZone(ZoneId.systemDefault());

  private final Window owner;
  private final Host host;
  private final LauncherInstallation installation;
  private final LauncherUpdates operations;
  private final LauncherUpdateState storage;
  private final String current;
  private final boolean disabled = "1".equals(System.getenv("HICT_UPDATE_DISABLE"));
  private final JPanel banner = new JPanel(new BorderLayout());
  private final JPanel stableSwitch = new JPanel();
  private final JPanel checkStatus = new JPanel();
  private final JPanel footer = new JPanel(new BorderLayout(5, 0));
  private final WrappedText footerText = new WrappedText("", this::footerTextWidth);
  private final JButton forceCheck;
  private UpdateClient.Check latest;
  private Instant checkedAt;
  private UpdateClient.Channel activeChannel;
  private boolean checking;
  private String hiddenVersion;
  private JsonObject receipt;

  public LauncherUpdateUi(Window owner, String current, LauncherInstallation installation, Host host) {
    this.owner = owner;
    this.current = current;
    this.installation = installation;
    this.host = host;
    this.operations = new LauncherUpdates(installation);
    this.storage = new LauncherUpdateState(installation.manager().paths());
    banner.setBorder(BorderFactory.createEmptyBorder(2, 16, 4, 16));
    stableSwitch.setLayout(new BoxLayout(stableSwitch, BoxLayout.Y_AXIS));
    stableSwitch.setAlignmentX(Component.LEFT_ALIGNMENT);
    checkStatus.setLayout(new BoxLayout(checkStatus, BoxLayout.Y_AXIS));
    checkStatus.setAlignmentX(Component.LEFT_ALIGNMENT);
    footer.setBorder(BorderFactory.createEmptyBorder(0, 16, 8, 16));
    forceCheck = button("Check now", () -> check(true));
    footer.add(footerText, BorderLayout.CENTER);
    footer.add(forceCheck, BorderLayout.EAST);
    loadCached();
    refresh();
  }

  public JPanel banner() { return banner; }
  public JPanel footer() { return footer; }
  public Path statusFile() { return storage.file(); }

  private int footerTextWidth() {
    int width = footer.getWidth();
    if (footer.getParent() != null && footer.getParent().getWidth() > 0) {
      var insets = footer.getParent().getInsets();
      width = footer.getParent().getWidth() - insets.left - insets.right;
    }
    var insets = footer.getInsets();
    int buttonWidth = forceCheck != null && forceCheck.isVisible()
      ? forceCheck.getPreferredSize().width + ((BorderLayout) footer.getLayout()).getHgap() : 0;
    return width - insets.left - insets.right - buttonWidth;
  }

  public void opened() {
    refresh();
    if (host.checkOnStart()) check(false);
  }

  public void settingsChanged() {
    if (activeChannel != host.channel()) {
      activeChannel = host.channel();
      latest = null;
      checkedAt = null;
    }
    refresh();
  }

  private void loadCached() {
    activeChannel = host.channel();
    try {
      JsonObject stored = storage.read();
      if (current.equals(stored.getString("current"))
        && LauncherUpdateState.wireChannel(activeChannel).equals(stored.getString("channel"))) {
        checkedAt = Instant.parse(stored.getString("checkedAt"));
        latest = new UpdateClient.Check(UpdateClient.State.valueOf(stored.getString("result")),
          stored.getString("version"), stored.getString("detail", ""), null, stored.getString("message", ""));
      }
      receipt = readLastReceipt();
    } catch (IOException | RuntimeException invalid) {
      host.log("Could not read the saved update status: " + invalid.getMessage());
    }
  }

  private JsonObject readLastReceipt() throws IOException {
    Path root = installation.manager().paths().root();
    JsonObject good = readReceipt(root.resolve("last-update.json"));
    JsonObject bad = readReceipt(root.resolve("last-update-failed.json"));
    if (bad != null && current.equals(bad.getString("previous"))
      && (good == null || bad.getLong("since", 0L) >= good.getLong("since", 0L))) return bad.put("status", "failed");
    return good != null && current.equals(good.getString("version")) ? good : null;
  }

  private static JsonObject readReceipt(Path path) throws IOException {
    return Files.isRegularFile(path, java.nio.file.LinkOption.NOFOLLOW_LINKS) && Files.size(path) <= 1024
      ? new JsonObject(Files.readString(path)) : null;
  }

  private UpdateClient client() throws IOException, GeneralSecurityException {
    return new UpdateClient(installation.manager().paths(), current);
  }

  private void check(boolean forced) {
    if (checking || disabled) return;
    UpdateClient.Channel channel = host.channel();
    if (!forced && checkedAt != null && activeChannel == channel
      && Instant.now().isBefore(checkedAt.plus(Duration.ofDays(1)))) return;
    checking = true;
    refresh();
    new SwingWorker<UpdateClient.Check, Void>() {
      @Override protected UpdateClient.Check doInBackground() throws Exception {
        return client().check(channel, current, UpdateClient.installedBuildNumber(), operations.preferWindowsExe());
      }

      @Override protected void done() {
        checking = false;
        if (host.channel() != channel) {
          refresh();
          return;
        }
        try {
          latest = get();
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
        } catch (ExecutionException unavailable) {
          latest = UpdateCheckFailure.classify(unavailable.getCause());
        }
        if (latest != null) {
          activeChannel = channel;
          checkedAt = Instant.now();
          try {
            storage.checked(current, channel, latest, checkedAt);
          } catch (IOException failure) {
            host.log("Could not save the update check: " + failure.getMessage());
          }
          if (!latest.detail().isBlank()) host.log(latest.detail());
        }
        refresh();
      }
    }.execute();
  }

  private void refresh() {
    forceCheck.setEnabled(!checking && !disabled);
    String channel = host.channel() == UpdateClient.Channel.STABLE ? "Stable" : "Development";
    String status = disabled ? "Update checks are off" : checking ? "Checking for updates…" : "";
    if (!checking && !disabled && latest != null) {
      status = switch (latest.state()) {
        case OFFLINE -> "You're offline";
        case KEYRING_INVALID -> "Update keys could not be verified";
        case TLS_FAILURE -> "Secure connection blocked";
        case RATE_LIMITED -> "GitHub rate limit reached";
        case GITHUB_UNAVAILABLE -> "GitHub is having problems";
        case TIMED_OUT -> "Update check timed out";
        case CHECK_FAILED -> "Couldn't check for updates";
        case EXPIRED -> "Couldn’t check for updates";
        case NOT_CONFIGURED -> KeyringVerifier.UNCONFIGURED;
        case CURRENT, UNSIGNED_RELEASE -> "Up to date";
        default -> "";
      };
    }
    if (checkedAt != null && !checking && !disabled) {
      status += (status.isEmpty() ? "" : " · ") + "checked " + CHECK_TIME.format(checkedAt);
    }
    footerText.setText(channel + (status.isEmpty() ? "" : " · " + status));
    banner.removeAll();
    if (receipt != null) banner.add(receiptCard(), BorderLayout.CENTER);
    else if (!disabled && shouldShowLatest()) banner.add(updateCard(), BorderLayout.CENTER);
    banner.setVisible(banner.getComponentCount() > 0);
    banner.revalidate();
    banner.repaint();
    updateStableSwitch();
    updateCheckStatus();
    host.layoutChanged();
  }

  private boolean shouldShowLatest() {
    if (latest == null || (!latest.message().isEmpty() && latest.state() != UpdateClient.State.KEYRING_INVALID)
      || latest.state() == UpdateClient.State.CURRENT || latest.state() == UpdateClient.State.OFFLINE
      || latest.state() == UpdateClient.State.NOT_CONFIGURED || latest.state() == UpdateClient.State.EXPIRED
      || latest.state() == UpdateClient.State.OLDER_STABLE) return false;
    if (latest.version() == null) return true;
    if (latest.version().equals(hiddenVersion)) return false;
    try {
      JsonObject state = storage.read();
      if (!latest.version().equals(state.getString("dismissedVersion"))) return true;
      String remind = state.getString("remindAfter");
      return remind != null && !Instant.now().isBefore(Instant.parse(remind));
    } catch (IOException | RuntimeException ignored) {
      return true;
    }
  }

  private JPanel updateCard() {
    String target = latest.version();
    return switch (latest.state()) {
      case AVAILABLE -> {
        boolean installed = installation.installed();
        String size = latest.offer() == null ? "" : "Download " + megabytes(latest.offer().bytes()) + " · ";
        String detail = installed
          ? size + "Signed by the HiCT release key · your maps, sessions and settings stay in place · you can go back to " + current
          : latest.offer() == null ? "Updates download a new portable file into the folder of this one"
          : "Download " + latest.offer().assetName() + " (" + megabytes(latest.offer().bytes()) + ") beside the current file.";
        var controls = buttons(button(installed ? "Install and restart HiCT" : "Download update",
            () -> install(false)), button("Later", this::hide), button("Skip this version", () -> dismiss(null)));
        var extra = buttons(button("All changes…", () -> host.browse(latest.offer() == null
          ? UpdateClient.RELEASE_PAGE : latest.offer().releasePage())));
        if (!installed) extra.add(button("Install for this user instead", () -> install(true)));
        var actions = new JPanel(new BorderLayout());
        actions.add(controls, BorderLayout.NORTH);
        actions.add(extra, BorderLayout.SOUTH);
        List<String> highlights = latest.offer() == null ? List.of() : latest.offer().notes();
        String message = highlights.isEmpty() ? detail : String.join("\n", highlights.stream().limit(2).toList())
          + "\n\n" + detail;
        yield card("HiCT " + target + " is available — you have " + current, message, actions);
      }
      case NEW_MAJOR -> card("HiCT " + target + " is available — install it by hand once",
        "HiCT is signed with new keys that this version cannot check. After you install the new version, updates are automatic again.",
        buttons(button("Open the HiCT release page", () -> host.browse(UpdateClient.RELEASE_PAGE)),
          button("Remind me next week", () -> dismiss(Instant.now().plus(Duration.ofDays(7))))));
      case UNSIGNED_RELEASE -> card("",
        "HiCT " + target + " is on GitHub, but it is not signed, so the Launcher will not install it. "
          + "You can wait for a signed release or install it by hand.",
        buttons(button("Open the release page", () -> host.browse(UpdateClient.RELEASE_PAGE)),
          button("Dismiss", () -> dismiss(null))));
      case WITHDRAWN -> card("Update blocked: signed with a withdrawn key",
        "HiCT withdrew the key that signed this version. Nothing was installed.",
        buttons(button("Copy details", () -> copy(latest.detail())), button("Dismiss", this::hide)));
      case KEYRING_INVALID -> card("Update blocked", latest.message(), failureActions(latest));
      default -> card("Update blocked: the download is not signed by HiCT",
        "The update information from GitHub did not match the HiCT release key. Nothing was downloaded or installed and HiCT "
          + current + " keeps working. This can mean the connection was intercepted.",
        buttons(button("Copy details", () -> copy(latest.detail())), button("Report a problem…",
          () -> host.browse(URI.create(GitHubUpdateTransport.REPOSITORY + "/issues"))), button("Dismiss", this::hide)));
    };
  }

  private JPanel failureActions(UpdateClient.Check check) {
    return buttons(button("Copy details", () -> copy(check.detail())),
      button("Open the HiCT releases page", () -> host.browse(UpdateClient.RELEASE_PAGE)));
  }

  private void updateCheckStatus() {
    checkStatus.removeAll();
    if (latest != null && !disabled && !latest.message().isEmpty()) {
      checkStatus.add(text(latest.message()));
      checkStatus.add(failureActions(latest));
    } else if (latest != null && !disabled && latest.state() == UpdateClient.State.BLOCKED) {
      checkStatus.add(text("Update blocked. HiCT couldn't verify the signed release information."));
      checkStatus.add(failureActions(latest));
    }
    checkStatus.revalidate();
    checkStatus.repaint();
  }

  private JPanel receiptCard() {
    String version = receipt.getString("version");
    String previous = receipt.getString("previous");
    if ("failed".equals(receipt.getString("status"))) {
      return card("HiCT " + version + " did not start, so " + previous + " was restored",
        "The new version is kept for diagnosis.",
        buttons(button("View its log", () -> host.open(operations.updateDirectory().resolve("startup-" + version + ".log"))),
          button("Try " + version + " again", () -> { receipt = null; install(false); }),
          button("Dismiss", () -> { receipt = null; refresh(); })));
    }
    return card("HiCT was updated to " + version,
      "It started normally. " + previous + " is kept. Go back to " + previous + " in Settings → Updates.",
      buttons(button("Dismiss", () -> { receipt = null; refresh(); })));
  }

  public void updateStarted() {
    try {
      receipt = readLastReceipt();
    } catch (IOException failure) {
      host.log(failure.getMessage());
    }
    refresh();
  }

  private void hide() {
    hiddenVersion = latest.version();
    if (hiddenVersion == null) latest = null;
    refresh();
  }

  private void dismiss(Instant remindAfter) {
    try {
      if (latest.version() != null) storage.dismiss(latest.version(), remindAfter);
    } catch (IOException failure) {
      host.log("Could not save the dismissed update: " + failure.getMessage());
    }
    hide();
  }

  public JPanel settingsPage() {
    var content = new JPanel();
    content.setLayout(new BoxLayout(content, BoxLayout.Y_AXIS));
    content.add(checkStatus);
    content.add(stableSwitch);
    if (host.channel() == UpdateClient.Channel.STABLE && ManifestVerifier.isDevelopmentBuild(current)
      && (latest == null || (latest.state() == UpdateClient.State.OLDER_STABLE && latest.offer() == null))) {
      check(true);
    }
    content.add(settingHeading("Installed versions"));
    try {
      var installed = installation.manager().status();
      if (!installation.installed()) {
        content.add(text("Updates download a new portable file into the folder of this one"));
      } else {
        for (String version : installed.versions()) {
          var item = new JLabel(version + (version.equals(installed.current()) ? " (current)" : ""));
          item.setAlignmentX(Component.LEFT_ALIGNMENT);
          content.add(item);
        }
        if (installed.previous() != null && installed.versions().contains(installed.previous())
            && !installed.previous().equals(installed.current())) {
          content.add(button("Go back to " + installed.previous(), () -> goBack(installed.previous())));
        }
      }
    } catch (IOException failure) {
      content.add(text(failure.getMessage()));
    }
    content.add(settingHeading("Release keys"));
    try {
      var keys = client().currentKeys(current);
      for (var key : keys.keys()) {
        if (keys.withdrawn().contains(key.id())) continue;
        String raw = SignatureVerifier.fingerprint(key.spki()).toUpperCase(Locale.ROOT);
        String groups = raw.replaceAll("(.{4})(?!$)", "$1 ");
        var label = text(key.id() + " · " + (key.algorithm().equals(SignatureVerifier.ECDSA) ? "ECDSA P-256" : key.algorithm())
          + " · " + groups);
        var keyRow = new JPanel(new BorderLayout(6, 0));
        keyRow.setAlignmentX(Component.LEFT_ALIGNMENT);
        keyRow.add(label, BorderLayout.CENTER);
        keyRow.add(button("Copy", () -> copy(groups)), BorderLayout.EAST);
        content.add(keyRow);
      }
      if (keys.keys().isEmpty()) content.add(text(KeyringVerifier.UNCONFIGURED));
    } catch (IOException | GeneralSecurityException | RuntimeException failure) {
      var status = UpdateCheckFailure.classify(failure);
      content.add(text(status.message()));
      content.add(failureActions(status));
      host.log(status.detail());
    }
    return content;
  }

  private void updateStableSwitch() {
    stableSwitch.removeAll();
    if (latest != null && latest.state() == UpdateClient.State.OLDER_STABLE && latest.offer() != null
      && host.channel() == UpdateClient.Channel.STABLE && !latest.version().equals(hiddenVersion) && !disabled) {
      String version = latest.version();
      stableSwitch.add(settingHeading("Stable releases"));
      stableSwitch.add(button("Switch at the next Stable release (recommended)", this::hide));
      stableSwitch.add(button("Install Stable " + version + " now (older than this build)", () -> {
        int choice = JOptionPane.showConfirmDialog(SwingUtilities.getWindowAncestor(stableSwitch),
          "Install Stable " + version + " in place of Development " + current + "?",
          "Install an older Stable version", JOptionPane.OK_CANCEL_OPTION, JOptionPane.WARNING_MESSAGE);
        if (choice == JOptionPane.OK_OPTION) install(!installation.installed(), version);
      }));
    }
    stableSwitch.setVisible(stableSwitch.getComponentCount() > 0);
    stableSwitch.revalidate();
    stableSwitch.repaint();
  }

  private void goBack(String previous) {
    var choice = restartChoice();
    if (choice == RestartChoice.CANCEL) return;
    new SwingWorker<Void, Void>() {
      @Override protected Void doInBackground() throws Exception {
        host.stopForRestart(choice == RestartChoice.SAVE);
        installation.restartUpdated(installation.manager().useVersion(previous));
        return null;
      }

      @Override protected void done() {
        try {
          get();
          host.closeAfterHandoff();
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
        } catch (ExecutionException failure) {
          host.restartFailed();
          showMessage("Could not switch HiCT versions", detail(failure));
        }
      }
    }.execute();
  }

  private RestartChoice restartChoice() {
    if (!host.mapOpen()) return RestartChoice.DISCARD;
    var dialog = new JDialog(owner, "Restart HiCT", java.awt.Dialog.ModalityType.APPLICATION_MODAL);
    var choice = new java.util.concurrent.atomic.AtomicReference<>(RestartChoice.CANCEL);
    var save = button("Save session and restart", () -> {
      choice.set(RestartChoice.SAVE);
      dialog.dispose();
    });
    var discard = button("Restart without saving", () -> {
      choice.set(RestartChoice.DISCARD);
      dialog.dispose();
    });
    var cancel = button("Cancel", dialog::dispose);
    var row = buttons(save, discard, cancel);
    int rowWidth = Math.min(UIScale.scale(476),
      LauncherSizing.workArea(owner).width * 9 / 10 - UIScale.scale(24));
    if (row.getPreferredSize().width > rowWidth)
      row.setLayout(new GridLayout(0, 1, 0, UIScale.scale(3)));
    var content = new JPanel(new BorderLayout(0, UIScale.scale(4)));
    content.setBorder(new FlatEmptyBorder(10, 12, 8, 12));
    content.add(text("HiCT will restart. Save the session first?"), BorderLayout.NORTH);
    content.add(row, BorderLayout.SOUTH);
    dialog.setContentPane(content);
    dialog.setDefaultCloseOperation(WindowConstants.DISPOSE_ON_CLOSE);
    dialog.getRootPane().setDefaultButton(save);
    dialog.getRootPane().registerKeyboardAction(ignored -> dialog.dispose(),
      javax.swing.KeyStroke.getKeyStroke(java.awt.event.KeyEvent.VK_ESCAPE, 0), JComponent.WHEN_IN_FOCUSED_WINDOW);
    float ownerSize = LauncherSizing.currentSize();
    LauncherSizing.fit(dialog, owner, 500, ownerSize, true);
    dialog.setVisible(true);
    LauncherSizing.apply(ownerSize);
    return choice.get();
  }

  private void install(boolean forUser) {
    install(forUser, null);
  }

  private void install(boolean forUser, String confirmedOlderVersion) {
    if (disabled) return;
    boolean restart = installation.installed() || forUser;
    RestartChoice choice = restart ? restartChoice() : RestartChoice.DISCARD;
    if (choice == RestartChoice.CANCEL) return;
    var progress = new DownloadDialog(owner, latest == null ? null : latest.version());
    var channel = host.channel();
    var currentData = host.dataDirectory();
    var task = new SwingWorker<Path, Void>() {
      @Override protected Path doInBackground() throws Exception {
        var updater = client();
        var checked = updater.check(channel, current, UpdateClient.installedBuildNumber(),
          !forUser && operations.preferWindowsExe());
        if (checked.offer() == null
          || (confirmedOlderVersion == null && checked.state() != UpdateClient.State.AVAILABLE)) {
          throw new UpdateRefused(checked);
        }
        var offer = checked.offer();
        progress.begin(offer);
        try (var download = confirmedOlderVersion == null
          ? updater.download(offer, operations.downloadDirectory(), progress::downloaded)
          : updater.downloadConfirmedOlderStable(offer, confirmedOlderVersion, operations.downloadDirectory(), progress::downloaded)) {
          if (isCancelled()) throw new InterruptedException();
          SwingUtilities.invokeAndWait(progress::installing);
          if (isCancelled()) throw new InterruptedException();
          if (!restart) return download.saveBeside(operations.portablePackage());
          host.stopForRestart(choice == RestartChoice.SAVE);
          try {
            var status = forUser ? operations.installForUser(download, currentData, step -> host.log(step.message()))
              : operations.install(download, step -> host.log(step.message()));
            try {
              installation.restartUpdated(status);
            } catch (IOException launchFailed) {
              installation.manager().cancelPendingUpdate(status.current());
              throw launchFailed;
            }
          } catch (IOException failed) {
            SwingUtilities.invokeLater(host::restartFailed);
            throw failed;
          }
          return null;
        }
      }

      @Override protected void done() {
        progress.dialog.dispose();
        LauncherSizing.apply(progress.ownerSize);
        try {
          Path downloaded = get();
          if (restart) host.closeAfterHandoff();
          else showMessage("HiCT " + (latest == null ? "" : latest.version()) + " downloaded", downloaded.toString());
        } catch (CancellationException ignored) {
          host.log("HiCT update download cancelled.");
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
        } catch (ExecutionException failed) {
          if (failed.getCause() instanceof UpdateRefused refusal) {
            latest = refusal.check;
            refresh();
          } else {
            String message = detail(failed);
            showMessage(message.contains("downloaded file is damaged")
              ? "Update stopped: the downloaded file is damaged" : "Could not update HiCT", message);
          }
        }
      }
    };
    progress.cancel.addActionListener(event -> task.cancel(true));
    task.execute();
    progress.dialog.setVisible(true);
  }

  private static final class UpdateRefused extends IOException {
    final UpdateClient.Check check;

    UpdateRefused(UpdateClient.Check check) {
      super(check.detail());
      this.check = check;
    }
  }

  private static final class DownloadDialog {
    final JDialog dialog;
    final float ownerSize = LauncherSizing.currentSize();
    final JButton cancel = new JButton("Cancel");
    final JLabel signing = new JLabel("Verifying the HiCT release key…");
    final JLabel action = new JLabel("Checking for an update…");
    final JProgressBar meter = new JProgressBar(0, 1000);
    long total;
    long lastProgress;

    DownloadDialog(Window owner, String target) {
      dialog = new JDialog(owner, target == null ? "Updating HiCT" : "Updating to HiCT " + target,
        java.awt.Dialog.ModalityType.APPLICATION_MODAL);
      var content = new JPanel();
      content.setBorder(BorderFactory.createEmptyBorder(16, 16, 12, 16));
      content.setLayout(new BoxLayout(content, BoxLayout.Y_AXIS));
      content.add(action);
      content.add(meter);
      content.add(signing);
      content.add(new JLabel("Check the download size and SHA-256"));
      content.add(new JLabel("Unpack beside the current version"));
      content.add(new JLabel("Restart HiCT and check that it starts"));
      content.add(buttons(cancel));
      dialog.setContentPane(content);
      dialog.setDefaultCloseOperation(WindowConstants.DO_NOTHING_ON_CLOSE);
      dialog.addWindowListener(new WindowAdapter() {
        @Override public void windowClosing(WindowEvent event) { if (cancel.isEnabled()) cancel.doClick(); }
      });
      LauncherSizing.fit(dialog, owner, 460, ownerSize, true);
    }

    void begin(UpdateClient.Offer offer) {
      total = offer.bytes();
      SwingUtilities.invokeLater(() -> {
        dialog.setTitle("Updating to HiCT " + offer.version());
        signing.setText("Update information signed by the HiCT release key (" + offer.keyId() + ")");
      });
    }

    void downloaded(long bytes) {
      long now = System.nanoTime();
      if (now - lastProgress < 250_000_000L && bytes != total) return;
      lastProgress = now;
      SwingUtilities.invokeLater(() -> {
        meter.setValue((int) (1000L * bytes / total));
        action.setText("Downloading " + megabytes(bytes) + " of " + megabytes(total));
      });
    }

    void installing() {
      cancel.setEnabled(false);
      meter.setIndeterminate(true);
      action.setText("Checking and unpacking HiCT…");
    }
  }

  private void showMessage(String title, String message) {
    JOptionPane.showMessageDialog(owner, text(message), title, JOptionPane.INFORMATION_MESSAGE);
  }

  private static JPanel card(String title, String message, JPanel controls) {
    var panel = new JPanel(new BorderLayout(0, 4));
    panel.setBorder(BorderFactory.createCompoundBorder(BorderFactory.createLineBorder(new Color(117, 149, 189)),
      new FlatEmptyBorder(8, 10, 4, 10)));
    if (!title.isEmpty()) {
      var heading = text(title);
      heading.setFont(heading.getFont().deriveFont(Font.BOLD));
      panel.add(heading, BorderLayout.NORTH);
    }
    panel.add(text(message), BorderLayout.CENTER);
    panel.add(controls, BorderLayout.SOUTH);
    return panel;
  }

  private static JTextArea text(String value) {
    var label = new WrappedText(value, null);
    label.setFont(new JLabel().getFont());
    label.setColumns(32);
    label.setAlignmentX(Component.LEFT_ALIGNMENT);
    return label;
  }

  private static JPanel buttons(JButton... items) {
    var panel = new JPanel(new FlowLayout(FlowLayout.LEADING, 4, 3));
    for (var button : items) panel.add(button);
    return panel;
  }

  private static JButton button(String text, Runnable action) {
    var button = new JButton(text);
    button.addActionListener(ignored -> action.run());
    return button;
  }

  private static JLabel settingHeading(String label) {
    var heading = new JLabel(label);
    heading.setAlignmentX(Component.LEFT_ALIGNMENT);
    heading.setFont(heading.getFont().deriveFont(Font.BOLD));
    heading.setBorder(BorderFactory.createEmptyBorder(8, 0, 3, 0));
    return heading;
  }

  private static void copy(String value) {
    Toolkit.getDefaultToolkit().getSystemClipboard().setContents(new StringSelection(value), null);
  }

  private static String detail(ExecutionException failure) {
    Throwable cause = failure.getCause() == null ? failure : failure.getCause();
    return cause.getMessage() == null ? cause.getClass().getSimpleName() : cause.getMessage();
  }

  private static String megabytes(long bytes) {
    return String.format(Locale.ROOT, "%.0f MB", bytes / 1_000_000.0);
  }
}
