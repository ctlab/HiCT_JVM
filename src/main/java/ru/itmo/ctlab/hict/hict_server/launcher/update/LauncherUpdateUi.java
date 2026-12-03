package ru.itmo.ctlab.hict.hict_server.launcher.update;

import ru.itmo.ctlab.hict.hict_server.network.TlsTrust;
import com.formdev.flatlaf.ui.FlatEmptyBorder;
import com.formdev.flatlaf.util.UIScale;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.LauncherSizing;

import io.vertx.core.json.JsonObject;
import ru.itmo.ctlab.hict.hict_server.launcher.install.InstallManager;
import ru.itmo.ctlab.hict.hict_server.launcher.install.LauncherInstallation;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.WrappedText;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.ScrollableWidthPanel;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.LauncherIcon;

import javax.swing.BorderFactory;
import javax.swing.BoxLayout;
import javax.swing.JButton;
import javax.swing.JCheckBox;
import javax.swing.JDialog;
import javax.swing.JComponent;
import javax.swing.JLabel;
import javax.swing.JOptionPane;
import javax.swing.JPanel;
import javax.swing.JTextArea;
import javax.swing.SwingUtilities;
import javax.swing.SwingWorker;
import javax.swing.WindowConstants;
import javax.swing.UIManager;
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
  private static final String SIGNING = "Verifying update information";
  public interface Host {
    UpdateClient.Channel channel();
    boolean checkOnStart();
    default TlsTrust.Mode certificateMode() { return TlsTrust.configured(); }
    default boolean verifyUpdateSignatures() { return true; }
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

  private record PortableUpdate(Path path, UpdateClient.Offer offer) {}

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
  private final JLabel footerText = new JLabel();
  private final JLabel signatureWarning = new JLabel("Update signature verification is off");
  private final JButton forceCheck;
  private UpdateClient.Check latest;
  private Instant checkedAt;
  private UpdateClient.Channel activeChannel;
  private TlsTrust.Mode activeTrust;
  private boolean activeSignaturePolicy;
  private boolean checking;
  private String hiddenVersion;
  private JsonObject receipt;
  private boolean checkingUpdateStart;
  private PortableUpdate readyPortable;
  private boolean restartingPortable;

  public LauncherUpdateUi(Window owner, String current, LauncherInstallation installation, Host host) {
    this.owner = owner;
    this.current = current;
    this.installation = installation;
    this.host = host;
    this.operations = new LauncherUpdates(installation);
    this.storage = new LauncherUpdateState(installation.manager().paths());
    stableSwitch.setLayout(new BoxLayout(stableSwitch, BoxLayout.Y_AXIS));
    stableSwitch.setAlignmentX(Component.LEFT_ALIGNMENT);
    checkStatus.setLayout(new BoxLayout(checkStatus, BoxLayout.Y_AXIS));
    checkStatus.setAlignmentX(Component.LEFT_ALIGNMENT);
    footerText.setForeground(UIManager.getColor("Label.disabledForeground"));
    footerText.putClientProperty("FlatLaf.style", "font: 85%");
    forceCheck = link("Check now", () -> check(true));
    var status = new JPanel(new FlowLayout(FlowLayout.LEADING, LauncherSizing.em(.5), 0));
    status.add(footerText);
    status.add(forceCheck);
    footer.add(status, BorderLayout.WEST);
    signatureWarning.setForeground(UIManager.getColor("HiCT.error"));
    signatureWarning.putClientProperty("FlatLaf.style", "font: 85%");
    footer.add(signatureWarning, BorderLayout.SOUTH);
    loadCached();
    refresh();
  }

  public JPanel banner() { return banner; }
  public JPanel footer() { return footer; }
  public Path statusFile() { return storage.file(); }

  public void opened() {
    refresh();
    if (host.checkOnStart()) check(false);
  }

  public void settingsChanged() {
    if (activeChannel != host.channel() || activeTrust != host.certificateMode()
        || activeSignaturePolicy != host.verifyUpdateSignatures()) {
      activeChannel = host.channel();
      activeTrust = host.certificateMode();
      activeSignaturePolicy = host.verifyUpdateSignatures();
      latest = null;
      checkedAt = null;
    }
    refresh();
  }

  private void loadCached() {
    activeChannel = host.channel();
    activeTrust = host.certificateMode();
    activeSignaturePolicy = host.verifyUpdateSignatures();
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
    return new UpdateClient(installation.manager().paths(), current, host.certificateMode(), host.verifyUpdateSignatures());
  }

  private UpdateClient client(boolean acceptedUnverifiedConnection) throws IOException, GeneralSecurityException {
    return acceptedUnverifiedConnection && host.verifyUpdateSignatures()
      ? UpdateClient.withUnverifiedConnection(installation.manager().paths(), current)
      : client();
  }

  private boolean confirmUnverifiedConnection() {
    if (!host.verifyUpdateSignatures()) return false;
    return JOptionPane.showOptionDialog(owner,
      text("HiCT can't verify the secure connection to GitHub. This often happens on corporate networks. "
        + "Updates are signed, so a changed download would be rejected, but others on the network can see "
        + "that you are downloading HiCT."),
      "HiCT can't verify the secure connection to GitHub.", JOptionPane.DEFAULT_OPTION,
      JOptionPane.WARNING_MESSAGE, null, new String[]{"Continue without a secure connection", "Cancel"}, "Cancel") == 0;
  }

  private void check(boolean forced) {
    check(forced, false);
  }

  private void check(boolean forced, boolean acceptedUnverifiedConnection) {
    if (checking || disabled) return;
    UpdateClient.Channel channel = host.channel();
    TlsTrust.Mode mode = host.certificateMode();
    boolean verifySignatures = host.verifyUpdateSignatures();
    if (!forced && checkedAt != null && activeChannel == channel
      && Instant.now().isBefore(checkedAt.plus(Duration.ofDays(1)))) return;
    checking = true;
    refresh();
    new SwingWorker<UpdateClient.Check, Void>() {
      @Override protected UpdateClient.Check doInBackground() throws Exception {
        return client(acceptedUnverifiedConnection)
          .check(channel, current, UpdateClient.installedBuildNumber(), operations.preferWindowsExe());
      }

      @Override protected void done() {
        checking = false;
        if (host.channel() != channel || host.certificateMode() != mode || host.verifyUpdateSignatures() != verifySignatures) {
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
        if (latest != null && latest.certificateFailure() && !acceptedUnverifiedConnection
          && confirmUnverifiedConnection()) {
          check(true, true);
          return;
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
        case NOT_CONFIGURED -> "Updates not set up";
        case CURRENT -> "Up to date";
        case AVAILABLE -> "Update ready to download";
        case UNSIGNED_RELEASE -> "Unsigned release available";
        default -> "";
      };
    }
    if (checkedAt != null && "Up to date".equals(status)) {
      status += " · checked " + CHECK_TIME.format(checkedAt);
    }
    if (readyPortable != null) status = "Ready to restart";
    footerText.setText(status);
    footerText.setVisible(!status.isBlank());
    signatureWarning.setVisible(!host.verifyUpdateSignatures());
    banner.removeAll();
    if (readyPortable != null) {
      banner.add(readyCard(readyPortable.offer().version(), this::restartPortable, !restartingPortable));
    } else if (checkingUpdateStart) {
      var pending = new JPanel(new BorderLayout(0, LauncherSizing.em(.25)));
      pending.setBorder(LauncherSizing.padding(.45, 1, .45, 1));
      pending.add(text("Step 6 of 6 · Check that the new version starts"), BorderLayout.NORTH);
      var progress = new javax.swing.JProgressBar(0, 6);
      progress.setValue(5);
      progress.getAccessibleContext().setAccessibleName("Update progress");
      pending.add(progress, BorderLayout.SOUTH);
      banner.add(pending, BorderLayout.CENTER);
    } else if (receipt != null) banner.add(receiptCard(), BorderLayout.CENTER);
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

  private static JPanel readyCard(String version, Runnable restart, boolean enabled) {
    var action = primary("Restart", restart);
    action.setEnabled(enabled);
    return compactCard("HiCT " + version + " is ready", "Restart to use it", action, null);
  }

  private JPanel updateCard() {
    String target = latest.version();
    return switch (latest.state()) {
      case AVAILABLE -> {
        var offer = latest.offer();
        String summary = offer == null || offer.notes().isEmpty() ? "" : offer.notes().getFirst().strip();
        String detail = offer == null ? summary
          : (summary.isEmpty() ? "" : summary + " · ") + megabytes(offer.bytes());
        yield compactCard("HiCT " + target + " is available", detail,
          primary("Update", () -> install(false)), link("What's new…", this::showOfferDetails));
      }
      case NEW_MAJOR -> compactCard("HiCT " + target + " is available", "A manual update is required",
        button("Open release", () -> host.browse(UpdateClient.RELEASE_PAGE)), link("Later", this::hide));
      case UNSIGNED_RELEASE -> compactCard("Unsigned release available", "HiCT " + target,
        button("Open release", () -> host.browse(UpdateClient.RELEASE_PAGE)), link("Dismiss", this::hide));
      default -> compactCard("Update blocked", "HiCT could not verify the release",
        button("Details…", () -> showMessage("Update blocked", latest.message().isBlank() ? latest.detail() : latest.message())),
        link("Dismiss", this::hide));
    };
  }

  private static JPanel compactCard(String title, String summary, JButton action, JButton details) {
    var panel = new JPanel(new BorderLayout(LauncherSizing.em(.6), 0));
    panel.setBackground(UIManager.getColor("HiCT.notice"));
    panel.setBorder(BorderFactory.createCompoundBorder(
      BorderFactory.createLineBorder(UIManager.getColor("HiCT.link"), 1, true),
      BorderFactory.createEmptyBorder(LauncherSizing.em(.6), LauncherSizing.em(.9),
        LauncherSizing.em(.6), LauncherSizing.em(.9))));
    panel.add(new JLabel(LauncherIcon.UPDATES), BorderLayout.WEST);
    var information = new JPanel(new BorderLayout());
    information.setOpaque(false);
    var heading = new WrappedText(title, information::getWidth);
    heading.setBorder(LauncherSizing.padding(0, 0, 0, 0));
    heading.putClientProperty("FlatLaf.style", "font: bold");
    information.add(heading, BorderLayout.NORTH);
    var summaryRow = new JPanel(new BorderLayout(LauncherSizing.em(.35), 0));
    summaryRow.setOpaque(false);
    if (!summary.isBlank()) {
      var description = new WrappedText(summary, () -> summaryRow.getWidth()
        - (details == null ? 0 : details.getPreferredSize().width + LauncherSizing.em(.35)));
      description.setBorder(LauncherSizing.padding(0, 0, 0, 0));
      description.setForeground(UIManager.getColor("Label.disabledForeground"));
      description.putClientProperty("FlatLaf.style", "font: 90%");
      summaryRow.add(description, BorderLayout.CENTER);
    }
    if (details != null) summaryRow.add(details, BorderLayout.EAST);
    information.add(summaryRow, BorderLayout.CENTER);
    panel.add(information, BorderLayout.CENTER);
    panel.add(action, BorderLayout.EAST);
    return panel;
  }

  private void showOfferDetails() {
    var checked = latest;
    var offer = checked.offer();
    var dialog = new JDialog(owner, "Update HiCT", java.awt.Dialog.ModalityType.APPLICATION_MODAL);
    var content = new JPanel(new BorderLayout(0, LauncherSizing.em(.7)));
    content.setBorder(LauncherSizing.padding(1, 1, 1, 1));
    var heading = new JPanel(new BorderLayout(0, LauncherSizing.em(.25)));
    heading.add(settingHeading("HiCT " + checked.version() + " · "
      + (host.channel() == UpdateClient.Channel.STABLE ? "Stable" : "Development")), BorderLayout.NORTH);
    heading.add(text("You have " + current + "." + (offer == null ? ""
      : " Download " + megabytes(offer.bytes()) + (offer.verifiedManifest()
        ? ", signed by HiCT (key " + offer.keyId() + ")." : ". Update information signature was not checked."))),
      BorderLayout.CENTER);
    content.add(heading, BorderLayout.NORTH);
    var notes = text(offer == null ? "" : String.join("\n", offer.notes().stream().map(note -> "• " + note).toList()));
    var scroll = ScrollableWidthPanel.scroll(notes);
    scroll.setPreferredSize(LauncherSizing.size(32, 9));
    var body = new JPanel(new BorderLayout());
    body.add(scroll, BorderLayout.CENTER);
    var release = link("All changes…", () -> host.browse(offer == null ? UpdateClient.RELEASE_PAGE : offer.releasePage()));
    body.add(release, BorderLayout.SOUTH);
    content.add(body, BorderLayout.CENTER);
    var runs = new JPanel(new BorderLayout());
    var controls = new JPanel(new BorderLayout());
    controls.add(link("Skip this version", () -> { dialog.dispose(); dismiss(null); }), BorderLayout.WEST);
    var update = primary("Update", () -> { dialog.dispose(); install(false); });
    controls.add(buttons(button("Later", () -> { dialog.dispose(); hide(); }), update), BorderLayout.EAST);
    runs.add(controls, BorderLayout.NORTH);
    if (!installation.installed()) {
      var portable = new JPanel(new BorderLayout(LauncherSizing.em(.4), 0));
      portable.add(text("Portable copy: the new version is saved next to this one."), BorderLayout.CENTER);
      portable.add(link("Install for this user instead…", () -> { dialog.dispose(); install(true); }), BorderLayout.EAST);
      runs.add(portable, BorderLayout.CENTER);
    }
    content.add(runs, BorderLayout.SOUTH);
    dialog.setContentPane(content);
    dialog.setDefaultCloseOperation(WindowConstants.DISPOSE_ON_CLOSE);
    dialog.getRootPane().setDefaultButton(update);
    float ownerSize = LauncherSizing.currentSize();
    LauncherSizing.fitEm(dialog, owner, 36, ownerSize, true);
    dialog.setVisible(true);
    LauncherSizing.apply(ownerSize);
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
    var close = link("Dismiss", () -> { receipt = null; refresh(); });
    if ("failed".equals(receipt.getString("status"))) {
      return compactCard("HiCT " + version + " did not start",
        previous + " was restored", button("View its log",
          () -> host.open(operations.updateDirectory().resolve("startup-" + version + ".log"))), close);
    }
    String summary = receipt.getBoolean("portable", false) ? "All 6 steps passed"
      : "All 6 steps passed · Go back in Settings → Updates";
    return compactCard("Updated to " + version + " and started", summary,
      button("Dismiss", () -> { receipt = null; refresh(); }), null);
  }

  public void updateStarting() {
    checkingUpdateStart = true;
    refresh();
  }

  public void updateStarted(boolean portable) {
    checkingUpdateStart = false;
    try {
      receipt = portable || installation.systemWide() ? new JsonObject().put("version", current).put("portable", portable)
        : readLastReceipt();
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
        for (String version : installed.versions()) content.add(installedVersion(installed, version));
        content.add(text("HiCT keeps up to 3 versions plus any you choose to keep."));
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

  private JPanel installedVersion(InstallManager.Status installed, String version) {
    boolean active = version.equals(installed.current());
    var item = new JPanel();
    item.setLayout(new BoxLayout(item, BoxLayout.Y_AXIS));
    item.setAlignmentX(Component.LEFT_ALIGNMENT);
    var label = new JLabel(version + (active ? " (current)" : ""));
    var keep = new JCheckBox("Keep this version", installed.keptVersions().contains(version));
    keep.getAccessibleContext().setAccessibleDescription(version);
    keep.addActionListener(event -> {
      boolean selected = keep.isSelected();
      keep.setEnabled(false);
      new SwingWorker<Void, Void>() {
        @Override protected Void doInBackground() throws IOException {
          installation.setKeepVersion(version, selected);
          return null;
        }

        @Override protected void done() {
          try {
            get();
          } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            keep.setSelected(!selected);
          } catch (ExecutionException failure) {
            keep.setSelected(!selected);
            showMessage("Could not save the version preference", detail(failure));
          } finally {
            keep.setEnabled(true);
          }
        }
      }.execute();
    });
    item.add(label);
    item.add(keep);
    if (!active) item.add(button("Use this version", () -> goBack(version)));
    return item;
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
        installation.restartUpdated(installation.useVersion(previous));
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
    var offer = latest == null ? null : latest.offer();
    install(forUser, confirmedOlderVersion, choice, offer != null && offer.acceptedUnverifiedConnection());
  }

  private void install(boolean forUser, String confirmedOlderVersion, RestartChoice choice,
                       boolean acceptedUnverifiedConnection) {
    boolean restart = installation.installed() || forUser;
    var progress = new DownloadDialog(owner, latest == null ? null : latest.version(), current, restart);
    var channel = host.channel();
    var currentData = host.dataDirectory();
    var task = new SwingWorker<PortableUpdate, Void>() {
      @Override protected PortableUpdate doInBackground() throws Exception {
        var updater = client(acceptedUnverifiedConnection);
        var checked = updater.check(channel, current, UpdateClient.installedBuildNumber(),
          !forUser && operations.preferWindowsExe());
        if (checked.offer() == null
          || (confirmedOlderVersion == null && checked.state() != UpdateClient.State.AVAILABLE)) {
          throw new UpdateRefused(checked);
        }
        var offer = checked.offer();
        progress.begin(offer, updater.verifiedKeyFingerprint(offer));
        Path destination = operations.downloadDirectory();
        var transfer = new UpdateClient.TransferProgress(progress::downloaded, progress::verifying);
        try (var download = !restart ? updater.downloadPortable(offer, destination, transfer)
          : confirmedOlderVersion == null ? updater.download(offer, destination, transfer)
          : updater.downloadConfirmedOlderStable(offer, confirmedOlderVersion, destination, transfer)) {
          if (isCancelled()) throw new InterruptedException();
          progress.unpacking();
          if (!restart) {
            closeCancellationWindow(progress, () -> isCancelled());
            var saved = download.saveBeside(operations.portablePackage());
            progress.unpacked(true);
            return new PortableUpdate(saved, offer);
          }
          var extraction = new InstallManager.ExtractionProgress() {
            @Override public void files(long completed, long total) { progress.extracted(completed, total); }

            @Override public void extracted() throws IOException {
              closeCancellationWindow(progress, () -> isCancelled());
              try {
                host.stopForRestart(choice == RestartChoice.SAVE);
              } catch (InterruptedException cancelled) {
                Thread.currentThread().interrupt();
                throw new java.io.InterruptedIOException("Restart cancelled");
              }
            }
          };
          if (installation.systemWide()) {
            installation.updateSystemPackage(download.file(), offer.version(), offer.channelId(), offer.keyId(),
              currentData, new InstallManager.ExtractionProgress() {
                @Override public void files(long completed, long total) { extraction.files(completed, total); }

                @Override public void extracted() throws IOException {
                  extraction.extracted();
                  progress.unpacked(false);
                  progress.restarting();
                }
              });
            return null;
          }
          var status = forUser ? operations.installForUser(download, currentData, progress::log, extraction)
            : operations.install(download, progress::log, extraction);
          progress.unpacked(false);
          progress.restarting();
          try {
            installation.restartUpdated(status);
          } catch (IOException launchFailed) {
            installation.manager().cancelPendingUpdate(status.current());
            throw launchFailed;
          }
          return null;
        }
      }

      @Override protected void done() {
        try {
          PortableUpdate downloaded = get();
          progress.close();
          if (restart) host.closeAfterHandoff();
          else if (downloaded.path().toString().endsWith(".zip")) {
            showMessage("HiCT " + downloaded.offer().version() + " downloaded", downloaded.path().toString());
          } else {
            readyPortable = downloaded;
            refresh();
          }
        } catch (CancellationException ignored) {
          progress.close();
          host.log("HiCT update download cancelled.");
        } catch (InterruptedException interrupted) {
          progress.close();
          Thread.currentThread().interrupt();
        } catch (ExecutionException failed) {
          if (restart) host.restartFailed();
          Throwable failure = failed.getCause();
          boolean certificateFailure = failure instanceof UpdateRefused refusal
            ? refusal.check.certificateFailure() : TlsTrust.isCertificateFailure(failure);
          Runnable retry = () -> install(forUser, confirmedOlderVersion, choice, acceptedUnverifiedConnection);
          if (certificateFailure && !acceptedUnverifiedConnection && host.verifyUpdateSignatures()) {
            retry = () -> {
              if (confirmUnverifiedConnection()) install(forUser, confirmedOlderVersion, choice, true);
              else progress.dialog.setVisible(true);
            };
          }
          if (failure instanceof UpdateRefused refusal) {
            latest = refusal.check;
            refresh();
          }
          progress.failed(failure, retry);
        }
      }
    };
    progress.cancel.addActionListener(event -> {
      if (progress.failed) progress.close();
      else task.cancel(true);
    });
    task.execute();
    progress.dialog.setVisible(true);
  }

  private static void closeCancellationWindow(DownloadDialog progress, java.util.function.BooleanSupplier cancelled)
    throws IOException {
    try {
      SwingUtilities.invokeAndWait(() -> {
        if (!cancelled.getAsBoolean()) progress.cancel.setEnabled(false);
      });
      if (cancelled.getAsBoolean()) throw new java.io.InterruptedIOException("Update cancelled");
    } catch (InterruptedException failure) {
      Thread.currentThread().interrupt();
      throw new java.io.InterruptedIOException("Update cancelled");
    } catch (java.lang.reflect.InvocationTargetException failure) {
      throw new IOException("Could not show update progress", failure.getCause());
    }
  }

  private void restartPortable() {
    PortableUpdate update = readyPortable;
    if (update == null || restartingPortable) return;
    RestartChoice choice = restartChoice();
    if (choice == RestartChoice.CANCEL) return;
    restartingPortable = true;
    refresh();
    var data = host.dataDirectory();
    new SwingWorker<Void, Void>() {
      @Override protected Void doInBackground() throws Exception {
        update.offer().verifySavedCopy(update.path());
        host.stopForRestart(choice == RestartChoice.SAVE);
        installation.restartPortablePackage(update.path(), data, update.offer().version());
        return null;
      }

      @Override protected void done() {
        restartingPortable = false;
        try {
          get();
          host.closeAfterHandoff();
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
        } catch (ExecutionException failed) {
          host.restartFailed();
          showMessage("Could not restart HiCT", detail(failed));
          refresh();
        }
      }
    }.execute();
  }

  private static final class UpdateRefused extends IOException {
    final UpdateClient.Check check;

    UpdateRefused(UpdateClient.Check check) {
      super(check.detail());
      this.check = check;
    }
  }

  private final class DownloadDialog {
    final JDialog dialog;
    final float ownerSize = LauncherSizing.currentSize();
    final JButton cancel = LauncherSizing.button("Cancel", null, 2.4);
    final JButton retry = primary("Try again", this::retry);
    final UpdateProgressPanel panel;
    final java.util.ArrayDeque<String> log = new java.util.ArrayDeque<>();
    final Window owner;
    final String previous;
    long total;
    long received;
    long downloadStarted;
    long unpackStarted;
    long lastProgress;
    long lastExtraction;
    String extractionDetail;
    boolean failed;
    Runnable retryAction;
    UpdateClient.RejectedDownload rejectedDownload;

    DownloadDialog(Window owner, String target, String previous, boolean restart) {
      this.owner = owner;
      this.previous = previous;
      dialog = new JDialog(owner, target == null ? "Updating HiCT" : "Updating to HiCT " + target,
        java.awt.Dialog.ModalityType.APPLICATION_MODAL);
      if (owner != null) dialog.setIconImages(owner.getIconImages());
      var content = new JPanel(new BorderLayout());
      panel = new UpdateProgressPanel(restart ? previous : null);
      var body = ScrollableWidthPanel.scroll(panel);
      body.setBorder(null);
      content.add(body, BorderLayout.CENTER);
      var footer = new JPanel(new BorderLayout(LauncherSizing.em(.4), 0));
      footer.setBorder(LauncherSizing.padding(0, 1, .7, 1));
      footer.add(link("Show details", this::showDetails), BorderLayout.WEST);
      footer.add(buttons(cancel, retry), BorderLayout.EAST);
      retry.setVisible(false);
      content.add(footer, BorderLayout.SOUTH);
      dialog.setContentPane(content);
      dialog.setDefaultCloseOperation(WindowConstants.DO_NOTHING_ON_CLOSE);
      dialog.addWindowListener(new WindowAdapter() {
        @Override public void windowClosing(WindowEvent event) { if (cancel.isEnabled()) cancel.doClick(); }
      });
      panel.start(UpdateProgressPanel.Step.SIGNING, SIGNING);
      LauncherSizing.fitEm(dialog, owner, 34, ownerSize, true);
    }

    void begin(UpdateClient.Offer offer, String fingerprint) {
      total = offer.bytes();
      downloadStarted = System.nanoTime();
      String groupedFingerprint = fingerprint.toUpperCase(Locale.ROOT).replaceAll("(.{4})(?!$)", "$1 ");
      String detail = offer.verifiedManifest() ? "HiCT release key " + offer.keyId()
        + (groupedFingerprint.isBlank() ? "" : " · fingerprint " + groupedFingerprint) : "";
      String title = offer.verifiedManifest() ? "Update information is signed" : "Update information signature was not checked";
      log(title + (detail.isEmpty() ? "" : " · " + detail));
      SwingUtilities.invokeLater(() -> {
        dialog.setTitle("Updating to HiCT " + offer.version());
        panel.complete(UpdateProgressPanel.Step.SIGNING, title, detail);
        panel.start(UpdateProgressPanel.Step.DOWNLOAD, "Downloading");
        LauncherSizing.fitEm(dialog, owner, 34, ownerSize, false);
      });
    }

    void downloaded(long bytes) {
      received = bytes;
      long now = System.nanoTime();
      if (now - lastProgress < 250_000_000L && bytes != total) return;
      lastProgress = now;
      String speed = String.format(Locale.ROOT, "%.1f MB/s from github.com",
        bytes / 1_000_000d / Math.max(.001, (now - downloadStarted) / 1e9));
      SwingUtilities.invokeLater(() -> panel.advance(UpdateProgressPanel.Step.DOWNLOAD,
        "Downloading " + megabytes(bytes) + " of " + megabytes(total), speed, bytes, total));
    }

    void verifying() {
      log("Downloaded " + megabytes(total));
      SwingUtilities.invokeLater(() -> {
        var download = UpdateProgressPanel.Step.DOWNLOAD;
        panel.complete(download, "Downloaded " + megabytes(total),
          String.format(Locale.ROOT, "%.1f MB/s from github.com",
            total / 1_000_000d / Math.max(.001, (lastProgress - downloadStarted) / 1e9)));
        panel.start(UpdateProgressPanel.Step.VERIFY, "Size and SHA-256");
      });
    }

    void unpacking() {
      unpackStarted = System.nanoTime();
      log("Size and SHA-256 match");
      SwingUtilities.invokeLater(() -> {
        panel.complete(UpdateProgressPanel.Step.VERIFY, "Size and SHA-256 match", "");
        panel.start(UpdateProgressPanel.Step.UNPACK, "Unpacking beside " + previous);
        LauncherSizing.fitEm(dialog, owner, 34, ownerSize, false);
      });
    }

    void extracted(long completed, long expected) {
      long now = System.nanoTime();
      if (now - lastExtraction < 250_000_000L && completed != expected) return;
      lastExtraction = now;
      String files = expected > 0 ? String.format(Locale.US, "%,d of %,d files", completed, expected)
        : String.format(Locale.US, "%,d files", completed);
      String detail = files + String.format(Locale.ROOT, " · %.0f files/s",
        completed / Math.max(.001, (now - unpackStarted) / 1e9)) + "\n"
        + previous + " stays until the new version starts";
      SwingUtilities.invokeLater(() -> panel.advance(UpdateProgressPanel.Step.UNPACK,
        "Unpacking beside " + previous, detail, completed, expected));
      extractionDetail = detail;
    }

    void unpacked(boolean portable) {
      log(portable ? "Package ready to start" : "Unpacking finished");
      String detail = portable ? "Saved beside " + previous
        : extractionDetail == null ? previous + " stays until the new version starts" : extractionDetail;
      SwingUtilities.invokeLater(() -> panel.complete(UpdateProgressPanel.Step.UNPACK,
        portable ? "Package ready to start" : "Unpacking beside " + previous,
        detail));
    }

    void restarting() {
      log("Restart HiCT");
      SwingUtilities.invokeLater(() -> panel.start(UpdateProgressPanel.Step.RESTART, "Restart HiCT"));
    }

    void log(InstallManager.StepResult step) {
      host.log(step.message());
      log(step.message());
    }

    void log(String line) {
      synchronized (log) {
        if (log.size() == 24) log.removeFirst();
        log.addLast(line);
      }
    }

    void failed(Throwable failure, Runnable retryAction) {
      this.failed = true;
      this.retryAction = retryAction;
      String reason = failure.getMessage() == null ? failure.getClass().getSimpleName() : failure.getMessage();
      String title = panel.activeStep() == UpdateProgressPanel.Step.DOWNLOAD && total > 0
        ? "Download stopped at " + megabytes(received) + " of " + megabytes(total) : null;
      log(reason);
      if (failure instanceof UpdateClient.RejectedDownload rejected) {
        rejectedDownload = rejected;
        log("Signing key: " + rejected.keyId);
        log("Expected SHA-256: " + rejected.expectedHash);
        log("Actual SHA-256: " + rejected.actualHash);
        log("Saved as: " + rejected.path);
      }
      panel.fail(title, reason + " HiCT " + previous + " is unchanged.");
      cancel.setText("Close");
      cancel.setEnabled(true);
      retry.setVisible(true);
      dialog.getRootPane().setDefaultButton(retry);
      LauncherSizing.fitEm(dialog, owner, 34, ownerSize, false);
    }

    void showDetails() {
      String tail;
      synchronized (log) {
        tail = String.join("\n", log);
      }
      var logView = ScrollableWidthPanel.scroll(text(tail));
      logView.setPreferredSize(LauncherSizing.size(29, 9));
      if (rejectedDownload == null) {
        JOptionPane.showMessageDialog(dialog, logView, "Update details", JOptionPane.INFORMATION_MESSAGE);
        return;
      }
      int action = JOptionPane.showOptionDialog(dialog, logView, "Update details", JOptionPane.DEFAULT_OPTION,
        JOptionPane.WARNING_MESSAGE, null, new String[]{"Delete the file", "Keep it"}, "Keep it");
      if (action == 0) {
        try {
          rejectedDownload.delete();
          rejectedDownload = null;
        } catch (IOException failure) {
          showMessage("Could not delete the rejected file", failure.getMessage());
        }
      }
    }

    void retry() {
      if (retryAction == null) return;
      close();
      SwingUtilities.invokeLater(retryAction);
    }

    void close() {
      dialog.dispose();
      LauncherSizing.apply(ownerSize);
    }
  }

  private void showMessage(String title, String message) {
    JOptionPane.showMessageDialog(owner, text(message), title, JOptionPane.INFORMATION_MESSAGE);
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

  private static JButton primary(String title, Runnable action) {
    var button = LauncherSizing.button(title, null, 2.4);
    button.setBackground(UIManager.getColor("HiCT.primary"));
    button.setForeground(Color.WHITE);
    button.addActionListener(ignored -> action.run());
    return button;
  }

  private static JButton link(String title, Runnable action) {
    var button = new JButton(title);
    button.setForeground(UIManager.getColor("HiCT.link"));
    button.setBorder(LauncherSizing.padding(0, .25, 0, .25));
    button.setContentAreaFilled(false);
    button.addActionListener(ignored -> action.run());
    return button;
  }

  private static JButton button(String text, Runnable action) {
    var button = LauncherSizing.button(text, null, 2.4);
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
