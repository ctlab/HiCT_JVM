package ru.itmo.ctlab.hict.hict_server.launcher.update;

import ru.itmo.ctlab.hict.hict_server.network.TlsTrust;
import com.formdev.flatlaf.ui.FlatEmptyBorder;
import com.formdev.flatlaf.util.UIScale;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.LauncherSizing;

import io.vertx.core.json.JsonObject;
import ru.itmo.ctlab.hict.hict_server.launcher.install.InstallManager;
import ru.itmo.ctlab.hict.hict_server.launcher.install.LauncherInstallation;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.WrappedText;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.PathField;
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
import javax.swing.JProgressBar;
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
        if (summary.codePointCount(0, summary.length()) > 60) {
          summary = summary.substring(0, summary.offsetByCodePoints(0, 59)).stripTrailing() + "…";
        }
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
    var heading = singleLine(title);
    heading.putClientProperty("FlatLaf.style", "font: bold");
    information.add(heading, BorderLayout.NORTH);
    var summaryRow = new JPanel(new BorderLayout(LauncherSizing.em(.35), 0));
    summaryRow.setOpaque(false);
    var description = singleLine(summary);
    description.setForeground(UIManager.getColor("Label.disabledForeground"));
    description.putClientProperty("FlatLaf.style", "font: 90%");
    summaryRow.add(description, BorderLayout.CENTER);
    if (details != null) summaryRow.add(details, BorderLayout.EAST);
    information.add(summaryRow, BorderLayout.CENTER);
    panel.add(information, BorderLayout.CENTER);
    panel.add(action, BorderLayout.EAST);
    return panel;
  }

  private static JLabel singleLine(String text) {
    var label = new JLabel(text) {
      @Override public void setBounds(int x, int y, int width, int height) {
        super.setBounds(x, y, width, height);
        if (width > 0) setText(PathField.middleEllipsis(text, getFontMetrics(getFont()), width));
      }
    };
    label.setToolTipText(text);
    label.setMinimumSize(LauncherSizing.size(0, 1.2));
    return label;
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
    return compactCard("HiCT was updated to " + version, "Go back in Settings → Updates",
      button("Dismiss", () -> { receipt = null; refresh(); }), null);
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
          installation.manager().setKeepVersion(version, selected);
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
    var offer = latest == null ? null : latest.offer();
    install(forUser, confirmedOlderVersion, choice, offer != null && offer.acceptedUnverifiedConnection());
  }

  private void install(boolean forUser, String confirmedOlderVersion, RestartChoice choice,
                       boolean acceptedUnverifiedConnection) {
    boolean restart = installation.installed() || forUser;
    var progress = new DownloadDialog(owner, latest == null ? null : latest.version());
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
        progress.begin(offer);
        Path destination = operations.downloadDirectory();
        try (var download = !restart ? updater.downloadPortable(offer, destination, progress::downloaded)
          : confirmedOlderVersion == null ? updater.download(offer, destination, progress::downloaded)
          : updater.downloadConfirmedOlderStable(offer, confirmedOlderVersion, destination, progress::downloaded)) {
          if (isCancelled()) throw new InterruptedException();
          SwingUtilities.invokeAndWait(progress::installing);
          if (isCancelled()) throw new InterruptedException();
          if (!restart) return new PortableUpdate(download.saveBeside(operations.portablePackage()), offer);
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
          PortableUpdate downloaded = get();
          if (restart) host.closeAfterHandoff();
          else if (downloaded.path().toString().endsWith(".zip")) {
            showMessage("HiCT " + downloaded.offer().version() + " downloaded", downloaded.path().toString());
          } else {
            readyPortable = downloaded;
            refresh();
          }
        } catch (CancellationException ignored) {
          host.log("HiCT update download cancelled.");
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
        } catch (ExecutionException failed) {
          Throwable failure = failed.getCause();
          boolean certificateFailure = failure instanceof UpdateRefused refusal
            ? refusal.check.certificateFailure() : TlsTrust.isCertificateFailure(failure);
          if (failure instanceof UpdateClient.RejectedDownload rejected) {
            showRejectedDownload(rejected, () -> install(forUser, confirmedOlderVersion, choice, acceptedUnverifiedConnection));
          } else if (certificateFailure && !acceptedUnverifiedConnection && confirmUnverifiedConnection()) {
            install(forUser, confirmedOlderVersion, choice, true);
          } else if (failure instanceof UpdateRefused refusal) {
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

  private void showRejectedDownload(UpdateClient.RejectedDownload rejected, Runnable retry) {
    String details = rejected.getMessage() + "\n\n"
      + "Signing key: " + rejected.keyId + "\n"
      + "Expected SHA-256: " + rejected.expectedHash + "\n"
      + "Actual SHA-256: " + rejected.actualHash + "\n"
      + "Saved as: " + rejected.path;
    var options = new String[]{"Download again", "Delete the file", "Keep it"};
    int selected = JOptionPane.showOptionDialog(owner, text(details), "Update download rejected",
      JOptionPane.DEFAULT_OPTION, JOptionPane.WARNING_MESSAGE, null, options, options[2]);
    if (selected == 0) retry.run();
    if (selected == 1) {
      try {
        rejected.delete();
      } catch (IOException failure) {
        showMessage("Could not delete the rejected file", failure.getMessage());
      }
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
        installation.restartPortablePackage(update.path(), data);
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
        signing.setText(offer.verifiedManifest()
          ? "Update information signed by the HiCT release key (" + offer.keyId() + ")"
          : "Update information signature was not checked");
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
