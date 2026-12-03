package ru.itmo.ctlab.hict.hict_server.launcher.install;

import ru.itmo.ctlab.hict.hict_server.launcher.ui.FormBuilder;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.LauncherIcon;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.LauncherSizing;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.PathField;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.ScrollableWidthPanel;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.WrappedText;
import com.formdev.flatlaf.ui.FlatEmptyBorder;
import com.formdev.flatlaf.util.UIScale;
import ru.itmo.ctlab.hict.hict_server.launcher.update.KeyringVerifier;
import ru.itmo.ctlab.hict.hict_server.launcher.update.SignatureVerifier;

import java.awt.BorderLayout;
import java.awt.Color;
import java.awt.Component;
import java.awt.Desktop;
import java.awt.FlowLayout;
import java.awt.Window;
import java.awt.event.ActionEvent;
import java.awt.event.KeyEvent;
import java.awt.event.WindowAdapter;
import java.awt.event.WindowEvent;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Locale;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;
import javax.swing.AbstractAction;
import javax.swing.BorderFactory;
import javax.swing.ButtonGroup;
import javax.swing.JButton;
import javax.swing.JCheckBox;
import javax.swing.JComponent;
import javax.swing.JDialog;
import javax.swing.JFileChooser;
import javax.swing.JLabel;
import javax.swing.JMenuItem;
import javax.swing.JOptionPane;
import javax.swing.JPanel;
import javax.swing.JPopupMenu;
import javax.swing.JRadioButton;
import javax.swing.JTextArea;
import javax.swing.KeyStroke;
import javax.swing.SwingWorker;
import javax.swing.UIManager;
import javax.swing.WindowConstants;

public final class InstallationDialogs {
  private static final String MAPS_FOLDER = "Your maps and sessions folder";
  private static final DateTimeFormatter INSTALLED_DATE = DateTimeFormatter.ofPattern("d MMM").withZone(ZoneId.systemDefault());

  private final Window launcher;
  private final LauncherInstallation installation;
  private final InstallManager manager;
  private final Supplier<Path> currentData;
  private final Supplier<Path> portableDefault;
  private final Consumer<Path> chooseData;
  private final BooleanSupplier canChange;
  private final Runnable closeLauncher;
  private final JPanel footer = new JPanel(new BorderLayout(7, 0));
  private LauncherInstallation.Preferences preferences = new LauncherInstallation.Preferences(null, true);

  public InstallationDialogs(Window launcher, LauncherInstallation installation, Supplier<Path> currentData,
                             Supplier<Path> portableDefault, Consumer<Path> chooseData,
                             BooleanSupplier canChange, Runnable closeLauncher) {
    this.launcher = launcher;
    this.installation = installation;
    this.manager = installation.manager();
    this.currentData = currentData;
    this.portableDefault = portableDefault;
    this.chooseData = chooseData;
    this.canChange = canChange;
    this.closeLauncher = closeLauncher;
    try {
      preferences = installation.preferences();
    } catch (IOException ignored) {
      // The first-start choices remain available if the preferences file cannot be read.
    }
    buildFooter();
  }

  public JPanel footer() { return footer; }

  public void opened(boolean uninstallRequested) {
    try {
      installation.announceReady();
    } catch (IOException failure) {
      error(launcher, failure);
    }
    if (uninstallRequested) {
      work(launcher, manager::details, details -> uninstall(launcher, details, false));
      return;
    }
    work(launcher, () -> installation.shouldAsk(preferences), ask -> {
      if (ask && launcher.isDisplayable()) chooseInstallation(launcher, true);
    });
    if (installation.installed()) {
      work(launcher, () -> {
        manager.keepThreeVersions();
        return null;
      }, ignored -> {});
    }
  }

  public JComponent settingsPage(Window settings) {
    var content = new JPanel(new BorderLayout());
    refreshSettings(content, settings, "");
    return content;
  }

  private void buildFooter() {
    if (installation.installed() && manager.paths().platform() == InstallPaths.Platform.WINDOWS) {
      var badge = new JLabel(installation.systemWide() ? "Installed · everyone on this PC" : "Installed · just me");
      badge.setForeground(UIManager.getColor("Label.disabledForeground"));
      badge.putClientProperty("FlatLaf.style", "font: 85%");
      badge.setBorder(LauncherSizing.padding(0, .25, 0, .25));
      footer.add(badge, BorderLayout.CENTER);
      return;
    }
    var note = new JLabel("Portable ·");
    note.setForeground(UIManager.getColor("Label.disabledForeground"));
    note.putClientProperty("FlatLaf.style", "font: 85%");
    var popup = new JPopupMenu();
    var hide = new JMenuItem("Don’t show again");
    hide.addActionListener(event -> savePreferences(preferences.mode(), false, launcher));
    popup.add(hide);
    note.setComponentPopupMenu(popup);
    footer.setComponentPopupMenu(popup);
    footer.add(note, BorderLayout.CENTER);
    var install = new JButton("Install…");
    install.addActionListener(event -> chooseInstallation(launcher, false));
    install.setForeground(UIManager.getColor("HiCT.link"));
    install.setContentAreaFilled(false);
    install.setBorder(LauncherSizing.padding(0, .25, 0, .25));
    footer.add(install, BorderLayout.EAST);
    updateFooter();
  }

  private void updateFooter() {
    footer.setVisible(installation.canInstall() && !installation.installed() && preferences.portableNote());
  }

  private void savePreferences(String mode, boolean showNote, Component parent) {
    var next = new LauncherInstallation.Preferences(mode, showNote);
    try {
      installation.save(next);
      preferences = next;
      updateFooter();
    } catch (IOException failure) {
      error(parent, failure);
    }
  }

  private void chooseInstallation(Window owner, boolean first) {
    if (!checkStopped(owner)) return;
    boolean windows = manager.paths().platform() == InstallPaths.Platform.WINDOWS;
    if (windows && !first) {
      chooseWindowsInstallation(owner, null);
      return;
    }
    var dialog = dialog(owner, "Welcome to HiCT");
    var form = new FormBuilder(LauncherSizing.em(.5));
    form.add(heading("How do you want to use HiCT on this computer?"));
    var install = new JRadioButton("Install for this user", true);
    install.putClientProperty("FlatLaf.style", "font: bold");
    var portable = new JRadioButton("Use portable");
    portable.putClientProperty("FlatLaf.style", "font: bold");
    var modes = new ButtonGroup();
    modes.add(install);
    modes.add(portable);

    var installOptions = new FormBuilder(1);
    var recommendation = new JLabel("Recommended");
    recommendation.setForeground(UIManager.getColor("HiCT.success"));
    recommendation.putClientProperty("FlatLaf.style", "font: bold");
    var installHeading = new JPanel(new FlowLayout(FlowLayout.LEFT, 6, 0));
    installHeading.add(install);
    installHeading.add(recommendation);
    installOptions.add(installHeading);
    installOptions.add(text("Adds HiCT to the " + (manager.paths().platform() == InstallPaths.Platform.WINDOWS
      ? "Start menu" : "application menu") + ". No administrator password. Updates install automatically.", true));
    var menu = new JCheckBox(menuLabel(false), true);
    var dock = new JCheckBox("Keep HiCT in the Dock", true);
    boolean mac = manager.paths().platform() == InstallPaths.Platform.MAC;
    var desktop = new JCheckBox(desktopLabel(), !mac);
    var area = LauncherSizing.workArea(owner);
    int shortcutWidth = menu.getPreferredSize().width + desktop.getPreferredSize().width + UIScale.scale(38);
    if (!mac && area.height * .9 < UIScale.scale(330)
        && shortcutWidth < Math.min(area.width * .9, UIScale.scale(560))) {
      var shortcuts = new JPanel(new FlowLayout(FlowLayout.LEADING, UIScale.scale(4), 0));
      shortcuts.add(menu);
      shortcuts.add(desktop);
      installOptions.add(shortcuts);
    } else {
      installOptions.add(menu);
      if (mac) installOptions.add(dock);
      installOptions.add(desktop);
    }
    var installCard = option(installOptions.panel());
    form.add(installCard);

    var portableOption = new FormBuilder(1);
    portableOption.add(portable);
    portableOption.add(text("Runs from this folder. Nothing is added to the system.", true));
    var portableCard = option(portableOption.panel());
    form.add(portableCard);

    Path[] selected = {installation.defaultData(currentData.get(), portableDefault.get(), true)};
    boolean[] selectedByUser = {false};
    var selectedRow = new JPanel(new BorderLayout(6, 0));
    var path = new PathField(MAPS_FOLDER, null);
    selectedRow.add(path, BorderLayout.CENTER);
    selectedRow.add(button("Change…", () -> {
      Path chosen = chooseFolder(dialog, MAPS_FOLDER, selected[0]);
      if (chosen != null) {
        selected[0] = chosen;
        selectedByUser[0] = true;
        path.setPath(chosen.toString());
      }
    }), BorderLayout.EAST);
    form.add(MAPS_FOLDER, selectedRow, "");
    path.setPath(selected[0].toString());

    var primary = primary("Install and start", () -> {
      dialog.dispose();
      if (portable.isSelected()) {
        chooseData.accept(selected[0]);
        savePreferences("portable", preferences.portableNote(), launcher);
      } else {
        if (windows) chooseWindowsInstallation(owner, selectedByUser[0] ? selected[0] : null);
        else install(owner, new InstallManager.Options(selected[0], mac && dock.isSelected(),
          desktop.isSelected(), menu.isSelected(), false));
      }
    });
    Runnable change = () -> {
      boolean installing = install.isSelected();
      markChoice(installCard, installing);
      markChoice(portableCard, !installing);
      menu.setVisible(installing);
      dock.setVisible(installing);
      desktop.setVisible(installing);
      primary.setText(installing ? "Install and start" : "Start portable");
      if (!selectedByUser[0]) {
        selected[0] = installation.defaultData(currentData.get(), portableDefault.get(), installing);
        path.setPath(selected[0].toString());
      }
      if (dialog.isShowing()) LauncherSizing.fitEm(dialog, owner, 36, LauncherSizing.currentSize(), false);
    };
    install.addActionListener(event -> change.run());
    portable.addActionListener(event -> change.run());
    change.run();
    closeOnEscape(dialog, () -> {
      if (first) chooseData.accept(installation.defaultData(currentData.get(), portableDefault.get(), false));
      dialog.dispose();
    });
    show(dialog, 468, form.panel(), footerNote(text("You can change this later in Settings → Installation.", true), primary), primary);
  }

  private void chooseWindowsInstallation(Window owner, Path chosenData) {
    var dialog = dialog(owner, "Install HiCT");
    var form = new FormBuilder(LauncherSizing.em(.5));
    form.add(heading("Install for"));
    var justMe = new JRadioButton("Just me", true);
    var everyone = new JRadioButton("Everyone on this PC");
    var scopes = new ButtonGroup();
    scopes.add(justMe);
    scopes.add(everyone);
    var personal = new FormBuilder(LauncherSizing.em(.1));
    personal.add(justMe);
    personal.add(text("Recommended, no administrator needed", true));
    personal.add(programLocation(manager.paths().root()));
    var personalCard = option(personal.panel());
    form.add(personalCard);
    var all = new FormBuilder(LauncherSizing.em(.1));
    all.add(everyone);
    Path shared = WindowsInstallFolders.programRoot(installation.payload());
    boolean canElevate = shared != null && installation.portableWindowsInstaller() != null;
    everyone.setEnabled(canElevate);
    all.add(text(canElevate ? "Asks for administrator rights"
      : "Open the downloaded HiCT executable to install for everyone.", true));
    if (shared != null) {
      all.add(programLocation(shared));
      all.add(text("Each person keeps their own data folder and settings.", true));
    }
    var sharedCard = option(all.panel());
    form.add(sharedCard);
    Runnable mark = () -> {
      markChoice(personalCard, justMe.isSelected());
      markChoice(sharedCard, everyone.isSelected());
    };
    justMe.addActionListener(event -> mark.run());
    everyone.addActionListener(event -> mark.run());
    mark.run();

    String dataLabel = "Your data folder";
    form.add(heading(dataLabel));
    form.add(text("Maps, sessions and results go here. Large maps can be tens of GB.", true));
    var fallback = installation.windowsDataDefault();
    Path[] selected = {chosenData == null ? installation.defaultData(currentData.get(), portableDefault.get(), true) : chosenData};
    var path = new PathField(dataLabel, null);
    var storage = text("", true);
    var explanation = text("", true);
    explanation.setForeground(UIManager.getColor("HiCT.warning"));
    Runnable refresh = () -> {
      path.setPath(selected[0].toString());
      boolean synced = WindowsInstallFolders.synced(installation.payload(), selected[0]);
      storage.setForeground(UIManager.getColor(synced ? "HiCT.warning" : "HiCT.success"));
      storage.setText(synced
        ? "This folder is synced by OneDrive. Maps of several GB will upload to the cloud and can fill your OneDrive space."
        : availableStorage(selected[0]));
      boolean redirected = selected[0].equals(fallback.path()) && fallback.redirectedDocuments();
      explanation.setText("Your Documents folder is synced by OneDrive, so HiCT keeps maps here instead. Large maps would otherwise upload to the cloud.");
      explanation.setVisible(redirected && !synced);
      if (dialog.isShowing()) LauncherSizing.fitEm(dialog, owner, 36, LauncherSizing.currentSize(), false);
    };
    var folders = new JPanel(new BorderLayout(LauncherSizing.em(.4), 0));
    folders.add(path, BorderLayout.CENTER);
    folders.add(button("Change…", () -> {
      Path value = chooseFolder(dialog, dataLabel, selected[0]);
      if (value != null) {
        selected[0] = value;
        refresh.run();
      }
    }), BorderLayout.EAST);
    form.add(folders);
    form.add(storage);
    form.add(explanation);
    refresh.run();
    form.add(heading("Shortcuts"));
    var desktop = new JCheckBox("Desktop", true);
    var menu = new JCheckBox("Start menu", true);
    var group = new JPanel(new FlowLayout(FlowLayout.LEADING, LauncherSizing.em(.6), 0));
    group.add(desktop);
    group.add(menu);
    form.add(group);
    var primary = primary("Install", () -> {
      dialog.dispose();
      install(owner, new InstallManager.Options(selected[0], false, desktop.isSelected(), menu.isSelected(), false),
        everyone.isSelected());
    });
    closeOnEscape(dialog, dialog::dispose);
    show(dialog, 530, form.panel(), buttons(button("Cancel", dialog::dispose), primary), primary);
  }

  private static JTextArea programLocation(Path location) {
    var line = text("Program: " + location, true);
    line.setWrapStyleWord(false);
    return line;
  }

  private static String availableStorage(Path selected) {
    Path existing = WindowsInstallFolders.existingParent(selected);
    if (existing != null) {
      try {
        long free = Files.getFileStore(existing).getUsableSpace();
        var root = existing.getRoot().toString();
        return String.format(Locale.ROOT, "Not synced by OneDrive · %,d GB free on %s",
          free / 1_000_000_000L, root.length() > 1 ? root.replaceFirst("[/\\\\]$", "") : root);
      } catch (IOException unavailable) {
        // The folder remains selectable when storage reporting is unavailable.
      }
    }
    return "Not synced by OneDrive";
  }

  private void install(Window owner, InstallManager.Options settings) {
    install(owner, settings, false);
  }

  private void install(Window owner, InstallManager.Options settings, boolean everyone) {
    var dialog = dialog(owner, "HiCT");
    var form = new FormBuilder();
    var title = logoHeading("Installing HiCT…");
    form.add(title);
    var log = new JTextArea(7, 32);
    log.setLineWrap(true);
    log.setWrapStyleWord(true);
    log.setEditable(false);
    log.setFocusable(false);
    log.setOpaque(false);
    form.add(ScrollableWidthPanel.scroll(log));
    var next = text("", true);
    form.add(next);
    var start = primary("Start HiCT", () -> {});
    start.setEnabled(false);
    var open = button(manager.paths().platform() == InstallPaths.Platform.MAC ? "Show in Finder" : "Show in folder",
      () -> openFolder(dialog, everyone ? WindowsInstallFolders.programRoot(installation.payload()) : manager.paths().root()));
    open.setEnabled(false);
    var footerActions = actions(open, start);

    new SwingWorker<InstallManager.Status, InstallManager.StepResult>() {
      @Override protected InstallManager.Status doInBackground() throws IOException {
        return everyone ? installation.installForEveryone(settings) : manager.install(installation.payload(), settings, this::publish);
      }

      @Override protected void process(java.util.List<InstallManager.StepResult> results) {
        results.forEach(result -> log.append((result.state() == InstallManager.State.OK ? "✓  " : "—  ")
          + result.message() + "\n"));
      }

      @Override protected void done() {
        try {
          InstallManager.Status status = get();
          savePreferences("installed", preferences.portableNote(), dialog);
          title.setText("HiCT is installed");
          log.setCaretPosition(0);
          log.append(updateSummary() + "\n");
          next.setText("Next time, start HiCT from " + launchLocation() + ". You can delete the downloaded file.");
          start.addActionListener(event -> restart(dialog, status, next));
          start.setEnabled(true);
          open.setEnabled(true);
          closeOnEscape(dialog, dialog::dispose);
          LauncherSizing.fit(dialog, owner, 520, LauncherSizing.currentSize(), true);
        } catch (InterruptedException failure) {
          Thread.currentThread().interrupt();
          failedInstall(dialog, title, start, next, failure, settings);
        } catch (ExecutionException failure) {
          failedInstall(dialog, title, start, next, failure.getCause(), settings);
        }
      }
    }.execute();
    show(dialog, 520, form.panel(), footerActions, start);
  }

  private void failedInstall(JDialog dialog, JLabel title, JButton action, JTextArea next, Throwable problem,
                             InstallManager.Options settings) {
    title.setText("Couldn’t install HiCT");
    next.setText(message(problem));
    action.setEnabled(true);
    if (problem instanceof InstallManager.Failure known && known.exitCode() == 8
      && message(problem).startsWith("Confirm ")) {
      action.setText("Continue");
      action.addActionListener(event -> {
        Window owner = dialog.getOwner();
        dialog.dispose();
        install(owner, new InstallManager.Options(settings.dataDirectory(), settings.dock(), settings.desktop(),
          settings.menu(), true));
      });
    } else {
      action.setText("Close");
      action.addActionListener(event -> dialog.dispose());
    }
    closeOnEscape(dialog, dialog::dispose);
  }

  private void restart(JDialog progress, InstallManager.Status status, JTextArea next) {
    progress.getRootPane().getDefaultButton().setEnabled(false);
    work(progress, () -> installation.startInstalled(status), ready -> {
      if (ready) {
        progress.dispose();
        closeLauncher.run();
      } else {
        next.setText("Start HiCT from " + launchLocation() + ".");
        progress.getRootPane().getDefaultButton().setEnabled(true);
      }
    }, failure -> {
      next.setText("Start HiCT from " + launchLocation() + ". " + message(failure));
      progress.getRootPane().getDefaultButton().setEnabled(true);
    });
  }

  private void refreshSettings(JPanel content, Window settingsWindow, String notice) {
    content.removeAll();
    if (!installation.installed()) {
      var form = new FormBuilder();
      form.add(text("HiCT is not installed. It runs from " + installation.payload() + ".", true));
      var install = primary(manager.paths().platform() == InstallPaths.Platform.WINDOWS ? "Install…" : "Install for this user…",
        () -> chooseInstallation(settingsWindow, false));
      install.setEnabled(installation.canInstall());
      form.add(install);
      var show = new JCheckBox("Show the portable note in the main window", preferences.portableNote());
      show.addActionListener(event -> savePreferences(preferences.mode(), show.isSelected(), settingsWindow));
      form.add(show);
      content.add(form.panel(), BorderLayout.CENTER);
    } else {
      content.add(new JLabel("Reading the installed versions…"), BorderLayout.NORTH);
      work(settingsWindow, manager::details, details -> {
        content.removeAll();
        content.add(installedPage(content, settingsWindow, details, notice), BorderLayout.CENTER);
        content.revalidate();
        content.repaint();
      });
    }
    content.revalidate();
    content.repaint();
  }

  private JComponent installedPage(JPanel content, Window owner, InstallManager.Details details, String notice) {
    var form = new FormBuilder();
    InstallManager.Status status = details.status();
    if (status.current() == null) {
      form.add(text("HiCT is not installed.", true));
      return form.panel();
    }
    form.add(heading(installation.systemWide() ? "Installed for everyone on this PC" : "Installed for this user"));
    form.add(actions(text("in " + status.root(), true),
      button("Open folder", () -> openFolder(owner, status.root()))));
    form.add(heading("Versions"));
    for (var version : details.versions()) {
      boolean current = version.version().equals(status.current());
      var info = new FormBuilder();
      info.add(new JLabel(version.version() + (current ? "  ·  in use" : "")));
      String date = version.installedAt() == null ? "" : " · installed " + INSTALLED_DATE.format(version.installedAt());
      info.add(text(channel(version.version()) + date, true));
      var row = new JPanel(new BorderLayout(4, 0));
      row.add(info.panel(), BorderLayout.CENTER);
      if (!current) {
        row.add(buttons(button("Use this version", () -> useVersion(owner, version.version())),
          button("Remove", () -> removeVersion(content, owner, version.version()))), BorderLayout.SOUTH);
      }
      form.add(option(row));
    }
    form.add(text("HiCT keeps up to 3 versions plus any you choose to keep. To add any release, download its file and choose “Install” when it starts, or use the Terminal installer with --version.", true));
    form.add(heading("Shortcuts"));
    form.add(shortcut(content, owner, details, InstallManager.Shortcut.MENU, menuLabel(true)));
    if (manager.paths().platform() == InstallPaths.Platform.MAC) {
      form.add(shortcut(content, owner, details, InstallManager.Shortcut.DOCK, "Dock"));
    }
    form.add(shortcut(content, owner, details, InstallManager.Shortcut.DESKTOP, "Desktop"));
    if (!notice.isBlank()) form.add(text(notice, true));
    form.add(buttons(button("Switch to portable…", () -> uninstall(owner, details, true)),
      destructive("Uninstall…", () -> uninstall(owner, details, false))));
    return form.panel();
  }

  private JCheckBox shortcut(JPanel content, Window owner, InstallManager.Details details, InstallManager.Shortcut kind, String label) {
    var option = new JCheckBox(label, details.shortcuts().contains(kind));
    option.addActionListener(event -> {
      option.setEnabled(false);
      work(owner, () -> {
        var result = new StringBuilder();
        installation.setShortcut(kind, option.isSelected(), step -> {
          if (step.state() != InstallManager.State.OK) result.append("— ").append(step.message()).append('\n');
        });
        return result.toString().strip();
      }, notice -> refreshSettings(content, owner, notice), failure -> {
        option.setSelected(details.shortcuts().contains(kind));
        option.setEnabled(true);
        error(owner, failure);
      });
    });
    return option;
  }

  private void useVersion(Window owner, String version) {
    if (!checkStopped(owner)) return;
    work(owner, () -> {
      InstallManager.Status status = installation.useVersion(version);
      try {
        if (installation.startInstalled(status)) return true;
      } catch (IOException failure) {
        if (status.previous() != null) installation.useVersion(status.previous());
        throw failure;
      }
      if (status.previous() != null) installation.useVersion(status.previous());
      return false;
    }, ready -> {
      if (ready) closeLauncher.run();
      else error(owner, new IOException("Couldn’t start HiCT " + version + ". The previous version is still in use."));
    });
  }

  private void removeVersion(JPanel content, Window owner, String version) {
    if (JOptionPane.showConfirmDialog(owner, "Remove HiCT " + version + " from this computer?", "Remove HiCT " + version,
      JOptionPane.OK_CANCEL_OPTION, JOptionPane.WARNING_MESSAGE) != JOptionPane.OK_OPTION) return;
    work(owner, () -> installation.removeVersion(version), result -> refreshSettings(content, owner, ""));
  }

  private void uninstall(Window owner, InstallManager.Details details, boolean portable) {
    if (!checkStopped(owner)) return;
    InstallManager.Status status = details.status();
    if (status.current() == null) {
      error(owner, new IOException("HiCT is not installed for this user."));
      return;
    }
    String name = portable ? "Switch HiCT to portable?" : installation.systemWide()
      ? "Uninstall HiCT for everyone on this PC?" : "Uninstall HiCT for this user?";
    var dialog = dialog(owner, name);
    var form = new FormBuilder();
    form.add(heading(name));
    form.add(heading("Removed"));
    form.add(text("×  HiCT " + String.join(" and ", status.versions()) + " in " + status.root(), true));
    form.add(text("×  " + shortcutRemovalLabel(), true));
    form.add(heading("Kept"));
    Path data = status.dataDirectory() == null ? currentData.get() : status.dataDirectory();
    form.add(text("✓  Your maps and sessions folder " + data + " — HiCT never deletes it", false));
    var keep = new JCheckBox("Keep a portable copy of " + status.current(), true);
    keep.setEnabled(!portable);
    Path[] destination = {manager.paths().home().resolve("HiCT-" + status.current() + "-portable")};
    var path = new PathField("Portable copy folder", null);
    path.setPath(destination[0].toString());
    var destinationRow = actions(path, button("Change…", () -> {
      var chooser = new JFileChooser(destination[0].getParent().toFile());
      chooser.setDialogTitle("Keep a portable copy");
      chooser.setFileSelectionMode(JFileChooser.DIRECTORIES_ONLY);
      chooser.setSelectedFile(destination[0].toFile());
      if (chooser.showSaveDialog(dialog) == JFileChooser.APPROVE_OPTION) {
        destination[0] = chooser.getSelectedFile().toPath();
        path.setPath(destination[0].toString());
      }
    }));
    form.add(keep);
    form.add(destinationRow);
    keep.addActionListener(event -> destinationRow.setVisible(keep.isSelected()));
    form.add(text("You can start it from there with “HiCT Launcher”. Needs "
      + String.format(Locale.ROOT, "%.1f GB.", details.currentBytes() / 1_000_000_000.0), true));
    var removeSettings = new JCheckBox("Also remove Launcher settings", false);
    form.add(removeSettings);
    var cancel = button("Cancel", dialog::dispose);
    var action = destructive(portable ? "Switch to portable" : "Uninstall", () -> {});
    action.addActionListener(event -> {
      action.setEnabled(false);
      cancel.setEnabled(false);
      Path copy = keep.isSelected() ? destination[0] : null;
      boolean clean = removeSettings.isSelected();
      work(dialog, () -> {
        installation.uninstall(copy, clean);
        if (portable) {
          installation.save(new LauncherInstallation.Preferences("portable", preferences.portableNote()));
          installation.startPortable(copy, data);
        }
        return null;
      }, ignored -> {
        dialog.dispose();
        closeLauncher.run();
      }, failure -> {
        error(dialog, failure);
        action.setEnabled(true);
        cancel.setEnabled(true);
      });
    });
    closeOnEscape(dialog, () -> { if (cancel.isEnabled()) dialog.dispose(); });
    show(dialog, 500, form.panel(), buttons(cancel, action), action);
  }

  private static String updateSummary() {
    try {
      String id = KeyringVerifier.testOrEmbedded().keys().stream()
        .filter(key -> key.role().equals("release")).findFirst()
        .map(key -> SignatureVerifier.fingerprint(key.spki())).orElse(null);
      return id == null ? "—  Updates are not set up for this build"
        : "✓  Updates: on (Stable) · release key " + id.substring(0, 9) + " … " + id.substring(id.length() - 4);
    } catch (Exception failure) {
      return "—  Updates are not set up for this build";
    }
  }

  private boolean checkStopped(Component parent) {
    if (canChange.getAsBoolean()) return true;
    error(parent, new IOException("Stop HiCT before changing the installation."));
    return false;
  }

  private String menuLabel(boolean shortLabel) {
    return switch (manager.paths().platform()) {
      case MAC -> shortLabel ? "Applications" : "Add HiCT to Applications (~/Applications)";
      case LINUX -> shortLabel ? "Applications menu" : "Add HiCT to the applications menu";
      case WINDOWS -> shortLabel ? "Start menu" : "Add HiCT to the Start menu";
    };
  }

  private String desktopLabel() {
    return manager.paths().platform() == InstallPaths.Platform.WINDOWS
      ? "Put a shortcut on the Desktop" : "Put an icon on the Desktop";
  }

  private String launchLocation() {
    return switch (manager.paths().platform()) {
      case MAC -> "Applications";
      case LINUX -> "the applications menu";
      case WINDOWS -> "the Start menu";
    };
  }

  private String shortcutRemovalLabel() {
    return switch (manager.paths().platform()) {
      case MAC -> "HiCT in Applications and in the Dock";
      case LINUX -> "HiCT in the applications menu and on the Desktop";
      case WINDOWS -> "HiCT in the Start menu, on the Desktop and in Settings → Apps";
    };
  }

  private static String channel(String version) {
    return version.contains("-ci") || version.matches("3\\.0\\..*") ? "Development" : "Stable";
  }

  private static Path chooseFolder(Component owner, String title, Path start) {
    var chooser = new JFileChooser(start.toFile());
    chooser.setDialogTitle(title);
    chooser.setFileSelectionMode(JFileChooser.DIRECTORIES_ONLY);
    return chooser.showOpenDialog(owner) == JFileChooser.APPROVE_OPTION ? chooser.getSelectedFile().toPath() : null;
  }

  private static void openFolder(Component owner, Path path) {
    try {
      if (Files.isDirectory(path) && Desktop.isDesktopSupported()) Desktop.getDesktop().open(path.toFile());
    } catch (IOException | UnsupportedOperationException failure) {
      error(owner, failure);
    }
  }

  private static JDialog dialog(Window owner, String title) {
    var dialog = new JDialog(owner, title, JDialog.ModalityType.APPLICATION_MODAL);
    dialog.setDefaultCloseOperation(WindowConstants.DO_NOTHING_ON_CLOSE);
    return dialog;
  }

  private static void show(JDialog dialog, int width, JPanel form, JPanel footer, JButton primary) {
    var content = new JPanel(new BorderLayout(0, 8));
    content.setBorder(new FlatEmptyBorder(8, 12, 6, 12));
    content.add(form, BorderLayout.CENTER);
    content.add(footer, BorderLayout.SOUTH);
    dialog.setContentPane(content);
    dialog.getRootPane().setDefaultButton(primary);
    float ownerSize = LauncherSizing.currentSize();
    LauncherSizing.fit(dialog, dialog.getOwner(), width, ownerSize, true);
    dialog.setVisible(true);
    LauncherSizing.apply(ownerSize);
  }

  private static void closeOnEscape(JDialog dialog, Runnable close) {
    dialog.getRootPane().getInputMap(JComponent.WHEN_IN_FOCUSED_WINDOW).put(KeyStroke.getKeyStroke(KeyEvent.VK_ESCAPE, 0), "close");
    dialog.getRootPane().getActionMap().put("close", new AbstractAction() {
      @Override public void actionPerformed(ActionEvent event) { close.run(); }
    });
    for (var listener : dialog.getWindowListeners()) dialog.removeWindowListener(listener);
    dialog.addWindowListener(new WindowAdapter() {
      @Override public void windowClosing(WindowEvent event) { close.run(); }
    });
  }

  private static JPanel option(JComponent content) {
    var panel = new JPanel(new BorderLayout());
    markChoice(panel, false);
    panel.add(content);
    return panel;
  }

  private static void markChoice(JPanel panel, boolean selected) {
    var border = UIManager.getColor("Component.borderColor");
    if (selected) border = new Color(37, 99, 235);
    panel.setBorder(BorderFactory.createCompoundBorder(
      BorderFactory.createLineBorder(border == null ? new Color(208, 213, 221) : border, 1, true),
      new FlatEmptyBorder(2, 8, 1, 8)));
  }

  private static JPanel actions(JComponent left, JComponent right) {
    var panel = new JPanel(new BorderLayout(8, 0));
    panel.add(left, BorderLayout.CENTER);
    var actions = new JPanel(new FlowLayout(FlowLayout.RIGHT, 0, 0));
    actions.add(right);
    panel.add(actions, BorderLayout.EAST);
    return panel;
  }

  private static JPanel footerNote(JComponent note, JButton primary) {
    var footer = new JPanel(new BorderLayout());
    footer.add(note, BorderLayout.NORTH);
    footer.add(buttons(primary), BorderLayout.SOUTH);
    return footer;
  }

  private static JPanel buttons(JButton... buttons) {
    var row = new JPanel(new FlowLayout(FlowLayout.RIGHT, 6, 0));
    for (var button : buttons) row.add(button);
    return row;
  }

  private static JLabel heading(String label) {
    var heading = new JLabel(label);
    heading.putClientProperty("FlatLaf.style", "font: bold +2");
    return heading;
  }

  private static JLabel logoHeading(String label) {
    var heading = heading(label);
    heading.setIcon(new ru.itmo.ctlab.hict.hict_server.launcher.LauncherBrandIcon());
    return heading;
  }

  private static JTextArea text(String value, boolean muted) {
    var text = new WrappedText(value, null);
    text.setColumns(22);
    text.setFont(UIManager.getFont("Label.font"));
    text.setLineWrap(true);
    text.setWrapStyleWord(true);
    text.setEditable(false);
    text.setFocusable(false);
    text.setOpaque(false);
    if (muted && UIManager.getColor("Label.disabledForeground") != null) {
      text.setForeground(UIManager.getColor("Label.disabledForeground"));
    }
    return text;
  }

  private static JButton button(String label, Runnable action) {
    var button = LauncherSizing.button(label, null, 2.4);
    button.addActionListener(event -> action.run());
    return button;
  }

  private static JButton primary(String label, Runnable action) {
    return colored(label, new Color(37, 99, 235), action);
  }

  private static JButton destructive(String label, Runnable action) {
    return colored(label, new Color(165, 38, 32), action);
  }

  private static JButton colored(String label, Color color, Runnable action) {
    var button = button(label, action);
    button.setBackground(color);
    button.setForeground(Color.WHITE);
    button.putClientProperty("JButton.buttonType", "roundRect");
    return button;
  }

  private static void error(Component owner, Throwable failure) {
    JOptionPane.showMessageDialog(owner, message(failure), "HiCT", JOptionPane.ERROR_MESSAGE);
  }

  private static String message(Throwable error) {
    return error.getMessage() == null ? error.getClass().getSimpleName() : error.getMessage();
  }

  private static <T> void work(Component owner, Callable<T> action, Consumer<T> done) {
    work(owner, action, done, failure -> error(owner, failure));
  }

  private static <T> void work(Component owner, Callable<T> action, Consumer<T> done, Consumer<Throwable> failed) {
    new SwingWorker<T, Void>() {
      @Override protected T doInBackground() throws Exception { return action.call(); }
      @Override protected void done() {
        try {
          if (owner.isDisplayable()) done.accept(get());
        } catch (InterruptedException failure) {
          Thread.currentThread().interrupt();
          if (owner.isDisplayable()) failed.accept(failure);
        } catch (ExecutionException failure) {
          if (owner.isDisplayable()) failed.accept(failure.getCause());
        }
      }
    }.execute();
  }
}
