package ru.itmo.ctlab.hict.hict_server.launcher.settings;

import com.formdev.flatlaf.util.UIScale;
import ru.itmo.ctlab.hict.hict_server.launcher.settings.SettingDescriptor.Page;
import ru.itmo.ctlab.hict.hict_server.launcher.settings.SettingDescriptor.Kind;
import ru.itmo.ctlab.hict.hict_server.launcher.settings.PerformancePresets.Preset;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.FormBuilder;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.LauncherIcon;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.LauncherSizing;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.PathField;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.ScrollableWidthPanel;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.WrappedText;

import java.awt.BorderLayout;
import java.awt.CardLayout;
import java.awt.Color;
import java.awt.Component;
import java.awt.FlowLayout;
import java.awt.GridLayout;
import java.awt.Point;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.function.Consumer;
import java.util.function.Function;
import javax.swing.BorderFactory;
import javax.swing.ButtonGroup;
import javax.swing.DefaultListCellRenderer;
import javax.swing.JButton;
import javax.swing.JCheckBox;
import javax.swing.JComboBox;
import javax.swing.JComponent;
import javax.swing.JFileChooser;
import javax.swing.JLabel;
import javax.swing.JList;
import javax.swing.JPanel;
import javax.swing.JScrollPane;
import javax.swing.SwingUtilities;
import javax.swing.JTextArea;
import javax.swing.JTextField;
import javax.swing.JToggleButton;
import javax.swing.ListSelectionModel;
import javax.swing.SwingWorker;
import javax.swing.Timer;
import javax.swing.UIManager;
import javax.swing.event.DocumentEvent;
import javax.swing.event.DocumentListener;

public final class SettingsPanel extends JPanel {
  public record Choice(String value, String label) {
    @Override public String toString() { return label; }
  }

  public record Context(Map<String, String> defaults, Map<String, String> current, Map<String, String> environment,
                        Map<String, List<Choice>> options, ToolVersionProbe toolVersions,
                        Function<String, Path> bundledTool, Function<Integer, String> portCheck,
                        Map<String, Runnable> advancedActions, Consumer<Map<String, String>> save, Runnable cancel,
                        Consumer<String> previewSize) {}

  private final Context context;
  private final Map<String, String> draft;
  private final JTextField search = new JTextField(14);
  private final JList<Page> sidebar = new JList<>(Page.values());
  private final JComboBox<Page> category = new JComboBox<>(Page.values());
  private final JPanel navigation = new JPanel(new CardLayout());
  private final JPanel sidebarHost = new JPanel(new BorderLayout());
  private final JPanel body = new JPanel(new BorderLayout(8, 0));
  private final JButton save = new JButton("Save");
  private final JButton resetPage = new JButton("Restore defaults");
  private final JLabel scaleNotice = new JLabel("Extra large doesn't fit this screen");
  private final JPanel pageHost = new JPanel(new BorderLayout());
  private final JPanel footer = new JPanel(new CardLayout());
  private final Map<Page, JComponent> extraPages = new EnumMap<>(Page.class);
  private Page page = Page.GENERAL;
  private boolean selectingPage;
  private Boolean compactNavigation;
  private boolean customLimits;
  private boolean workerPools;
  private Preset preset;
  private SegmentedChoices<Preset> presetPicker;
  private final PerformancePresets hardware = PerformancePresets.system();

  public SettingsPanel(Context context) {
    super(new BorderLayout(0, 8));
    this.context = context;
    this.draft = new LinkedHashMap<>(context.current());
    this.preset = detectPreset();
    setBorder(BorderFactory.createEmptyBorder(12, 12, 12, 12));

    search.putClientProperty("JTextField.placeholderText", "Search settings");
    search.getAccessibleContext().setAccessibleName("Search settings");
    observe(search, ignored -> render());

    sidebar.getAccessibleContext().setAccessibleName("Settings categories");
    category.getAccessibleContext().setAccessibleName("Settings category");
    sidebar.setSelectionMode(ListSelectionModel.SINGLE_SELECTION);
    sidebar.setSelectedValue(page, true);
    category.setSelectedItem(page);
    var renderer = new DefaultListCellRenderer() {
      @Override public Component getListCellRendererComponent(JList<?> list, Object value, int index,
                                                               boolean selected, boolean focus) {
        var label = (JLabel) super.getListCellRendererComponent(list, value, index, selected, focus);
        if (value instanceof Page candidate) {
          label.setIcon(switch (candidate) {
            case GENERAL -> LauncherIcon.SETTINGS;
            case FOLDERS -> LauncherIcon.OPEN_FOLDER;
            case NETWORK -> LauncherIcon.NETWORK;
            case PERFORMANCE -> LauncherIcon.PERFORMANCE;
            case TOOLS -> LauncherIcon.TOOLS;
            case UPDATES -> LauncherIcon.UPDATES;
            case INSTALLATION -> LauncherIcon.INSTALLATION;
            case ADVANCED -> LauncherIcon.ADVANCED;
          });
          if (hasOverrides(candidate)) {
            label.setText(candidate + "  •");
            if (!selected) label.setForeground(UIManager.getColor("HiCT.link"));
          }
        }
        return label;
      }
    };
    sidebar.setCellRenderer(renderer);
    category.setRenderer(renderer);
    sidebar.addListSelectionListener(event -> {
      if (!event.getValueIsAdjusting() && !selectingPage) changePage(sidebar.getSelectedValue());
    });
    category.addActionListener(event -> {
      if (!selectingPage) changePage((Page) category.getSelectedItem());
    });
    var narrow = new JPanel(new BorderLayout(6, 0));
    narrow.add(category, BorderLayout.WEST);
    navigation.add(narrow, "compact");
    sidebarHost.add(sidebar, BorderLayout.CENTER);
    body.add(sidebarHost, BorderLayout.WEST);
    body.add(pageHost, BorderLayout.CENTER);
    add(navigation, BorderLayout.NORTH);
    add(body, BorderLayout.CENTER);
    footer.add(createActions(), "settings");
    var closeRow = new JPanel(new FlowLayout(FlowLayout.RIGHT, 0, 0));
    var closeDetails = new JButton("Close");
    closeDetails.addActionListener(event -> context.cancel().run());
    closeRow.add(closeDetails);
    footer.add(closeRow, "close");
    add(footer, BorderLayout.SOUTH);
    sizeNavigation();
    render();
  }

  @Override public void doLayout() {
    sizeNavigation();
    super.doLayout();
  }

  private void sizeNavigation() {
    sidebar.setFixedCellHeight(LauncherSizing.em(2.4));
    sidebarHost.setPreferredSize(LauncherSizing.size(10, 1));
    boolean compact = getWidth() < LauncherSizing.em(40);
    if (compactNavigation != null && compactNavigation == compact) return;
    compactNavigation = compact;
    var narrow = (JPanel) navigation.getComponent(0);
    sidebarHost.setVisible(!compact);
    if (compact && search.getParent() != narrow) narrow.add(search, BorderLayout.CENTER);
    if (!compact && search.getParent() != sidebarHost) sidebarHost.add(search, BorderLayout.NORTH);
    navigation.setVisible(compact);
    revalidate();
  }

  public void setPageContent(Page page, JComponent content) {
    extraPages.put(page, content);
    if (this.page == page) render();
  }

  private JPanel createActions() {
    var footer = new JPanel(new BorderLayout(0, 5));
    var notice = new JPanel();
    notice.setLayout(new javax.swing.BoxLayout(notice, javax.swing.BoxLayout.Y_AXIS));
    notice.add(new JLabel("Changes apply the next time HiCT starts."));
    scaleNotice.setForeground(UIManager.getColor("Label.disabledForeground"));
    scaleNotice.setVisible(false);
    notice.add(scaleNotice);
    footer.add(notice, BorderLayout.NORTH);
    var actions = new JPanel(new BorderLayout(6, 0));
    resetPage.addActionListener(event -> restorePage());
    actions.add(resetPage, BorderLayout.WEST);
    var submit = new JPanel(new FlowLayout(FlowLayout.RIGHT, 6, 0));
    var cancel = new JButton("Cancel");
    cancel.addActionListener(event -> context.cancel().run());
    save.addActionListener(event -> save());
    submit.add(cancel);
    submit.add(save);
    actions.add(submit, BorderLayout.EAST);
    footer.add(actions, BorderLayout.SOUTH);
    return footer;
  }

  public JButton saveButton() { return save; }

  public void showScaleFallback(boolean show) {
    scaleNotice.setVisible(show);
    revalidate();
  }

  public boolean changed() { return !draft.equals(context.current()); }

  public void save() {
    if (save.isEnabled()) context.save().accept(Map.copyOf(draft));
  }

  private boolean locked(SettingDescriptor descriptor) {
    return context.environment().containsKey(descriptor.key());
  }

  private String effective(SettingDescriptor descriptor) {
    return context.environment().getOrDefault(descriptor.key(),
      draft.getOrDefault(descriptor.key(), descriptor.defaultValue()));
  }

  private String baseline(SettingDescriptor descriptor) {
    return context.defaults().getOrDefault(descriptor.key(), descriptor.defaultValue());
  }

  private boolean hasOverrides(Page candidate) {
    return SettingsCatalog.descriptors().stream().anyMatch(descriptor ->
      descriptor.page() == candidate && !effective(descriptor).equals(baseline(descriptor)));
  }

  public void changePage(Page selected) {
    if (selected == null) return;
    page = selected;
    selectingPage = true;
    try {
      sidebar.setSelectedValue(selected, true);
      category.setSelectedItem(selected);
    } finally {
      selectingPage = false;
    }
    var scroll = render();
    SwingUtilities.invokeLater(() -> {
      if (scroll.getParent() == pageHost) scroll.getViewport().setViewPosition(new Point());
    });
  }

  private void restorePage() {
    for (SettingDescriptor descriptor : SettingsCatalog.descriptors()) {
      if (descriptor.page() == page && !locked(descriptor)) {
        draft.put(descriptor.key(), baseline(descriptor));
      }
    }
    preset = detectPreset();
    render();
    if (page == Page.GENERAL && !context.environment().containsKey("launcherSize")) {
      context.previewSize().accept(draft.get("launcherSize"));
    }
  }

  private JScrollPane render() {
    String filter = search.getText().strip().toLowerCase(Locale.ROOT);
    var form = new FormBuilder();
    if (filter.isEmpty()) {
      addHeading(form, page.toString());
      JComponent extra = extraPages.get(page);
      if (extra != null && page != Page.UPDATES) form.add(extra);
      switch (page) {
        case PERFORMANCE -> {
          var choice = new SegmentedChoices<>(List.of(Preset.values()), preset, selected -> {
            preset = selected;
            hardware.values(preset).forEach((key, value) -> {
              if (!context.environment().containsKey(key)) draft.put(key, value);
            });
            render();
          });
          presetPicker = choice;
          form.add("How much of this computer HiCT may use", choice, hardware.summary(preset));
        }
        case ADVANCED -> form.add(wrapped("For troubleshooting. Wrong values can stop HiCT from starting."));
        default -> { }
      }
    }
    String group = "";
    var visible = SettingsCatalog.descriptors().stream()
      .filter(descriptor -> filter.isEmpty() ? descriptor.page() == page : matches(descriptor, filter));
    if (filter.isEmpty() && page == Page.PERFORMANCE) {
      visible = visible.sorted(java.util.Comparator.comparing(SettingDescriptor::advanced)
        .thenComparing(descriptor -> descriptor.group().equals("Server worker pools")));
    }
    for (SettingDescriptor descriptor : visible.toList()) {
      if (filter.isEmpty() && page == Page.PERFORMANCE && descriptor.advanced()) {
        if (!group.equals("limits")) {
          var toggle = new JCheckBox("Custom limits", customLimits || preset == Preset.CUSTOM);
          toggle.addActionListener(event -> {
            customLimits = toggle.isSelected();
            if (!customLimits && preset == Preset.CUSTOM) preset = detectPreset();
            render();
          });
          form.add(toggle);
          group = "limits";
        }
        if (!customLimits && preset != Preset.CUSTOM) continue;
        if (descriptor.group().equals("Server worker pools") && !workerPools) continue;
      }
      String label = descriptor.label();
      if (!filter.isEmpty()) {
        label = highlight(descriptor.page() + " · " + label, filter);
      } else if (!effective(descriptor).equals(baseline(descriptor))) {
        label = "<html>" + html(label) + " &nbsp;<font color='#2563eb'>●</font></html>";
      }
      addControl(form, descriptor, label);
    }
    if (filter.isEmpty() && page == Page.PERFORMANCE && (customLimits || preset == Preset.CUSTOM)) {
      var disclosure = new JCheckBox("Server worker pools", workerPools);
      disclosure.addActionListener(event -> { workerPools = disclosure.isSelected(); render(); });
      form.add(disclosure);
    }
    if (filter.isEmpty() && page == Page.ADVANCED) {
      context.advancedActions().forEach((label, action) -> {
        var button = new JButton(label);
        button.addActionListener(event -> action.run());
        form.add(button);
      });
    }
    if (filter.isEmpty() && page == Page.UPDATES && extraPages.containsKey(page)) form.add(extraPages.get(page));
    if (filter.isEmpty() && extraPages.get(page) == null &&
      (page == Page.UPDATES || page == Page.INSTALLATION)) {
      form.add(wrapped(page == Page.UPDATES ? "Updates are not set up for this build." : "HiCT runs in portable mode."));
    }
    if (!filter.isEmpty()) {
      for (Page candidate : extraPages.keySet()) {
        if (!candidate.toString().toLowerCase(Locale.ROOT).contains(filter)) continue;
        var shortcut = new JButton(candidate.toString());
        shortcut.addActionListener(event -> {
          search.setText("");
          changePage(candidate);
        });
        form.add(shortcut);
      }
    }
    var content = new ScrollableWidthPanel(new BorderLayout());
    content.add(form.panel(), BorderLayout.NORTH);
    var scroll = ScrollableWidthPanel.scroll(content);
    pageHost.removeAll();
    pageHost.add(scroll);
    pageHost.revalidate();
    pageHost.repaint();
    resetPage.setEnabled(filter.isEmpty());
    refreshSave();
    ((CardLayout) footer.getLayout()).show(footer, filter.isEmpty() && page == Page.INSTALLATION
      && extraPages.containsKey(page) && !changed() ? "close" : "settings");
    return scroll;
  }

  private static boolean matches(SettingDescriptor setting, String value) {
    String text = setting.key() + " " + setting.label() + " " + setting.page() + " " + setting.hint();
    return text.toLowerCase(Locale.ROOT).contains(value);
  }

  private static String highlight(String text, String query) {
    int index = text.toLowerCase(Locale.ROOT).indexOf(query);
    if (index < 0 || index + query.length() > text.length()) return text;
    return "<html>" + html(text.substring(0, index)) + "<b><u>"
      + html(text.substring(index, index + query.length())) + "</u></b>"
      + html(text.substring(index + query.length())) + "</html>";
  }

  private static String html(String text) {
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;");
  }

  private static void addHeading(FormBuilder form, String title) {
    var heading = new JLabel(title);
    heading.setFont(heading.getFont().deriveFont(java.awt.Font.BOLD, heading.getFont().getSize2D() * 1.2f));
    form.add(heading);
  }

  private void addControl(FormBuilder form, SettingDescriptor descriptor, String label) {
    var box = new JPanel(new BorderLayout(0, 3));
    var status = new WrappedText("", box::getWidth);
    status.setFont(UIManager.getFont("Label.font"));
    if (locked(descriptor)) {
      var display = new JTextField(effective(descriptor), 10);
      display.setEditable(false);
      display.setName(descriptor.key());
      box.add(display, BorderLayout.CENTER);
      form.add(label, box, "Set by the environment variable " + SettingsCatalog.environmentKey(descriptor.key()));
      return;
    }
    var control = control(descriptor, status);
    control.setName(descriptor.key());
    box.add(control, BorderLayout.CENTER);
    box.add(status, BorderLayout.SOUTH);
    status.setForeground(UIManager.getColor("HiCT.error"));
    String error = descriptor.error(effective(descriptor));
    if (error != null) status.setText(error);
    status.setVisible(status.getText() != null && !status.getText().isBlank());
    if (descriptor.page() == Page.GENERAL && !descriptor.hint().isBlank()) {
      control.setToolTipText(descriptor.hint());
      control.getAccessibleContext().setAccessibleDescription(descriptor.hint());
    }
    form.add(label, box, descriptor.page() == Page.GENERAL ? "" : descriptor.hint());
  }

  private JComponent control(SettingDescriptor descriptor, JTextArea status) {
    String value = effective(descriptor);
    if (descriptor.isPath()) return pathControl(descriptor, value, status);
    List<Choice> options = context.options().get(descriptor.key());
    if (descriptor.type() == Kind.THREADS) {
      options = new ArrayList<>();
      options.add(new Choice("", "Automatic"));
      options.add(new Choice(Integer.toString(hardware.processors()), "All (" + hardware.processors() + ")"));
      for (int i = 1; i < hardware.processors(); i++) options.add(new Choice(Integer.toString(i), Integer.toString(i)));
      if (SettingsCatalog.usesThreadSentinels(descriptor.key()) &&
        (value.equals("-1") || value.equals("0"))) {
        options.addFirst(new Choice(value, "Automatic"));
      }
    }
    if (descriptor.type() == Kind.BOOL) {
      var toggle = new JCheckBox();
      toggle.setSelected(List.of("true", "yes", "1").contains(value.toLowerCase(Locale.ROOT)));
      toggle.addActionListener(event -> edit(descriptor, Boolean.toString(toggle.isSelected()), status));
      return toggle;
    }
    if (descriptor.type() == Kind.HOST) return hostControl(descriptor, value, status);
    if (options != null) return choiceControl(descriptor, value, options, status);

    var field = new JTextField(value, 12);
    observe(field, text -> edit(descriptor, text, status));
    if (descriptor.type() == Kind.PORT) {
      var timer = new Timer(350, event -> checkPort(descriptor, field.getText().strip(), status));
      timer.setRepeats(false);
      observe(field, text -> timer.restart());
      timer.start();
    }
    return field;
  }

  private JComponent choiceControl(SettingDescriptor descriptor, String value, List<Choice> choices, JTextArea status) {
    if (descriptor.key().equals("theme") || descriptor.key().equals("logLevel")
        || descriptor.key().equals("launcherSize")) {
      var segments = new ArrayList<>(choices);
      if (value.equals("ERROR")) {
        segments.set(0, new Choice("ERROR", "Errors only"));
      }
      return new SegmentedChoices<>(segments, segments.stream()
        .filter(choice -> choice.value().equalsIgnoreCase(value)).findFirst().orElse(segments.getFirst()),
        selected -> edit(descriptor, selected.value(), status));
    }
    var options = new ArrayList<>(choices);
    if (options.stream().noneMatch(option -> option.value().equals(value))) options.add(new Choice(value, value));
    var picker = new JComboBox<>(options.toArray(Choice[]::new));
    picker.setSelectedItem(options.stream().filter(option -> option.value().equals(value)).findFirst().orElseThrow());
    picker.addActionListener(event -> edit(descriptor, ((Choice) picker.getSelectedItem()).value(), status));
    return picker;
  }

  private JComponent hostControl(SettingDescriptor descriptor, String value, JTextArea status) {
    var row = new JPanel(new BorderLayout(0, 5));
    var picker = new JComboBox<>(new String[]{"Only this computer", "Other computers on my network", "Custom address"});
    picker.setSelectedIndex(value.equals("127.0.0.1") ? 0 : value.equals("0.0.0.0") ? 1 : 2);
    var custom = new JTextField(picker.getSelectedIndex() == 2 ? value : "", 12);
    custom.setVisible(picker.getSelectedIndex() == 2);
    row.add(picker, BorderLayout.NORTH);
    row.add(custom, BorderLayout.CENTER);
    picker.addActionListener(event -> {
      boolean customHost = picker.getSelectedIndex() == 2;
      custom.setVisible(customHost);
      edit(descriptor, customHost ? custom.getText() : picker.getSelectedIndex() == 0 ? "127.0.0.1" : "0.0.0.0", status);
      row.revalidate();
    });
    observe(custom, text -> edit(descriptor, text, status));
    return row;
  }

  private JComponent pathControl(SettingDescriptor descriptor, String value, JTextArea status) {
    var row = new JPanel(new BorderLayout(6, 0));
    var pathField = new PathField(descriptor.label(), descriptor.page() == Page.TOOLS ? null
      : () -> browse(descriptor, status));
    pathField.setPath(value);
    row.add(pathField, BorderLayout.CENTER);
    if (descriptor.page() == Page.TOOLS) {
      var button = new JButton(value.isBlank() ? "Use another…" : "Use bundled");
      button.addActionListener(event -> {
        if (effective(descriptor).isBlank()) browse(descriptor, status);
        else {
          edit(descriptor, "", status);
          render();
        }
      });
      row.add(button, BorderLayout.EAST);
      if (value.isBlank()) {
        Path bundled = context.bundledTool().apply(descriptor.key());
        if (bundled != null) startToolProbe(descriptor, bundled, status, false);
        else {
          status.setText(descriptor.key().equals("HICT_COOLER_BIN")
            ? "Not needed (hictk handles .mcool)" : "Not bundled");
          status.setVisible(true);
        }
      }
    }
    return row;
  }

  private void browse(SettingDescriptor descriptor, JTextArea status) {
    var chooser = new JFileChooser();
    chooser.setFileSelectionMode(descriptor.type() == Kind.DIR ? JFileChooser.DIRECTORIES_ONLY : JFileChooser.FILES_ONLY);
    if (!effective(descriptor).isBlank()) {
      chooser.setSelectedFile(new java.io.File(effective(descriptor)));
    }
    if (chooser.showOpenDialog(this) != JFileChooser.APPROVE_OPTION) return;
    var selected = chooser.getSelectedFile().toPath().toAbsolutePath().normalize();
    if (descriptor.page() == Page.TOOLS) startToolProbe(descriptor, selected, status, true);
    else {
      edit(descriptor, selected.toString(), status);
      render();
    }
  }

  private void startToolProbe(SettingDescriptor descriptor, Path executable, JTextArea status, boolean useOnSuccess) {
    status.setText("Checking version…");
    status.setVisible(true);
    new SwingWorker<ToolVersionProbe.Result, Void>() {
      @Override protected ToolVersionProbe.Result doInBackground() {
        return context.toolVersions().version(executable, descriptor.key().equals("HICT_BLASTN_BIN") ? "-version" : "--version");
      }
      @Override protected void done() {
        try {
          var result = get();
          status.setText(result.usable() && !useOnSuccess ? "Bundled " + result.message() : result.message());
          status.setVisible(true);
          if (result.usable() && useOnSuccess) {
            edit(descriptor, executable.toString(), status);
            render();
          }
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
        } catch (ExecutionException failed) {
          status.setText("Could not read the tool version.");
        }
      }
    }.execute();
  }

  private void checkPort(SettingDescriptor descriptor, String text, JTextArea status) {
    if (descriptor.error(text) != null || text.isBlank()) return;
    new SwingWorker<String, Void>() {
      @Override protected String doInBackground() { return context.portCheck().apply(Integer.parseInt(text)); }
      @Override protected void done() {
        if (!text.equals(effective(descriptor).strip())) return;
        try {
          String message = get();
          status.setText(message);
          status.setVisible(message != null);
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
        } catch (ExecutionException ignored) {
          // Server start still performs the definitive port check.
        }
      }
    }.execute();
  }

  private void edit(SettingDescriptor descriptor, String value, JTextArea status) {
    draft.put(descriptor.key(), value);
    if (descriptor.page() == Page.PERFORMANCE && descriptor.advanced()) {
      preset = Preset.CUSTOM;
      if (presetPicker != null) presetPicker.select(preset);
    }
    var error = descriptor.error(value);
    status.setText(error);
    status.setVisible(error != null);
    refreshSave();
    if (error == null && descriptor.key().equals("launcherSize")) context.previewSize().accept(value);
  }

  private Preset detectPreset() {
    for (Preset candidate : List.of(Preset.AUTOMATIC, Preset.LIGHT, Preset.HEAVY)) {
      boolean match = hardware.values(candidate).entrySet().stream().allMatch(entry -> {
        String key = entry.getKey();
        String current = draft.getOrDefault(key, "");
        return context.environment().containsKey(key) || current.equals(entry.getValue())
          || (candidate == Preset.AUTOMATIC && current.equals(context.defaults().getOrDefault(key, "")));
      });
      if (match) return candidate;
    }
    return Preset.CUSTOM;
  }

  private void refreshSave() {
    save.setEnabled(changed() && SettingsCatalog.descriptors().stream().filter(descriptor -> !locked(descriptor))
      .allMatch(descriptor -> descriptor.error(effective(descriptor)) == null));
    sidebar.repaint();
    category.repaint();
  }

  private static final class SegmentedChoices<T> extends JPanel {
    private final Map<T, JToggleButton> buttons = new LinkedHashMap<>();

    private SegmentedChoices(List<T> choices, T selected, Consumer<T> changed) {
      super(new GridLayout(1, 0, 2, 0));
      var group = new ButtonGroup();
      for (T choice : choices) {
        var button = new JToggleButton(choice.toString()) {
          @Override public java.awt.Dimension getPreferredSize() {
            var preferred = super.getPreferredSize();
            preferred.height = Math.max(preferred.height, LauncherSizing.em(2.2));
            return preferred;
          }
        };
        buttons.put(choice, button);
        group.add(button);
        add(button);
        button.addActionListener(event -> changed.accept(choice));
      }
      select(selected);
    }

    private void select(T value) {
      var button = buttons.get(value);
      if (button != null) button.setSelected(true);
    }
  }

  private static void observe(JTextField field, Consumer<String> update) {
    field.getDocument().addDocumentListener(new DocumentListener() {
      @Override public void insertUpdate(DocumentEvent event) { update.accept(field.getText()); }
      @Override public void removeUpdate(DocumentEvent event) { update.accept(field.getText()); }
      @Override public void changedUpdate(DocumentEvent event) { update.accept(field.getText()); }
    });
  }

  private static JTextArea wrapped(String value) {
    var text = new JTextArea(value);
    text.setEditable(false);
    text.setFocusable(false);
    text.setOpaque(false);
    text.setLineWrap(true);
    text.setWrapStyleWord(true);
    return text;
  }
}
