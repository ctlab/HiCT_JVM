package ru.itmo.ctlab.hict.hict_server.launcher.settings;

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
import java.awt.Component;
import java.awt.Dimension;
import java.awt.FlowLayout;
import java.awt.Insets;
import java.awt.Point;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import javax.swing.BorderFactory;
import javax.swing.Box;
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
                        Consumer<String> previewSize, BooleanSupplier running, Consumer<Map<String, String>> restart) {
    public Context(Map<String, String> defaults, Map<String, String> current, Map<String, String> environment,
                   Map<String, List<Choice>> options, ToolVersionProbe toolVersions,
                   Function<String, Path> bundledTool, Function<Integer, String> portCheck,
                   Map<String, Runnable> advancedActions, Consumer<Map<String, String>> save, Runnable cancel,
                   Consumer<String> previewSize) {
      this(defaults, current, environment, options, toolVersions, bundledTool, portCheck, advancedActions, save, cancel,
        previewSize, () -> false, save);
    }
  }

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
  private final JPanel restartRow = new JPanel(new BorderLayout(8, 0));
  private final JPanel notices = new JPanel();
  private final JPanel footerActions = new JPanel(new BorderLayout(6, 0));
  private final JButton restart = new JButton("Restart now");
  private final JLabel scaleNotice = new JLabel("Extra large doesn't fit this screen");
  private final JPanel pageHost = new JPanel(new BorderLayout());
  private final JPanel footer = new JPanel(new CardLayout());
  private final Map<Page, JComponent> extraPages = new EnumMap<>(Page.class);
  private final Map<String, JComponent> changedIndicators = new LinkedHashMap<>();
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
    setBorder(LauncherSizing.padding(.6, .7, .6, .7));

    search.putClientProperty("JTextField.placeholderText", "Search settings");
    search.getAccessibleContext().setAccessibleName("Search settings");
    observe(search, ignored -> render());
    save.setBackground(UIManager.getColor("HiCT.primary"));
    save.setForeground(java.awt.Color.WHITE);

    sidebar.getAccessibleContext().setAccessibleName("Settings categories");
    sidebar.setBackground(UIManager.getColor("Panel.background"));
    sidebar.setSelectionBackground(UIManager.getColor("HiCT.notice"));
    sidebar.setSelectionForeground(UIManager.getColor("HiCT.link"));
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
          long count = changesOnPage(candidate);
          if (count > 0) label.setText(candidate + " · " + count + " changed");
          if (selected) label.setFont(label.getFont().deriveFont(java.awt.Font.BOLD));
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
    sidebarHost.setBorder(BorderFactory.createMatteBorder(0, 0, 0, 1, UIManager.getColor("HiCT.border")));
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
    boolean inline = getWidth() >= LauncherSizing.em(52);
    var target = inline ? footerActions : notices;
    if (restartRow.getParent() != target) {
      if (inline) footerActions.add(restartRow, BorderLayout.CENTER);
      else notices.add(restartRow, 0);
    }
    sizeNavigation();
    super.doLayout();
  }

  private void sizeNavigation() {
    sidebar.setFixedCellHeight(LauncherSizing.em(1.8));
    sidebarHost.setPreferredSize(new Dimension(sidebarWidth(), sidebarHeight()));
    boolean compact = compactNavigationAt(getWidth(), getHeight());
    if (compactNavigation != null && compactNavigation == compact) return;
    compactNavigation = compact;
    var narrow = (JPanel) navigation.getComponent(0);
    sidebarHost.setVisible(!compact);
    if (compact && search.getParent() != narrow) narrow.add(search, BorderLayout.CENTER);
    if (!compact && search.getParent() != sidebarHost) sidebarHost.add(search, BorderLayout.NORTH);
    navigation.setVisible(compact);
    revalidate();
  }

  private int sidebarHeight() {
    return LauncherSizing.em(1.8) * Page.values().length + search.getPreferredSize().height;
  }

  private int sidebarWidth() {
    int width = LauncherSizing.em(13);
    var renderer = sidebar.getCellRenderer();
    for (var candidate : Page.values()) {
      var cell = renderer.getListCellRendererComponent(sidebar, candidate, candidate.ordinal(), true, false);
      width = Math.max(width, cell.getPreferredSize().width + 2);
    }
    return width;
  }

  private boolean compactNavigationAt(int width, int height) {
    var insets = getInsets();
    return width > 0 && width < sidebarWidth() + LauncherSizing.em(25) ||
      height > 0 && height < sidebarHeight() + footer.getPreferredSize().height + insets.top + insets.bottom + 8;
  }

  public Dimension preferredWindowContents(int maxWidth, int maxHeight) {
    int width = Math.min(maxWidth, LauncherSizing.em(56.5));
    int innerWidth = width - getInsets().left - getInsets().right;
    int chromeHeight = getInsets().top + getInsets().bottom + footer.getPreferredSize().height + 8;
    boolean compact = compactNavigationAt(width, maxHeight);
    int pageWidth = Math.max(1, Math.min(LauncherSizing.em(38),
      innerWidth - (compact ? 0 : sidebarWidth() + 8) - LauncherSizing.em(2)));
    int pageHeight = 0;
    for (var candidate : Page.values()) {
      var pane = pageForm(candidate, "", true).panel();
      pane.setSize(pageWidth, 0);
      pane.doLayout();
      pane.setSize(pageWidth, pane.getPreferredSize().height);
      pane.doLayout();
      pageHeight = Math.max(pageHeight, pane.getPreferredSize().height);
    }
    int bodyHeight = Math.max(pageHeight + LauncherSizing.em(2), compact ? 0 : sidebarHeight());
    if (compact) chromeHeight += navigation.getPreferredSize().height + 8;
    return new Dimension(width, Math.min(maxHeight, bodyHeight + chromeHeight));
  }

  public void setPageContent(Page page, JComponent content) {
    extraPages.put(page, content);
    if (this.page == page) render();
  }

  private JPanel createActions() {
    var footer = new JPanel(new BorderLayout(0, 5));
    notices.setLayout(new javax.swing.BoxLayout(notices, javax.swing.BoxLayout.Y_AXIS));
    var restartNote = new WrappedText("Changes apply the next time HiCT starts",
      () -> restartRow.getWidth() - (restart.isVisible() ? restart.getPreferredSize().width + 8 : 0));
    restartNote.putClientProperty("FlatLaf.style", "font: 90%");
    restartNote.setForeground(UIManager.getColor("Label.disabledForeground"));
    restartRow.add(restartNote, BorderLayout.CENTER);
    restartRow.add(restart, BorderLayout.EAST);
    restart.addActionListener(event -> {
      if (save.isEnabled() && context.running().getAsBoolean()) context.restart().accept(Map.copyOf(draft));
    });
    restartRow.setVisible(false);
    notices.add(restartRow);
    scaleNotice.setForeground(UIManager.getColor("Label.disabledForeground"));
    scaleNotice.setVisible(false);
    notices.add(scaleNotice);
    footer.add(notices, BorderLayout.NORTH);
    resetPage.addActionListener(event -> restorePage());
    footerActions.add(resetPage, BorderLayout.WEST);
    var submit = new JPanel(new FlowLayout(FlowLayout.RIGHT, 6, 0));
    var cancel = new JButton("Cancel");
    cancel.addActionListener(event -> context.cancel().run());
    save.addActionListener(event -> save());
    submit.add(cancel);
    submit.add(save);
    footerActions.add(submit, BorderLayout.EAST);
    footer.add(footerActions, BorderLayout.SOUTH);
    footer.setBorder(BorderFactory.createCompoundBorder(
      BorderFactory.createMatteBorder(1, 0, 0, 0, UIManager.getColor("HiCT.border")),
      LauncherSizing.padding(.28, 0, 0, 0)));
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

  private boolean overridden(SettingDescriptor descriptor) {
    return !locked(descriptor) && !effective(descriptor).equals(baseline(descriptor));
  }

  private long changesOnPage(Page candidate) {
    return SettingsCatalog.descriptors().stream().filter(descriptor ->
      descriptor.page() == candidate && overridden(descriptor)).count();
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
    changedIndicators.clear();
    var form = pageForm(page, filter, false);
    var content = new ScrollableWidthPanel(new BorderLayout()) {
      @Override public Insets getInsets() {
        var padding = super.getInsets();
        padding.right += Math.max(0, getWidth() - padding.left - padding.right - LauncherSizing.em(38));
        return padding;
      }
    };
    content.setBorder(LauncherSizing.padding(.6, 1, .6, 1));
    content.setBackground(UIManager.getColor("HiCT.card"));
    content.add(form.panel(), BorderLayout.NORTH);
    var scroll = ScrollableWidthPanel.scroll(content);
    scroll.setBorder(BorderFactory.createEmptyBorder());
    scroll.getViewport().setBackground(UIManager.getColor("HiCT.card"));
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

  private FormBuilder pageForm(Page page, String filter, boolean measuring) {
    var form = new FormBuilder(LauncherSizing.em(page == Page.GENERAL ? .32 : .58));
    form.panel().setOpaque(false);
    if (filter.isEmpty()) {
      addHeading(form, page.toString());
      JComponent extra = extraPages.get(page);
      if (extra != null && page != Page.UPDATES) addExtra(form, extra, measuring);
      switch (page) {
        case PERFORMANCE -> {
          var choice = new SegmentedChoices<>(List.of(Preset.values()), preset, selected -> {
            preset = selected;
            hardware.values(preset).forEach((key, value) -> {
              if (!context.environment().containsKey(key)) draft.put(key, value);
            });
            render();
          });
          if (!measuring) presetPicker = choice;
          form.add("How much of this computer HiCT may use", choice, hardware.summary(preset));
        }
        case ADVANCED -> form.add(wrapped("For troubleshooting. Wrong values can stop HiCT from starting."));
        default -> { }
      }
    }
    String group = "";
    String priorHeading = "";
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
      } else if (!descriptor.group().equals(priorHeading)) {
        priorHeading = descriptor.group();
        addGroupHeading(form, switch (page) {
          case GENERAL -> "Appearance and startup";
          case NETWORK -> "Network access";
          default -> priorHeading;
        });
      }
      addControl(form, descriptor, label, measuring);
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
    if (filter.isEmpty() && page == Page.UPDATES && extraPages.containsKey(page))
      addExtra(form, extraPages.get(page), measuring);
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
    return form;
  }

  private static void addExtra(FormBuilder form, JComponent extra, boolean measuring) {
    if (measuring) {
      var size = extra.getPreferredSize();
      form.add(new Box.Filler(size, size, size));
    } else form.add(extra);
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
    heading.putClientProperty("FlatLaf.style", "font: bold 130%");
    form.add(heading);
  }

  private static void addGroupHeading(FormBuilder form, String title) {
    var heading = new JLabel(title);
    heading.putClientProperty("FlatLaf.style", "font: bold");
    heading.setBorder(BorderFactory.createCompoundBorder(
      BorderFactory.createMatteBorder(0, 0, 1, 0, UIManager.getColor("HiCT.border")),
      LauncherSizing.padding(.22, 0, .25, 0)));
    form.add(heading);
  }

  private void addControl(FormBuilder form, SettingDescriptor descriptor, String label, boolean measuring) {
    var box = new JPanel(new BorderLayout(0, 3));
    box.setOpaque(false);
    var status = new WrappedText("", box::getWidth);
    status.setFont(UIManager.getFont("Label.font"));
    if (locked(descriptor)) {
      var display = new JTextField(humanEffective(descriptor), 10);
      display.setEditable(false);
      display.setName(descriptor.key());
      display.putClientProperty("JTextField.leadingComponent", new JLabel(LauncherIcon.LOCK));
      box.add(display, BorderLayout.CENTER);
      form.add(label, box, "Set by " + SettingsCatalog.environmentKey(descriptor.key()) +
        ". Unset it to change this here.", null, .9f);
      return;
    }
    var control = control(descriptor, status, measuring);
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
    var indicator = changeIndicator(descriptor);
    if (!measuring) changedIndicators.put(descriptor.key(), indicator);
    if (descriptor.key().equals("openAfterStart") && control instanceof JCheckBox checkbox) {
      checkbox.setText(label);
      box.add(indicator, BorderLayout.EAST);
      form.add(box);
    } else form.add(label, box, descriptor.hint(), indicator, .9f);
  }

  private String humanEffective(SettingDescriptor descriptor) {
    String value = effective(descriptor);
    if (descriptor.type() == Kind.HOST) return switch (value) {
      case "127.0.0.1" -> "Only this computer (127.0.0.1)";
      case "0.0.0.0" -> "Other computers on my network (0.0.0.0)";
      default -> value;
    };
    var options = context.options().getOrDefault(descriptor.key(), List.of());
    return options.stream().filter(choice -> choice.value().equalsIgnoreCase(value)).findFirst()
      .map(Choice::label).orElse(value);
  }

  private JComponent changeIndicator(SettingDescriptor descriptor) {
    var group = new JPanel(new FlowLayout(FlowLayout.TRAILING, LauncherSizing.em(.34), 0));
    group.setOpaque(false);
    var badge = new JLabel("Changed");
    badge.setToolTipText("Changed from the default. Restore defaults resets it.");
    badge.putClientProperty("FlatLaf.style", "font: bold 72%");
    badge.setBorder(BorderFactory.createCompoundBorder(
      BorderFactory.createLineBorder(UIManager.getColor("HiCT.border"), 1, true),
      LauncherSizing.padding(.1, .4, .1, .4)));
    var reset = new JButton("Reset");
    reset.getAccessibleContext().setAccessibleName("Reset " + descriptor.label());
    reset.putClientProperty("FlatLaf.style", "font: 85%; foreground: $HiCT.link");
    reset.setBorder(LauncherSizing.padding(.12, .1, .12, .1));
    reset.setContentAreaFilled(false);
    reset.addActionListener(event -> {
      draft.put(descriptor.key(), baseline(descriptor));
      preset = detectPreset();
      var currentScroll = (JScrollPane) pageHost.getComponent(0);
      var position = currentScroll.getViewport().getViewPosition();
      var newScroll = render();
      SwingUtilities.invokeLater(() -> newScroll.getViewport().setViewPosition(position));
      if (descriptor.key().equals("launcherSize")) context.previewSize().accept(draft.get("launcherSize"));
    });
    group.add(badge);
    group.add(reset);
    group.setVisible(overridden(descriptor));
    return group;
  }

  private JComponent control(SettingDescriptor descriptor, JTextArea status, boolean measuring) {
    String value = effective(descriptor);
    if (descriptor.isPath()) return pathControl(descriptor, value, status, measuring);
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
    if (descriptor.type() == Kind.PORT && !measuring) {
      var timer = new Timer(350, event -> checkPort(descriptor, field.getText().strip(), status));
      timer.setRepeats(false);
      observe(field, text -> timer.restart());
      timer.start();
    }
    return field;
  }

  private JComponent choiceControl(SettingDescriptor descriptor, String value, List<Choice> choices, JTextArea status) {
    if (descriptor.key().equals("theme") || descriptor.key().equals("logLevel")
        || descriptor.key().equals("launcherSize") || descriptor.key().equals("browserMode")
        || descriptor.key().equals("HICT_TLS_TRUST") || descriptor.key().equals("HICT_AUTOSAVE_MINUTES")) {
      var segments = new ArrayList<>(choices);
      if (segments.isEmpty()) return new JLabel(value);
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
    row.setOpaque(false);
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

  private JComponent pathControl(SettingDescriptor descriptor, String value, JTextArea status, boolean measuring) {
    var row = new JPanel(new BorderLayout(6, 0));
    row.setOpaque(false);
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
      if (value.isBlank() && !measuring) {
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
    boolean needsRestart = SettingsCatalog.descriptors().stream().anyMatch(descriptor ->
      !locked(descriptor) && descriptor.requiresServerRestart() &&
        !Objects.equals(draft.get(descriptor.key()), context.current().get(descriptor.key())));
    restartRow.setVisible(needsRestart);
    restart.setVisible(needsRestart && context.running().getAsBoolean());
    restart.setEnabled(save.isEnabled());
    for (var descriptor : SettingsCatalog.descriptors()) {
      var indicator = changedIndicators.get(descriptor.key());
      if (indicator != null) indicator.setVisible(overridden(descriptor));
    }
    sidebar.repaint();
    category.repaint();
  }

  private static final class SegmentedChoices<T> extends JPanel {
    private final Map<T, JToggleButton> buttons = new LinkedHashMap<>();

    private SegmentedChoices(List<T> choices, T selected, Consumer<T> changed) {
      super(new FlowLayout(FlowLayout.LEADING, 2, 0));
      setOpaque(false);
      var group = new ButtonGroup();
      for (T choice : choices) {
        var button = new JToggleButton(choice.toString()) {
          @Override public java.awt.Dimension getPreferredSize() {
            var preferred = super.getPreferredSize();
            preferred.height = Math.max(preferred.height, LauncherSizing.em(2));
            return preferred;
          }
        };
        button.putClientProperty("FlatLaf.style",
          "selectedBackground: $HiCT.notice; selectedForeground: $HiCT.link");
        buttons.put(choice, button);
        group.add(button);
        add(button);
        button.addActionListener(event -> changed.accept(choice));
      }
      select(selected);
    }

    @Override public Dimension getPreferredSize() {
      int available = getParent() == null ? 0 : getParent().getWidth();
      if (available <= 0) return super.getPreferredSize();
      int used = 2, width = 0, row = 0, height = 0;
      for (var button : buttons.values()) {
        var preferred = button.getPreferredSize();
        if (row > 0 && used + preferred.width + 2 > available) {
          width = Math.max(width, used);
          height += row;
          used = 2;
          row = 0;
        }
        used += preferred.width + 2;
        row = Math.max(row, preferred.height);
      }
      return new Dimension(Math.max(width, used), height + row);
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
