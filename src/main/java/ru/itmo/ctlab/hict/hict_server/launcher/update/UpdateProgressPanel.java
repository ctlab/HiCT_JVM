package ru.itmo.ctlab.hict.hict_server.launcher.update;

import ru.itmo.ctlab.hict.hict_server.launcher.ui.LauncherIcon;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.LauncherSizing;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.ScrollableWidthPanel;
import ru.itmo.ctlab.hict.hict_server.launcher.ui.WrappedText;

import javax.swing.Icon;
import javax.swing.JLabel;
import javax.swing.JPanel;
import javax.swing.JProgressBar;
import javax.swing.Timer;
import javax.swing.UIManager;
import java.awt.BorderLayout;
import java.awt.Color;
import java.awt.Component;
import java.awt.Graphics;
import java.awt.Graphics2D;
import java.awt.GridBagConstraints;
import java.awt.GridBagLayout;
import java.awt.RenderingHints;
import java.time.Duration;
import java.util.EnumMap;
import java.util.Locale;

public final class UpdateProgressPanel extends ScrollableWidthPanel {
  public enum Step {
    SIGNING("Verifying update information"), DOWNLOAD("Downloading"), VERIFY("Size and SHA-256"),
    UNPACK("Unpacking"), RESTART("Restart HiCT"), STARTUP("Check that the new version starts");

    final String label;

    Step(String label) {
      this.label = label;
    }
  }

  private enum State {
    WAITING(LauncherIcon.CIRCLE, "Waiting"), RUNNING(new Spinner(), "Running"),
    DONE(LauncherIcon.CHECK, "Done"), FAILED(LauncherIcon.CROSS, "Failed");

    final Icon icon;
    final String label;

    State(Icon icon, String label) {
      this.icon = icon;
      this.label = label;
    }
  }

  private final WrappedText heading;
  private final JProgressBar overall = new JProgressBar(0, Step.values().length * 1000);
  private final EnumMap<Step, Row> rows = new EnumMap<>(Step.class);
  private final Timer elapsedTimer = new Timer(250, ignored -> refreshElapsed());
  private Step current = Step.SIGNING;

  public UpdateProgressPanel(String previousVersion) {
    super(new BorderLayout(0, LauncherSizing.em(.45)));
    setBorder(LauncherSizing.padding(.8, 1, .6, 1));
    var top = new JPanel(new BorderLayout(0, LauncherSizing.em(.25)));
    heading = new WrappedText("", top::getWidth);
    heading.setBorder(LauncherSizing.padding(0, 0, 0, 0));
    heading.putClientProperty("FlatLaf.style", "font: bold 110%");
    overall.getAccessibleContext().setAccessibleName("Update progress");
    top.add(heading, BorderLayout.NORTH);
    top.add(overall, BorderLayout.SOUTH);
    add(top, BorderLayout.NORTH);
    var stack = new JPanel(new GridBagLayout());
    for (var step : Step.values()) {
      var row = new Row(step);
      rows.put(step, row);
      var constraints = new GridBagConstraints();
      constraints.gridx = 0;
      constraints.gridy = step.ordinal();
      constraints.fill = GridBagConstraints.HORIZONTAL;
      constraints.weightx = 1;
      stack.add(row.panel, constraints);
    }
    add(stack, BorderLayout.CENTER);
    if (previousVersion != null) {
      rows.get(Step.STARTUP).detail("If it doesn't start, HiCT goes back to " + previousVersion + " by itself");
    }
    refreshHeading(0);
  }

  public void start(Step step, String title) {
    current = step;
    var row = rows.get(step);
    row.started = System.nanoTime();
    row.state(State.RUNNING);
    row.title.setText(title);
    row.meter.setVisible(step == Step.DOWNLOAD || step == Step.UNPACK);
    row.meter.setIndeterminate(row.meter.isVisible());
    refreshHeading(0);
    if (isShowing()) elapsedTimer.start();
  }

  public void advance(Step step, String title, String detail, long completed, long total) {
    var row = rows.get(step);
    if (row.state != State.RUNNING) return;
    row.title.setText(title);
    row.detail(detail);
    int fraction = total <= 0 ? 0 : (int) Math.round(Math.clamp((double) completed / total, 0, 1) * 1000);
    row.meter.setIndeterminate(total <= 0);
    row.meter.setValue(fraction);
    refreshHeading(fraction);
  }

  public void complete(Step step, String title, String detail) {
    var row = rows.get(step);
    row.end();
    row.state(State.DONE);
    row.title.setText(title);
    row.detail(detail);
    row.meter.setVisible(false);
    refreshHeading(1000);
    elapsedTimer.stop();
  }

  public void fail(String title, String detail) {
    var row = rows.get(current);
    row.end();
    row.state(State.FAILED);
    if (title != null) row.title.setText(title);
    row.detail(detail);
    row.meter.setVisible(false);
    elapsedTimer.stop();
  }

  Step activeStep() { return current; }

  private void refreshHeading(int fraction) {
    heading.setText("Step " + (current.ordinal() + 1) + " of " + Step.values().length + " · " + current.label);
    overall.setValue(current.ordinal() * 1000 + fraction);
  }

  private void refreshElapsed() {
    rows.get(current).tick();
  }

  @Override public void addNotify() {
    super.addNotify();
    if (rows.get(current).state == State.RUNNING) elapsedTimer.start();
  }

  @Override public void removeNotify() {
    elapsedTimer.stop();
    super.removeNotify();
  }

  private static final class Row {
    final JPanel panel = new JPanel(new BorderLayout(LauncherSizing.em(.45), 0));
    final JPanel content = new JPanel(new BorderLayout(0, LauncherSizing.em(.15)));
    final JLabel icon = new JLabel("", JLabel.CENTER);
    final WrappedText title;
    final JLabel elapsed = new JLabel();
    final JProgressBar meter = new JProgressBar(0, 1000);
    final WrappedText detail = new WrappedText("", content::getWidth);
    final Step step;
    State state;
    long started;

    Row(Step step) {
      this.step = step;
      panel.setBorder(LauncherSizing.padding(.3, 0, .3, 0));
      icon.setVerticalAlignment(JLabel.TOP);
      icon.setPreferredSize(LauncherSizing.size(1.25, 1.25));
      var caption = new JPanel(new BorderLayout(LauncherSizing.em(.3), 0));
      title = new WrappedText("", () ->
        caption.getWidth() - elapsed.getPreferredSize().width - LauncherSizing.em(.3));
      title.setBorder(LauncherSizing.padding(0, 0, 0, 0));
      title.setText(step.label);
      title.putClientProperty("FlatLaf.style", "font: bold");
      elapsed.putClientProperty("FlatLaf.style", "font: 85%");
      caption.add(title, BorderLayout.CENTER);
      caption.add(elapsed, BorderLayout.EAST);
      content.add(caption, BorderLayout.NORTH);
      meter.setBorder(LauncherSizing.padding(.1, 0, .1, 0));
      meter.getAccessibleContext().setAccessibleName(step.label);
      meter.setVisible(false);
      content.add(meter, BorderLayout.CENTER);
      detail.setBorder(LauncherSizing.padding(0, 0, 0, 0));
      detail.putClientProperty("FlatLaf.style", "font: 85%");
      content.add(detail, BorderLayout.SOUTH);
      detail("");
      panel.add(icon, BorderLayout.WEST);
      panel.add(content, BorderLayout.CENTER);
      state(State.WAITING);
    }

    void state(State value) {
      state = value;
      icon.setIcon(value.icon);
      icon.getAccessibleContext().setAccessibleName(value.label);
      String color = switch (value) {
        case DONE -> "HiCT.success";
        case FAILED -> "HiCT.error";
        case RUNNING -> "HiCT.primary";
        case WAITING -> "Label.disabledForeground";
      };
      Color foreground = UIManager.getColor(color);
      if (foreground != null) icon.setForeground(foreground);
      detail.setForeground(UIManager.getColor(value == State.FAILED ? "HiCT.error" : "Label.disabledForeground"));
      panel.getAccessibleContext().setAccessibleName(step.label + " · " + value.label);
    }

    void detail(String message) {
      detail.setText(message);
      detail.setVisible(!message.isBlank());
    }

    void tick() {
      long millis = Duration.ofNanos(System.nanoTime() - started).toMillis();
      elapsed.setText(millis < 10_000 ? String.format(Locale.ROOT, "%.1f s", millis / 1000d)
        : millis < 60_000 ? millis / 1000 + " s"
        : String.format(Locale.ROOT, "%d:%02d", millis / 60_000, millis / 1000 % 60));
      icon.repaint();
    }

    void end() {
      if (started != 0) tick();
      meter.setIndeterminate(false);
    }
  }

  private static final class Spinner implements Icon {
    @Override public int getIconWidth() { return LauncherSizing.em(.9); }
    @Override public int getIconHeight() { return getIconWidth(); }

    @Override public void paintIcon(Component component, Graphics graphics, int x, int y) {
      var drawing = (Graphics2D) graphics.create();
      try {
        drawing.setRenderingHint(RenderingHints.KEY_ANTIALIASING, RenderingHints.VALUE_ANTIALIAS_ON);
        drawing.setColor(component.getForeground());
        int angle = (int) (System.nanoTime() / 8_000_000 % 360);
        drawing.drawArc(x + 1, y + 1, getIconWidth() - 3, getIconHeight() - 3, angle, 260);
      } finally {
        drawing.dispose();
      }
    }
  }
}
