package ru.itmo.ctlab.hict.hict_server.launcher.ui;

import java.awt.BorderLayout;
import java.awt.Dimension;
import java.awt.GridBagConstraints;
import java.awt.GridBagLayout;
import java.awt.Insets;
import javax.swing.JComponent;
import javax.swing.JLabel;
import javax.swing.JPanel;
import javax.swing.JViewport;
import javax.swing.SwingUtilities;
import javax.swing.UIManager;
import javax.swing.plaf.basic.BasicHTML;
import javax.swing.text.View;

public final class FormBuilder {
  private final JPanel form = new JPanel(new GridBagLayout());
  private final int rowGap;
  private int row;

  public FormBuilder() { this(8); }

  public FormBuilder(int rowGap) {
    this.rowGap = rowGap;
  }

  public void add(JComponent component) {
    var constraints = new GridBagConstraints();
    constraints.gridx = 0;
    constraints.gridy = row++;
    constraints.fill = GridBagConstraints.HORIZONTAL;
    constraints.weightx = 1;
    constraints.anchor = GridBagConstraints.NORTHWEST;
    constraints.insets = new Insets(0, 0, rowGap, 0);
    form.add(component, constraints);
  }

  public JPanel add(String label, JComponent control, String hint) {
    return add(label, control, hint, null, 1f);
  }

  public JPanel add(String label, JComponent control, String hint, JComponent accessories, float hintSize) {
    var group = new JPanel(new BorderLayout(0, 4));
    if (hintSize != 1f) group.setOpaque(false);
    var formatted = BasicHTML.isHTMLString(label) ? label : "<html>" + label
      .replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;") + "</html>";
    var name = new JLabel(formatted) {
      @Override public Dimension getPreferredSize() {
        var preferred = super.getPreferredSize();
        var view = (View) getClientProperty(BasicHTML.propertyKey);
        int width = availableWidth(group);
        if (accessories != null && accessories.isVisible()) {
          width = Math.max(1, width - accessories.getPreferredSize().width - LauncherSizing.em(.5));
        }
        if (view == null || width <= 0) return preferred;
        var insets = getInsets();
        view.setSize(Math.max(1, width - insets.left - insets.right), Integer.MAX_VALUE);
        int height = (int) Math.ceil(view.getPreferredSpan(View.Y_AXIS)) + insets.top + insets.bottom;
        return new Dimension(Math.min(width, preferred.width), height);
      }
    };
    name.setLabelFor(control);
    if (accessories == null) {
      group.add(name, BorderLayout.NORTH);
    } else {
      var line = new JPanel(new BorderLayout(LauncherSizing.em(.5), 0));
      line.setOpaque(false);
      line.add(name, BorderLayout.CENTER);
      line.add(accessories, BorderLayout.EAST);
      group.add(line, BorderLayout.NORTH);
    }
    group.add(control, BorderLayout.CENTER);
    if (hint != null && !hint.isBlank()) {
      var text = new WrappedText(hint, () -> availableWidth(group));
      if (hintSize != 1f) text.putClientProperty("FlatLaf.style", "font: " + Math.round(hintSize * 100) + "%");
      var muted = UIManager.getColor("Label.disabledForeground");
      if (muted != null) {
        text.setForeground(muted);
      }
      group.add(text, BorderLayout.SOUTH);
    }
    add(group);
    return group;
  }

  private static int availableWidth(JPanel group) {
    if (group.getWidth() > 0) return group.getWidth();
    var viewport = SwingUtilities.getAncestorOfClass(JViewport.class, group);
    return viewport == null ? group.getWidth() : viewport.getWidth();
  }

  public JPanel panel() { return form; }
}
