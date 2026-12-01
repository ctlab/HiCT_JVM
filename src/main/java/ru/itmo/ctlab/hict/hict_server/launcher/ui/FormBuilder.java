package ru.itmo.ctlab.hict.hict_server.launcher.ui;

import java.awt.BorderLayout;
import java.awt.GridBagConstraints;
import java.awt.GridBagLayout;
import java.awt.Insets;
import javax.swing.JComponent;
import javax.swing.JLabel;
import javax.swing.JPanel;
import javax.swing.JViewport;
import javax.swing.SwingUtilities;
import javax.swing.UIManager;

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
    var group = new JPanel(new BorderLayout(0, 4));
    var name = new JLabel(label);
    name.setLabelFor(control);
    group.add(name, BorderLayout.NORTH);
    group.add(control, BorderLayout.CENTER);
    if (hint != null && !hint.isBlank()) {
      var text = new WrappedText(hint, () -> {
        var viewport = SwingUtilities.getAncestorOfClass(JViewport.class, group);
        return viewport == null ? group.getWidth() : viewport.getWidth();
      });
      var muted = UIManager.getColor("Label.disabledForeground");
      if (muted != null) {
        text.setForeground(muted);
      }
      group.add(text, BorderLayout.SOUTH);
    }
    add(group);
    return group;
  }

  public JPanel panel() { return form; }
}
