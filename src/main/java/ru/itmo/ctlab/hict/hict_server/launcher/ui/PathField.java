package ru.itmo.ctlab.hict.hict_server.launcher.ui;

import java.awt.BorderLayout;
import java.awt.Dimension;
import java.awt.event.ComponentAdapter;
import java.awt.event.ComponentEvent;
import javax.swing.JButton;
import javax.swing.JPanel;
import javax.swing.JTextField;
import javax.swing.UIManager;

public final class PathField extends JPanel {
  private final JTextField display = new JTextField(8);
  private String path = "";

  public PathField(String name, Runnable browse) {
    super(new BorderLayout(6, 0));
    display.setEditable(false);
    display.setMinimumSize(new Dimension(20, display.getPreferredSize().height));
    display.getAccessibleContext().setAccessibleName(name);
    display.addComponentListener(new ComponentAdapter() {
      @Override public void componentResized(ComponentEvent event) { refresh(); }
    });
    add(display, BorderLayout.CENTER);
    if (browse != null) {
      var button = new JButton(UIManager.getIcon("FileView.directoryIcon"));
      button.getAccessibleContext().setAccessibleName("Browse for " + name);
      button.setToolTipText("Browse…");
      button.addActionListener(ignored -> browse.run());
      add(button, BorderLayout.EAST);
    }
  }

  public void setPath(String value) {
    path = value;
    display.setToolTipText(value);
    refresh();
  }

  private void refresh() {
    var insets = display.getInsets();
    var metrics = display.getFontMetrics(display.getFont());
    int available = display.getWidth() - insets.left - insets.right - 4;
    int count = path.codePointCount(0, path.length());
    if (available < 1 || metrics.stringWidth(path) <= available || count <= 2) {
      display.setText(path);
    } else {
      int low = 0;
      int high = count - 1;
      while (low < high) {
        int size = (low + high + 1) / 2;
        if (metrics.stringWidth(shortened(size)) <= available) {
          low = size;
        } else {
          high = size - 1;
        }
      }
      display.setText(shortened(low));
    }
    display.setCaretPosition(0);
  }

  private String shortened(int keep) {
    int left = path.offsetByCodePoints(0, (keep + 1) / 2);
    int right = path.offsetByCodePoints(path.length(), -(keep / 2));
    return path.substring(0, left) + "\u2026" + path.substring(right);
  }
}
