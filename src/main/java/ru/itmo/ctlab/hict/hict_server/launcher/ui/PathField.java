package ru.itmo.ctlab.hict.hict_server.launcher.ui;

import java.awt.BorderLayout;
import java.awt.FontMetrics;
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
    display.setMinimumSize(LauncherSizing.size(1.5, 2.4));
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
    int available = display.getWidth() - insets.left - insets.right - LauncherSizing.em(.25);
    display.setText(available < 1 ? path : middleEllipsis(path, metrics, available));
    display.setCaretPosition(0);
  }

  public static String middleEllipsis(String value, FontMetrics metrics, int available) {
    if (metrics.stringWidth(value) <= available) return value;
    if (metrics.stringWidth("…") > available) return "";
    int count = value.codePointCount(0, value.length());
    int low = 0;
    int high = Math.max(0, count - 1);
    while (low < high) {
      int size = (low + high + 1) / 2;
      if (metrics.stringWidth(shortened(value, size)) <= available) {
        low = size;
      } else {
        high = size - 1;
      }
    }
    return shortened(value, low);
  }

  private static String shortened(String value, int keep) {
    int left = value.offsetByCodePoints(0, (keep + 1) / 2);
    int right = value.offsetByCodePoints(value.length(), -(keep / 2));
    return value.substring(0, left) + "…" + value.substring(right);
  }
}
