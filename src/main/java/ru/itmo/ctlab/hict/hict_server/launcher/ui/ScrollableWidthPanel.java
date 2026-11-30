package ru.itmo.ctlab.hict.hict_server.launcher.ui;

import java.awt.Dimension;
import java.awt.LayoutManager;
import java.awt.Rectangle;
import javax.swing.JComponent;
import javax.swing.JPanel;
import javax.swing.JScrollPane;
import javax.swing.Scrollable;

public class ScrollableWidthPanel extends JPanel implements Scrollable {
  public ScrollableWidthPanel(LayoutManager layout) {
    super(layout);
  }

  @Override public Dimension getPreferredScrollableViewportSize() {
    return getPreferredSize();
  }

  @Override public int getScrollableUnitIncrement(Rectangle visible, int orientation, int direction) {
    return getFontMetrics(getFont()).getHeight();
  }

  @Override public int getScrollableBlockIncrement(Rectangle visible, int orientation, int direction) {
    return Math.max(getScrollableUnitIncrement(visible, orientation, direction),
      visible.height - getScrollableUnitIncrement(visible, orientation, direction));
  }

  @Override public boolean getScrollableTracksViewportWidth() { return true; }
  @Override public boolean getScrollableTracksViewportHeight() { return false; }

  public static JScrollPane scroll(JComponent component) {
    return new JScrollPane(component, JScrollPane.VERTICAL_SCROLLBAR_AS_NEEDED, JScrollPane.HORIZONTAL_SCROLLBAR_NEVER);
  }
}
