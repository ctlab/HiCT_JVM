package ru.itmo.ctlab.hict.hict_server.launcher.ui;

import java.awt.Dimension;
import java.util.function.IntSupplier;
import javax.swing.JTextArea;
import javax.swing.text.View;

public final class WrappedText extends JTextArea {
  private final IntSupplier availableWidth;

  public WrappedText(String value, IntSupplier availableWidth) {
    super(value);
    this.availableWidth = availableWidth;
    setEditable(false);
    setFocusable(false);
    setOpaque(false);
    setLineWrap(true);
    setWrapStyleWord(true);
  }

  @Override public Dimension getPreferredSize() {
    var natural = super.getPreferredSize();
    int width = availableWidth == null ? getWidth() : availableWidth.getAsInt();
    if (width <= 0) return natural;
    var insets = getInsets();
    var text = getUI().getRootView(this);
    text.setSize(Math.max(1, width - insets.left - insets.right), Integer.MAX_VALUE);
    int height = (int) Math.ceil(text.getPreferredSpan(View.Y_AXIS)) + insets.top + insets.bottom;
    return new Dimension(Math.min(natural.width, width), height);
  }
}
