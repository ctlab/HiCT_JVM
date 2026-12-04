package ru.itmo.ctlab.hict.hict_server.launcher.ui;

import com.formdev.flatlaf.FlatLaf;
import com.formdev.flatlaf.util.UIScale;

import java.awt.Dimension;
import java.awt.GraphicsConfiguration;
import java.awt.GraphicsEnvironment;
import java.awt.Component;
import java.awt.Container;
import java.awt.Insets;
import java.awt.MouseInfo;
import java.awt.Rectangle;
import java.awt.Toolkit;
import java.awt.Window;
import java.util.function.BiFunction;
import javax.swing.JButton;
import javax.swing.Icon;
import javax.swing.JFrame;
import javax.swing.UIManager;
import javax.swing.border.AbstractBorder;
import javax.swing.plaf.FontUIResource;

public final class LauncherSizing {
  private static final int BASE_FONT_SIZE = 13;

  public enum Size {
    COMPACT("compact", "Compact", 1),
    LARGE("large", "Large", 18f / BASE_FONT_SIZE),
    EXTRA_LARGE("extraLarge", "Extra large", 24f / BASE_FONT_SIZE);

    private final String value;
    private final String label;
    private final float factor;

    Size(String value, String label, float factor) {
      this.value = value;
      this.label = label;
      this.factor = factor;
    }

    public String value() { return value; }
    public String label() { return label; }
    public float factor() { return factor; }

    public static Size fromSetting(String value) {
      for (var size : values()) {
        if (size.value.equals(value)) return size;
      }
      return LARGE;
    }
  }

  private static float systemTextScale = 1;
  private static float desktopScaleCorrection = 1;

  private LauncherSizing() {}

  public static void setSystemTextScale(float value) {
    systemTextScale = value;
  }

  public static void apply(float factor) {
    float zoom = factor * systemTextScale * desktopScaleCorrection;
    boolean zoomChanged = UIScale.setZoomFactor(zoom);
    // FlatLaf also honours the desktop's UIManager font override when zooming.
    // Apply the Launcher size to that effective font, keeping its family and style.
    var font = UIManager.getFont("defaultFont");
    int size = Math.max(1, Math.round(BASE_FONT_SIZE * zoom));
    boolean fontChanged = font != null && font.getSize() != size;
    if (fontChanged) UIManager.put("defaultFont", new FontUIResource(font.deriveFont((float) size)));
    if (zoomChanged || fontChanged) FlatLaf.updateUI();
  }

  public static float currentSize() {
    return UIScale.getZoomFactor() / (systemTextScale * desktopScaleCorrection);
  }

  public static int em(double units) {
    return (int) Math.round(UIManager.getFont("Label.font").getSize2D() * units);
  }

  public static Dimension size(double width, double height) {
    return new Dimension(em(width), em(height));
  }

  public static AbstractBorder padding(double top, double left, double bottom, double right) {
    return new AbstractBorder() {
      @Override public Insets getBorderInsets(Component component, Insets insets) {
        insets.set(em(top), em(left), em(bottom), em(right));
        return insets;
      }
    };
  }

  public static JButton button(String text, Icon icon, double height) {
    return new JButton(text, icon) {
      @Override public Dimension getPreferredSize() {
        var preferred = super.getPreferredSize();
        preferred.height = Math.max(preferred.height, em(height));
        return preferred;
      }

      @Override public Dimension getMinimumSize() { return getPreferredSize(); }
    };
  }

  public static float smaller(float size) {
    if (size > Size.LARGE.factor()) return Size.LARGE.factor();
    return size > Size.COMPACT.factor() ? Size.COMPACT.factor() : size;
  }

  public static void initializeDesktopScale() {
    var configured = System.getProperty("hict.launcher.linuxDesktopScale");
    if (configured != null) {
      // The X11 JDK may round a non-integer setting down in its transform.
      double actual = configuration(null).getDefaultTransform().getScaleX();
      desktopScaleCorrection = (float) (Double.parseDouble(configured) / actual);
    }
  }

  private static GraphicsConfiguration configuration(Window reference) {
    if (reference != null && reference.isShowing()) {
      return reference.getGraphicsConfiguration();
    }
    var pointer = MouseInfo.getPointerInfo();
    var screen = pointer == null ? GraphicsEnvironment.getLocalGraphicsEnvironment().getDefaultScreenDevice()
      : pointer.getDevice();
    return screen.getDefaultConfiguration();
  }

  public static Rectangle workArea(Window reference) {
    var configuration = configuration(reference);
    var bounds = new Rectangle(configuration.getBounds());
    var insets = Toolkit.getDefaultToolkit().getScreenInsets(configuration);
    bounds.x += insets.left;
    bounds.y += insets.top;
    bounds.width -= insets.left + insets.right;
    bounds.height -= insets.top + insets.bottom;
    return bounds;
  }

  /** Pack at the selected size and allow text to wrap within the current screen. */
  public static void fit(Window window, Window reference, int contentWidth, float selectedSize, boolean center) {
    fitEm(window, reference, (double) contentWidth / BASE_FONT_SIZE, selectedSize, center);
  }

  public static void fitEm(Window window, Window reference, double contentWidth, float selectedSize, boolean center) {
    fitEm(window, reference, workArea(reference), contentWidth, 0, selectedSize, center);
  }

  public static void fitMainWindow(Window window, float selectedSize, boolean center) {
    fitMainWindow(window, workArea(window), selectedSize, center);
  }

  public static void fitMainWindow(Window window, Rectangle workArea, float selectedSize, boolean center) {
    boolean compact = selectedSize <= Size.COMPACT.factor();
    fitEm(window, window, workArea, mainContentWidth(selectedSize), compact ? 0 : 37, selectedSize, center);
  }

  public static double mainContentWidth(float selectedSize) {
    return selectedSize <= Size.COMPACT.factor() ? 44 : 62;
  }

  public static Dimension settingsWorkLimit(int width, int height) {
    return new Dimension(Math.max(1, width * 85 / 100), Math.max(1, height * 85 / 100));
  }

  public static void fitSettings(Window window, Window reference, float selectedSize, boolean center,
                                 Dimension remembered, BiFunction<Integer, Integer, Dimension> preferredContents) {
    var area = workArea(reference);
    var cap = settingsWorkLimit(area.width, area.height);
    apply(selectedSize);
    while (cap.width < em(26) && smaller(selectedSize) < selectedSize) {
      selectedSize = smaller(selectedSize);
      apply(selectedSize);
    }
    window.pack();
    var insets = window.getInsets();
    int decorWidth = insets.left + insets.right, decorHeight = insets.top + insets.bottom;
    var preferred = preferredContents.apply(Math.max(1, cap.width - decorWidth), Math.max(1, cap.height - decorHeight));
    var minimum = new Dimension(Math.min(cap.width, em(26) + decorWidth), Math.min(cap.height, em(13) + decorHeight));
    window.setMinimumSize(minimum);
    int width = remembered == null ? preferred.width + decorWidth : remembered.width;
    int height = remembered == null ? preferred.height + decorHeight : remembered.height;
    window.setSize(Math.clamp(width, minimum.width, cap.width), Math.clamp(height, minimum.height, cap.height));
    window.validate();
    Rectangle anchor = reference != null && reference.isShowing() ? reference.getBounds() : area;
    int x = center ? anchor.x + (anchor.width - window.getWidth()) / 2 : window.getX();
    int y = center ? anchor.y + (anchor.height - window.getHeight()) / 2 : window.getY();
    window.setLocation(Math.clamp(x, area.x, area.x + area.width - window.getWidth()),
      Math.clamp(y, area.y, area.y + area.height - window.getHeight()));
  }

  private static void fitEm(Window window, Window reference, Rectangle workArea, double contentWidth, double contentHeight,
                            float selectedSize, boolean center) {
    int maxWidth = Math.max(1, workArea.width * 9 / 10);
    int maxHeight = Math.max(1, workArea.height * 9 / 10);
    Dimension preferred = pack(window, contentWidth, selectedSize, maxWidth, maxHeight);
    while ((preferred.height > maxHeight || window.getMinimumSize().width > maxWidth)
        && smaller(selectedSize) < selectedSize) {
      selectedSize = smaller(selectedSize);
      preferred = pack(window, contentWidth, selectedSize, maxWidth, maxHeight);
    }
    int width = preferred.width;
    int height = Math.min(Math.max(preferred.height, em(contentHeight)), maxHeight);
    var anchor = reference != null && reference != window && reference.isShowing()
      ? reference.getBounds() : workArea;
    int x = center ? anchor.x + (anchor.width - width) / 2 : window.getX();
    int y = center ? anchor.y + (anchor.height - height) / 2 : window.getY();
    window.setBounds(Math.clamp(x, workArea.x, workArea.x + workArea.width - width),
      Math.clamp(y, workArea.y, workArea.y + workArea.height - height), width, height);
    window.validate();
  }

  private static Dimension pack(Window window, double contentWidth, float size, int maxWidth, int maxHeight) {
    apply(size);
    if (window instanceof JFrame frame) {
      // Measure the Java content before creating an on-screen peer or changing its native bounds.
      var root = frame.getRootPane();
      var decoration = frame.getInsets();
      int width = Math.min(Math.max(em(contentWidth), frame.getMinimumSize().width), maxWidth);
      int decorationHeight = decoration.top + decoration.bottom;
      root.setSize(Math.max(1, width - decoration.left - decoration.right),
        Math.max(1, maxHeight - decorationHeight));
      layoutContents(root);
      return new Dimension(width, root.getPreferredSize().height + decorationHeight);
    }
    window.pack();
    int width = Math.min(Math.max(em(contentWidth), window.getMinimumSize().width), maxWidth);
    window.setSize(width, Math.min(window.getHeight(), maxHeight));
    window.validate();
    // Width-dependent text can calculate its height after the first layout.
    var preferred = window.getPreferredSize();
    return new Dimension(width, preferred.height);
  }

  private static void layoutContents(Container parent) {
    parent.doLayout();
    for (var child : parent.getComponents()) {
      if (child.isVisible() && child instanceof Container nested) layoutContents(nested);
    }
  }
}
