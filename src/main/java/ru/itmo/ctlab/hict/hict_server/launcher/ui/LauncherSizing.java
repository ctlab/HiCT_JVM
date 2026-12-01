package ru.itmo.ctlab.hict.hict_server.launcher.ui;

import com.formdev.flatlaf.FlatLaf;
import com.formdev.flatlaf.util.UIScale;

import java.awt.Dimension;
import java.awt.GraphicsConfiguration;
import java.awt.GraphicsEnvironment;
import java.awt.MouseInfo;
import java.awt.Rectangle;
import java.awt.Toolkit;
import java.awt.Window;

public final class LauncherSizing {
  public enum Size {
    COMPACT("compact", "Compact", 1),
    LARGE("large", "Large (2×)", 2),
    EXTRA_LARGE("extraLarge", "Extra large (2.5×)", 2.5f);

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
    if (UIScale.setZoomFactor(factor * systemTextScale * desktopScaleCorrection)) FlatLaf.updateUI();
  }

  public static float currentSize() {
    return UIScale.getZoomFactor() / (systemTextScale * desktopScaleCorrection);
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
    var workArea = workArea(reference);
    int maxWidth = Math.max(1, workArea.width * 9 / 10);
    int maxHeight = Math.max(1, workArea.height * 9 / 10);
    Dimension preferred = pack(window, contentWidth, selectedSize, maxWidth, maxHeight);
    if (preferred.height > maxHeight && selectedSize > 1.5f)
      preferred = pack(window, contentWidth, 1.5f, maxWidth, maxHeight);
    window.setSize(preferred.width, Math.min(preferred.height, maxHeight));
    window.validate();
    var anchor = reference != null && reference != window && reference.isShowing()
      ? reference.getBounds() : workArea;
    int x = center ? anchor.x + (anchor.width - window.getWidth()) / 2 : window.getX();
    int y = center ? anchor.y + (anchor.height - window.getHeight()) / 2 : window.getY();
    window.setLocation(Math.clamp(x, workArea.x, workArea.x + workArea.width - window.getWidth()),
      Math.clamp(y, workArea.y, workArea.y + workArea.height - window.getHeight()));
  }

  private static Dimension pack(Window window, int contentWidth, float size, int maxWidth, int maxHeight) {
    apply(size);
    window.pack();
    int width = Math.min(UIScale.scale(contentWidth), maxWidth);
    window.setSize(width, Math.min(window.getHeight(), maxHeight));
    window.validate();
    // Width-dependent text can calculate its height after the first layout.
    var preferred = window.getPreferredSize();
    return new Dimension(width, preferred.height);
  }
}
