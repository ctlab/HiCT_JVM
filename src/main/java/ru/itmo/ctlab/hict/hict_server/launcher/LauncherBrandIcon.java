package ru.itmo.ctlab.hict.hict_server.launcher;

import ru.itmo.ctlab.hict.hict_server.launcher.ui.LauncherSizing;

import javax.imageio.ImageIO;
import javax.swing.Icon;
import java.awt.Component;
import java.awt.Graphics;
import java.awt.Graphics2D;
import java.awt.Image;
import java.awt.RenderingHints;
import java.awt.image.BaseMultiResolutionImage;
import java.io.IOException;
import java.util.ArrayList;

/** Paint the same mark on the main window and dialogs at the current device scale. */
public final class LauncherBrandIcon implements Icon {
  private static final Image MARK = loadMark();

  private static Image loadMark() {
    var variants = new ArrayList<Image>();
    for (int size : new int[]{64, 128, 256}) {
      try (var stream = LauncherBrandIcon.class.getResourceAsStream("/icons/hict-icon-" + size + ".png")) {
        if (stream != null) {
          var image = ImageIO.read(stream);
          if (image != null) variants.add(image);
        }
      } catch (IOException unavailable) {
        // The title remains available if an optional image cannot be read.
      }
    }
    return variants.isEmpty() ? null : new BaseMultiResolutionImage(variants.toArray(Image[]::new));
  }

  @Override public int getIconWidth() { return MARK == null ? 0 : LauncherSizing.em(2); }
  @Override public int getIconHeight() { return getIconWidth(); }

  @Override public void paintIcon(Component component, Graphics graphics, int x, int y) {
    if (MARK == null) return;
    var canvas = (Graphics2D) graphics.create();
    try {
      canvas.setRenderingHint(RenderingHints.KEY_INTERPOLATION, RenderingHints.VALUE_INTERPOLATION_BICUBIC);
      canvas.drawImage(MARK, x, y, getIconWidth(), getIconHeight(), component);
    } finally {
      canvas.dispose();
    }
  }
}
