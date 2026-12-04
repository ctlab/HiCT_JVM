package ru.itmo.ctlab.hict.hict_server.launcher.ui;

import java.awt.BasicStroke;
import java.awt.Component;
import java.awt.Graphics;
import java.awt.Graphics2D;
import java.awt.RenderingHints;
import javax.swing.Icon;

public enum LauncherIcon implements Icon {

  LOG, SETTINGS, ABOUT, OPEN_FOLDER, COPY, NETWORK, PERFORMANCE, TOOLS, UPDATES, INSTALLATION, ADVANCED, LOCK, WARNING,
  CIRCLE, CHECK, CROSS;

  @Override public int getIconWidth() { return LauncherSizing.em(1.1); }
  @Override public int getIconHeight() { return getIconWidth(); }

  @Override public void paintIcon(Component component, Graphics graphics, int x, int y) {
    Graphics2D icon = (Graphics2D) graphics.create();
    try {
      icon.translate(x, y);
      double scale = getIconWidth() / 16.0;
      icon.scale(scale, scale);
      icon.setColor(component.getForeground());
      icon.setStroke(new BasicStroke(1.25f, BasicStroke.CAP_ROUND, BasicStroke.JOIN_ROUND));
      icon.setRenderingHint(RenderingHints.KEY_ANTIALIASING, RenderingHints.VALUE_ANTIALIAS_ON);
      switch (this) {
        case CIRCLE -> icon.drawOval(3, 3, 10, 10);
        case CHECK -> icon.drawPolyline(new int[]{2, 6, 14}, new int[]{8, 12, 4}, 3);
        case CROSS -> {
          icon.drawLine(4, 4, 12, 12);
          icon.drawLine(12, 4, 4, 12);
        }
        case WARNING -> {
          icon.setColor(new java.awt.Color(0xC2791A));
          icon.fillPolygon(new int[]{8, 15, 1}, new int[]{1, 14, 14}, 3);
          icon.setColor(java.awt.Color.WHITE);
          icon.drawLine(8, 5, 8, 9);
          icon.fillOval(7, 11, 2, 2);
        }
        case LOCK -> {
          icon.drawRoundRect(3, 7, 10, 8, 2, 2);
          icon.drawArc(5, 1, 6, 8, 0, 180);
          icon.drawLine(5, 5, 5, 7);
          icon.drawLine(11, 5, 11, 7);
          icon.drawLine(8, 10, 8, 12);
        }
        case LOG -> {
          icon.drawRoundRect(1, 2, 14, 12, 3, 3);
          icon.drawPolyline(new int[]{4, 7, 4}, new int[]{5, 8, 11}, 3);
          icon.drawLine(9, 11, 12, 11);
        }
        case SETTINGS -> {
          icon.drawLine(2, 4, 14, 4);
          icon.drawLine(2, 8, 14, 8);
          icon.drawLine(2, 12, 14, 12);
          icon.fillOval(4, 2, 4, 4);
          icon.fillOval(9, 6, 4, 4);
          icon.fillOval(5, 10, 4, 4);
        }
        case ABOUT -> {
          icon.drawOval(1, 1, 14, 14);
          icon.fillOval(7, 4, 2, 2);
          icon.drawLine(8, 8, 8, 12);
        }
        case OPEN_FOLDER -> {
          icon.drawPolyline(new int[]{13, 13, 2, 2, 7}, new int[]{8, 14, 14, 3, 3}, 5);
          icon.drawPolyline(new int[]{9, 14, 14}, new int[]{1, 1, 6}, 3);
          icon.drawLine(14, 1, 7, 8);
        }
        case NETWORK -> {
          icon.drawRect(5, 1, 6, 4);
          icon.drawLine(8, 5, 8, 9);
          icon.drawLine(3, 9, 13, 9);
          icon.drawRect(1, 11, 4, 4);
          icon.drawRect(11, 11, 4, 4);
        }
        case PERFORMANCE -> {
          icon.drawArc(1, 3, 14, 14, 0, 180);
          icon.drawLine(1, 10, 15, 10);
          icon.drawLine(8, 10, 11, 6);
        }
        case TOOLS -> {
          icon.drawOval(2, 1, 7, 7);
          icon.drawLine(7, 7, 14, 14);
          icon.drawLine(5, 8, 11, 14);
          icon.drawLine(11, 14, 14, 14);
        }
        case UPDATES -> {
          icon.drawOval(1, 1, 14, 14);
          icon.drawPolyline(new int[]{5, 8, 11}, new int[]{7, 4, 7}, 3);
          icon.drawLine(8, 5, 8, 12);
        }
        case INSTALLATION -> {
          icon.drawRect(2, 5, 12, 9);
          icon.drawPolyline(new int[]{2, 4, 12, 14}, new int[]{5, 1, 1, 5}, 4);
          icon.drawLine(6, 9, 10, 9);
        }
        case ADVANCED -> {
          icon.drawPolyline(new int[]{5, 2, 5}, new int[]{5, 8, 11}, 3);
          icon.drawLine(9, 4, 7, 12);
          icon.drawPolyline(new int[]{11, 14, 11}, new int[]{5, 8, 11}, 3);
        }
        case COPY -> {
          icon.drawRoundRect(5, 5, 9, 10, 2, 2);
          icon.drawPolyline(new int[]{3, 1, 1, 9, 9}, new int[]{11, 11, 1, 1, 3}, 5);
        }
      }
    } finally {
      icon.dispose();
    }
  }
}
