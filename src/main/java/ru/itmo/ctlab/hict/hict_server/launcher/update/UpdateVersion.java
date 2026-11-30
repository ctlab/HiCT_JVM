package ru.itmo.ctlab.hict.hict_server.launcher.update;

import java.util.regex.Pattern;

record UpdateVersion(int major, int minor, int patch) implements Comparable<UpdateVersion> {
  private static final Pattern SYNTAX = Pattern.compile(
    "(0|[1-9][0-9]{0,8})\\.(0|[1-9][0-9]{0,8})\\.(0|[1-9][0-9]{0,8})(?:[-.+][A-Za-z0-9._+-]+)?");

  static UpdateVersion parse(String value) {
    if (value == null || value.length() > 120) throw new IllegalArgumentException("Invalid HiCT version");
    var parts = SYNTAX.matcher(value);
    if (!parts.matches()) throw new IllegalArgumentException("Invalid HiCT version");
    return new UpdateVersion(Integer.parseInt(parts.group(1)), Integer.parseInt(parts.group(2)),
      Integer.parseInt(parts.group(3)));
  }

  @Override
  public int compareTo(UpdateVersion other) {
    int majorOrder = Integer.compare(major, other.major);
    if (majorOrder != 0) return majorOrder;
    int minorOrder = Integer.compare(minor, other.minor);
    return minorOrder != 0 ? minorOrder : Integer.compare(patch, other.patch);
  }
}
