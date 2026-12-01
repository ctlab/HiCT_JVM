package ru.itmo.ctlab.hict.hict_library.nativeprocessing;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

@Isolated("The test scopes the simulated platform properties")
class NativeCpuFeaturesTest {
  @Test
  void appleSiliconSelectsTheBundledPortableBaseline() {
    String os = System.getProperty("os.name");
    String arch = System.getProperty("os.arch");
    try {
      System.setProperty("os.name", "Mac OS X");
      for (String appleArch : List.of("aarch64", "arm64")) {
        System.setProperty("os.arch", appleArch);
        assertFalse(NativeCpuFeatures.supportsSse2Core());
        assertTrue(NativeCpuFeatures.supportsNativeBaseline());
        assertEquals(List.of("generic"), NativeCpuFeatures.preferredNativeVariantOrder("auto"));
        assertEquals(List.of("generic"), NativeCpuFeatures.preferredNativeVariantOrder("avx512"));
      }
    } finally {
      System.setProperty("os.name", os);
      System.setProperty("os.arch", arch);
    }
  }
}
