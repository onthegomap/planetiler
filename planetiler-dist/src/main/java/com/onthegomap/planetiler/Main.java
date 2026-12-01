package com.onthegomap.planetiler;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;

/**
 * Main entry-point for executable jar and container distributions of Planetiler: checks the Java version, then runs
 * {@link PlanetilerCli}.
 * <p>
 * This class gets compiled for Java 8 (see this module's {@code pom.xml}), so that older Java versions can load it and
 * say which version planetiler needs, instead of failing with an {@link UnsupportedClassVersionError}.
 */
public class Main {

  private static final int REQUIRED_JAVA_VERSION = 25;

  private Main() {}

  public static void main(String[] args) throws Throwable {
    int version = javaVersion();
    if (version < REQUIRED_JAVA_VERSION) {
      System.out.println("You are using Java " + version + " but Planetiler requires " + REQUIRED_JAVA_VERSION +
        " or later. Install a newer Java (ie. from https://adoptium.net) or see" +
        " https://github.com/onthegomap/planetiler#install for other ways to run planetiler.");
      System.exit(1);
    }
    // Referencing PlanetilerCli directly would need Java 25 to compile and load this class.
    MethodHandles.publicLookup()
      .findStatic(Class.forName("com.onthegomap.planetiler.PlanetilerCli"), "main",
        MethodType.methodType(void.class, String[].class))
      .invokeExact(args);
  }

  private static int javaVersion() {
    // "1.8" for Java 8, then "9", "10", ...
    String version = System.getProperty("java.specification.version");
    return Integer.parseInt(version.startsWith("1.") ? version.substring(2) : version);
  }
}
