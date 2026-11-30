package io.github.karthika04.tributary.client;

/**
 * The version of Tributary that is running, as recorded in the jar's manifest when it
 * was built (see the root build.gradle.kts). Both the broker and the CLI depend on the
 * client library, so they report the version of this jar.
 */
public final class TributaryVersion {

    private TributaryVersion() {
    }

    /** The version, such as {@code 1.0.0}, or {@code dev} when running from compiled classes. */
    public static String get() {
        String version = TributaryVersion.class.getPackage().getImplementationVersion();
        return version == null || version.isBlank() ? "dev" : version;
    }
}
