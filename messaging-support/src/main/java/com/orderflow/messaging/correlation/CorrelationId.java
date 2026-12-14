package com.orderflow.messaging.correlation;

import java.util.regex.Pattern;
import org.slf4j.MDC;

/** Access to the correlation id of the current request or message, stored in the logging MDC. */
public final class CorrelationId {

    /** MDC key; the log pattern prints it. */
    public static final String MDC_KEY = "correlationId";

    /** Only short, header-safe ids are accepted from outside, so nobody can inject text into logs. */
    private static final Pattern VALID = Pattern.compile("[A-Za-z0-9._-]{1,64}");

    private CorrelationId() {
    }

    public static String current() {
        return MDC.get(MDC_KEY);
    }

    public static boolean isValid(String value) {
        return value != null && VALID.matcher(value).matches();
    }

    public static void set(String value) {
        if (isValid(value)) {
            MDC.put(MDC_KEY, value);
        } else {
            MDC.remove(MDC_KEY);
        }
    }

    public static void clear() {
        MDC.remove(MDC_KEY);
    }
}
