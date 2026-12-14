package com.orderflow.notification.domain;

public enum NotificationStatus {
    SENT,
    /** The email could never be delivered (for example an invalid address); not retried. */
    FAILED
}
