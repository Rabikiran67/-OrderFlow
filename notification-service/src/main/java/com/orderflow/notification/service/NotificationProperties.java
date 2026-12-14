package com.orderflow.notification.service;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** @param from sender address of all emails */
@ConfigurationProperties("orderflow.notification")
public record NotificationProperties(@DefaultValue("OrderFlow <orders@orderflow.local>") String from) {
}
