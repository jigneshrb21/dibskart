package com.dibskart.notification;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
class SimulatedNotificationSender implements NotificationSender {

    private static final Logger log = LoggerFactory.getLogger(SimulatedNotificationSender.class);

    @Override
    public void send(NotificationMessage message) {
        log.info("Simulated notification delivery eventId={} notificationId={} userId={} orderId={} type={}",
                message.eventId(),
                message.notificationId(),
                message.userId(),
                message.orderId(),
                message.type());
    }
}
