package com.eventpipeline.notification.service;

import com.eventpipeline.events.EventType;
import com.eventpipeline.events.OrderEvent;
import com.eventpipeline.events.OrderItem;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.stereotype.Service;

import java.util.List;

@Slf4j
@Service
@RequiredArgsConstructor
public class NotificationEmailService {

    private final JavaMailSender mailSender;

    @Value("${app.mail.from}")
    private String fromAddress;

    public void sendOrderNotification(OrderEvent event) {
        SimpleMailMessage message = new SimpleMailMessage();
        message.setFrom(fromAddress);
        message.setTo(event.customerEmail());

        if (event.eventType() == EventType.INVENTORY_RESERVED) {
            message.setSubject("Order Confirmed: " + event.orderId());
            message.setText(buildConfirmedBody(event));
        } else {
            message.setSubject("Order Cancelled: " + event.orderId());
            message.setText(buildCancelledBody(event));
        }

        mailSender.send(message);
        log.info("Sent {} email to {} for orderId={}",
                event.eventType(), event.customerEmail(), event.orderId());
    }

    private String buildConfirmedBody(OrderEvent event) {
        return "Your order " + event.orderId() + " has been confirmed!\n\n"
                + "Items:\n"
                + formatItems(event.items());
    }

    private String buildCancelledBody(OrderEvent event) {
        String reason = event.reason() != null ? event.reason() : "UNKNOWN";
        return "Your order " + event.orderId() + " could not be fulfilled and has been cancelled.\n"
                + "Reason: " + reason + "\n\n"
                + "Items:\n"
                + formatItems(event.items());
    }

    private String formatItems(List<OrderItem> items) {
        if (items == null || items.isEmpty()) {
            return "- (no items)";
        }
        StringBuilder builder = new StringBuilder();
        for (OrderItem item : items) {
            builder.append("- ")
                    .append(item.productId())
                    .append(" x")
                    .append(item.quantity())
                    .append('\n');
        }
        return builder.toString();
    }
}
