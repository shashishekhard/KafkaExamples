package com.example.kafka.serde;

import java.math.BigDecimal;

public record OrderEvent(String orderId, String customerId, BigDecimal amount, String status) {
}
