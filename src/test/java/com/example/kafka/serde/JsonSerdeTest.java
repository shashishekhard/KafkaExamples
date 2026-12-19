package com.example.kafka.serde;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class JsonSerdeTest {

    private final JsonSerde<OrderEvent> serde = new JsonSerde<>(OrderEvent.class);

    @Test
    void roundTripSerializesAndDeserializesOrderEvent() {
        OrderEvent original = new OrderEvent("ord-42", "cust-7", new BigDecimal("89.50"), "PAID");

        byte[] payload = serde.serializer().serialize("order-events", original);
        OrderEvent decoded = serde.deserializer().deserialize("order-events", payload);

        assertEquals(original, decoded);
    }

    @Test
    void handlesNullAndEmptyInputsGracefully() {
        assertNull(serde.serializer().serialize("order-events", null));
        assertNull(serde.deserializer().deserialize("order-events", null));
        assertNull(serde.deserializer().deserialize("order-events", new byte[0]));
    }
}
