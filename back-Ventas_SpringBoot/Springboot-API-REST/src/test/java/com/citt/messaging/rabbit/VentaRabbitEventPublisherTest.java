package com.citt.messaging.rabbit;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import java.time.LocalDate;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

import com.citt.persistence.entity.Venta;

/**
 * Verifica que cada venta registrada publique su envio y su notificacion en el exchange topic,
 * y que un RabbitMQ caido no rompa el guardado de la venta. No necesita RabbitMQ: el RabbitTemplate es un mock.
 */
@ExtendWith(MockitoExtension.class)
class VentaRabbitEventPublisherTest {

    @Mock
    private RabbitTemplate rabbitTemplate;

    @InjectMocks
    private VentaRabbitEventPublisher publisher;

    private Venta ventaConId() {
        return Venta.builder()
                .idVenta(5L)
                .direccionCompra("Calle Falsa 123")
                .valorCompra(1000)
                .fechaCompra(LocalDate.of(2026, 11, 29))
                .despachoGenerado(false)
                .build();
    }

    @Test
    void ventaGuardadaPublicaEnvioYNotificacionEnElExchangeTopic() {
        publisher.publicarVentaRegistrada(ventaConId());

        verify(rabbitTemplate).convertAndSend(
                eq(VentaRabbitEventPublisher.EVENTS_EXCHANGE),
                eq(VentaRabbitEventPublisher.SHIPMENT_ROUTING_KEY),
                anyString());
        verify(rabbitTemplate).convertAndSend(
                eq(VentaRabbitEventPublisher.EVENTS_EXCHANGE),
                eq(VentaRabbitEventPublisher.NOTIFICATION_ROUTING_KEY),
                anyString());
    }

    @Test
    void ventaSinIdNoPublicaNada() {
        publisher.publicarVentaRegistrada(new Venta());

        verifyNoInteractions(rabbitTemplate);
    }

    @Test
    void rabbitCaidoNoLanzaExcepcion() {
        doThrow(new RuntimeException("RabbitMQ caido"))
                .when(rabbitTemplate).convertAndSend(anyString(), anyString(), anyString());

        assertDoesNotThrow(() -> publisher.publicarVentaRegistrada(ventaConId()));
    }
}
