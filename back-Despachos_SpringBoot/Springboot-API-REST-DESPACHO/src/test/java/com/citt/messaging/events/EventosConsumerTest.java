package com.citt.messaging.events;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

import java.io.IOException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import com.rabbitmq.client.Channel;

/**
 * Verifica la decision (ACK o DLQ) de los consumidores de envios y notificaciones.
 * No necesita RabbitMQ: el canal es un mock (Mockito), igual que en OrderConsumerTest.
 */
@ExtendWith(MockitoExtension.class)
class EventosConsumerTest {

    private static final long TAG = 11L;
    private static final String ENVIO = "Envio: venta 1 | Direccion: Calle Falsa 123 | Monto: 1000";
    private static final String NOTIFICACION = "Notificacion: venta 1 registrada | Monto: 1000";

    @Mock
    private Channel channel;

    private final EventosConsumer consumer = new EventosConsumer();

    @Test
    void envioValidoHaceAck() throws IOException {
        consumer.processShipment(ENVIO, channel, TAG);

        verify(channel).basicAck(TAG, false);
        verifyNoMoreInteractions(channel);
    }

    @Test
    void envioInvalidoVaALaDlqSinReencolar() throws IOException {
        consumer.processShipment("mensaje basura", channel, TAG);

        verify(channel).basicNack(TAG, false, false);
        verifyNoMoreInteractions(channel);
    }

    @Test
    void envioNuloVaALaDlq() throws IOException {
        consumer.processShipment(null, channel, TAG);

        verify(channel).basicNack(TAG, false, false);
        verifyNoMoreInteractions(channel);
    }

    @Test
    void notificacionValidaHaceAck() throws IOException {
        consumer.processNotification(NOTIFICACION, channel, TAG);

        verify(channel).basicAck(TAG, false);
        verifyNoMoreInteractions(channel);
    }

    @Test
    void notificacionInvalidaVaALaDlqSinReencolar() throws IOException {
        consumer.processNotification("mensaje basura", channel, TAG);

        verify(channel).basicNack(TAG, false, false);
        verifyNoMoreInteractions(channel);
    }

    @Test
    void consumidorDeDlqDeEnviosRegistraYHaceAck() throws IOException {
        consumer.processShipmentsDLQ(ENVIO, channel, TAG);

        verify(channel).basicAck(TAG, false);
        verifyNoMoreInteractions(channel);
    }

    @Test
    void consumidorDeDlqDeNotificacionesRegistraYHaceAck() throws IOException {
        consumer.processNotificationsDLQ(NOTIFICACION, channel, TAG);

        verify(channel).basicAck(TAG, false);
        verifyNoMoreInteractions(channel);
    }
}
