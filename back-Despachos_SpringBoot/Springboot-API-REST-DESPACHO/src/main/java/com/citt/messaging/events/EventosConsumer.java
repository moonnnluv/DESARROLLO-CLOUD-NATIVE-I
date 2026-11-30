package com.citt.messaging.events;

import java.io.IOException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

import com.rabbitmq.client.Channel;

/**
 * Consumidores de las dos colas de eventos que llegan por el exchange topic "events.topic":
 *
 *   shipments.queue       solicitudes de envio  (routing key shipment.*)       DLQ: shipments.dlq
 *   notifications.queue   avisos al cliente     (routing key notification.#)   DLQ: notifications.dlq
 *
 * Las colas, sus DLX y DLQ las crea docker/rabbitmq-cluster/definitions.json (Despachos solo las consume).
 *
 * Todos los listeners usan confirmacion MANUAL, asi que cada mensaje termina con una decision explicita:
 *
 *   ACK          el mensaje tiene el formato esperado: basicAck, sale de la cola.
 *   DEAD_LETTER  formato invalido: basicNack con requeue=false y RabbitMQ lo deriva al DLX de la cola,
 *                que lo enruta a su DLQ. (Un mensaje que expira por TTL de 30 s tambien termina en la DLQ.)
 *
 * Los listeners de las DLQ dejan el registro en los logs y confirman, igual que OrderConsumer.
 */
@Service
public class EventosConsumer {

    private static final Logger log = LoggerFactory.getLogger(EventosConsumer.class);

    public static final String SHIPMENTS_QUEUE = "shipments.queue";
    public static final String SHIPMENTS_DLQ = "shipments.dlq";
    public static final String NOTIFICATIONS_QUEUE = "notifications.queue";
    public static final String NOTIFICATIONS_DLQ = "notifications.dlq";

    static final String SHIPMENT_PREFIX = "Envio:";
    static final String NOTIFICATION_PREFIX = "Notificacion:";

    @RabbitListener(queues = SHIPMENTS_QUEUE, ackMode = "MANUAL")
    public void processShipment(
            String message,
            Channel channel,
            @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) throws IOException {

        resolve(message, SHIPMENT_PREFIX, "envio", channel, deliveryTag);
    }

    @RabbitListener(queues = NOTIFICATIONS_QUEUE, ackMode = "MANUAL")
    public void processNotification(
            String message,
            Channel channel,
            @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) throws IOException {

        resolve(message, NOTIFICATION_PREFIX, "notificacion", channel, deliveryTag);
    }

    @RabbitListener(queues = SHIPMENTS_DLQ, ackMode = "MANUAL")
    public void processShipmentsDLQ(
            String message,
            Channel channel,
            @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) throws IOException {

        log.warn("MENSAJE EN CUARENTENA (shipments.dlq): {}", message);
        channel.basicAck(deliveryTag, false);
    }

    @RabbitListener(queues = NOTIFICATIONS_DLQ, ackMode = "MANUAL")
    public void processNotificationsDLQ(
            String message,
            Channel channel,
            @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) throws IOException {

        log.warn("MENSAJE EN CUARENTENA (notifications.dlq): {}", message);
        channel.basicAck(deliveryTag, false);
    }

    /** Decide ACK o DLQ segun el formato del mensaje. Es la unica logica de negocio de estas colas. */
    private void resolve(String message, String prefix, String tipo, Channel channel, long deliveryTag)
            throws IOException {

        if (message != null && message.startsWith(prefix)) {
            log.info("Recibido {}: {}", tipo, message);
            channel.basicAck(deliveryTag, false);
        } else {
            log.error("Formato de {} invalido, se envia a la DLQ: {}", tipo, message);
            channel.basicNack(deliveryTag, false, false);
        }
    }
}
