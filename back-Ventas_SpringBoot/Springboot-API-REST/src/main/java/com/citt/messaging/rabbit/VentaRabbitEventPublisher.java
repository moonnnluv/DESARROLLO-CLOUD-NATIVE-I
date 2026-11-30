package com.citt.messaging.rabbit;

import com.citt.persistence.entity.Venta;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;

/**
 * Publica en RabbitMQ los eventos de una venta registrada, usando el exchange de tipo TOPIC
 * "events.topic" (patron Publisher/Subscriber con enrutamiento por clave).
 *
 * Por cada venta se publican dos mensajes, que llegan a colas distintas segun su routing key:
 *
 *   shipment.requested   ->  binding "shipment.*"       ->  shipments.queue      (solicitud de envio)
 *   notification.venta   ->  binding "notification.#"   ->  notifications.queue  (aviso al cliente)
 *
 * El exchange, las colas, sus DLX/DLQ y los bindings los crea docker/rabbitmq-cluster/definitions.json,
 * por eso esta clase NO declara nada: solo publica.
 *
 * La publicacion es "best effort": si RabbitMQ no responde, se registra el error pero la venta ya
 * guardada en la base de datos NO se pierde ni se revierte (igual que VentaEventPublisher con Kafka).
 */
@Component
public class VentaRabbitEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(VentaRabbitEventPublisher.class);

    public static final String EVENTS_EXCHANGE = "events.topic";
    public static final String SHIPMENT_ROUTING_KEY = "shipment.requested";
    public static final String NOTIFICATION_ROUTING_KEY = "notification.venta";

    private final RabbitTemplate rabbitTemplate;

    public VentaRabbitEventPublisher(RabbitTemplate rabbitTemplate) {
        this.rabbitTemplate = rabbitTemplate;
    }

    public void publicarVentaRegistrada(Venta venta) {
        if (venta == null || venta.getIdVenta() == null) {
            return;
        }

        String envio = "Envio: venta " + venta.getIdVenta()
                + " | Direccion: " + venta.getDireccionCompra()
                + " | Monto: " + venta.getValorCompra();
        String notificacion = "Notificacion: venta " + venta.getIdVenta()
                + " registrada | Monto: " + venta.getValorCompra();

        try {
            rabbitTemplate.convertAndSend(EVENTS_EXCHANGE, SHIPMENT_ROUTING_KEY, envio);
            rabbitTemplate.convertAndSend(EVENTS_EXCHANGE, NOTIFICATION_ROUTING_KEY, notificacion);
            log.info("Venta {} publicada en {} (envio y notificacion)", venta.getIdVenta(), EVENTS_EXCHANGE);
        } catch (Exception e) {
            log.error("RabbitMQ no disponible, los eventos de la venta {} no se publicaron", venta.getIdVenta(), e);
        }
    }
}
