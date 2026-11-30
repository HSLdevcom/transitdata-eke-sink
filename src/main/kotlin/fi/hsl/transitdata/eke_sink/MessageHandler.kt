package fi.hsl.transitdata.eke_sink

import com.google.protobuf.InvalidProtocolBufferException
import fi.hsl.common.metrics.PipelineMetrics
import fi.hsl.common.mqtt.proto.Mqtt
import fi.hsl.common.pulsar.IMessageHandler
import fi.hsl.common.transitdata.TransitdataProperties
import java.time.*
import mu.KotlinLogging
import org.apache.pulsar.client.api.Message
import org.apache.pulsar.client.api.MessageId

private const val LOG_THRESHOLD = 10000

class MessageHandler(
    private val csvService: CsvService,
    private val msgAcknowledger: (MessageId) -> Unit,
) : IMessageHandler {
    private val log = KotlinLogging.logger {}

    private var handledMessages = 0

    override fun handleMessage(received: Message<Any>) {
        try {
            val data: ByteArray = received.data
            // Time when the MQTT message was received (nullable because older versions of
            // mqtt-pulsar-gateway don't support this)
            val mqttTimestamp =
                received.properties[TransitdataProperties.KEY_SOURCE_MESSAGE_TIMESTAMP_MS]
                    ?.toLong()
                    ?.let { epochMilli -> Instant.ofEpochMilli(epochMilli) }

            val raw =
                try {
                    Mqtt.RawMessage.parseFrom(data)
                } catch (e: InvalidProtocolBufferException) {
                    log.warn(e) { "Failed to parse RawMessage, dropping message" }
                    msgAcknowledger(received.messageId) // Ack so it doesn't block the subscription
                    return
                }
            val rawPayload = raw.payload.toByteArray()

            csvService.writeToCsvFile(raw.topic, rawPayload, mqttTimestamp, received.messageId)

            PipelineMetrics.observeLatencyFromSource("eke", received)

            if (++handledMessages == LOG_THRESHOLD) {
                log.info(
                    "Handled $LOG_THRESHOLD messages. Free memory: ${Runtime.getRuntime().freeMemory() / 1024 / 1024}MB"
                )
                handledMessages = 0
            }
        } catch (e: Exception) {
            log.error("Exception while handling message", e)
        }
    }
}
