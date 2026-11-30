package fi.hsl.transitdata.eke_sink

import fi.hsl.transitdata.eke_sink.csv.CsvFile
import fi.hsl.transitdata.eke_sink.csv.CsvRow
import fi.hsl.transitdata.eke_sink.messages.ConnectionStatus
import fi.hsl.transitdata.eke_sink.messages.MqttHeader
import fi.hsl.transitdata.eke_sink.sink.Sink
import fi.hsl.transitdata.eke_sink.utils.DaemonThreadFactory
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import java.time.Instant
import java.time.ZoneId
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import mu.KotlinLogging
import org.apache.commons.codec.binary.Hex
import org.apache.pulsar.client.api.MessageId

private val log = KotlinLogging.logger {}

class CsvService(
    private val fileDirectory: Path,
    sink: Sink,
    private val msgAcknowledger: (MessageId) -> Unit,
    uploadAfterNotModified: Duration,
    tryUploadInterval: Duration =
        minOf(Duration.ofMinutes(5), uploadAfterNotModified.multipliedBy(2)),
) {
    companion object {
        private const val TOPIC_PREFIX = "eke/v1/sm5/"
        private const val MAX_WRITE_ATTEMPTS = 5
    }

    // Files currently being written to, keyed by train-hour. Only ever holds open files: a file is
    // removed from here before it is closed and handed to the uploader.
    private val csvFiles = ConcurrentHashMap<String, CsvFile>()

    // Closed files waiting to be uploaded. Accessed only from the single upload thread, so a failed
    // upload simply stays here and is retried on the next cycle.
    private val pendingUpload = mutableListOf<CsvFile>()

    private val executor = Executors.newSingleThreadScheduledExecutor(DaemonThreadFactory)

    init {
        executor.scheduleWithFixedDelay(
            {
                try {
                    // Detach files that are ready for upload before closing them, so that any
                    // writer
                    // racing on the same train-hour immediately gets a fresh file instead of a
                    // closed one.
                    val readyKeys =
                        csvFiles
                            .filterValues { csvFile ->
                                csvFile.getLastModifiedAgo() >= uploadAfterNotModified
                            }
                            .keys
                    for (key in readyKeys) {
                        csvFiles.remove(key)?.let { csvFile ->
                            csvFile.close()
                            pendingUpload.add(csvFile)
                        }
                    }

                    if (pendingUpload.isNotEmpty()) {
                        log.info {
                            "Uploading files to blob storage, number of files to upload: ${pendingUpload.size}"
                        }
                    }

                    val iterator = pendingUpload.iterator()
                    while (iterator.hasNext()) {
                        val csvFile = iterator.next()
                        try {
                            log.info { "Uploading ${csvFile.path} with ${sink::class.simpleName}" }
                            sink.upload(csvFile.path, csvFile.getTags())
                            log.info { "Uploaded ${csvFile.path}" }

                            val msgIds = csvFile.getMessageIds()
                            log.info {
                                "Acknowledging ${msgIds.size} messages which were written to ${csvFile.path}"
                            }
                            for (msgId in msgIds) {
                                msgAcknowledger(msgId)
                            }

                            deleteSafely(csvFile.path)
                            iterator.remove()
                        } catch (e: Exception) {
                            log.error(e) {
                                "Failed to upload ${csvFile.path} with ${sink::class.simpleName}"
                            }
                            // Keep the file in pendingUpload so it is retried on the next cycle
                        }
                    }
                } catch (e: Exception) {
                    // Guard the whole task: an uncaught exception would stop all future uploads and
                    // let the subscription backlog (and blob storage) grow unbounded.
                    log.error(e) { "Unexpected error in upload task" }
                }
            },
            tryUploadInterval.seconds,
            tryUploadInterval.seconds,
            TimeUnit.SECONDS,
        ) // TODO: allow changing these values
    }

    private fun getUnitNumber(topic: String): String {
        return topic.replace(TOPIC_PREFIX, "").split("/")[0]
    }

    private fun createCsvFile(fileNameBase: String, unitNumber: String): CsvFile {
        return CsvFile(fileDirectory.resolve("$fileNameBase.csv.gz"), unitNumber, CsvRow.CSV_HEADER)
    }

    fun writeToCsvFile(
        mqttTopic: String,
        mqttPayload: ByteArray,
        mqttReceivedAt: Instant?,
        messageId: MessageId,
    ) {
        if (mqttReceivedAt == null) {
            log.warn { "No MQTT received timestamp, cannot store message" }
            msgAcknowledger(messageId) // Ack invalid message so that we don't receive it again
            return
        }

        val mqttTimeUtc = mqttReceivedAt.atZone(ZoneId.of("UTC"))
        val localTime =
            mqttTimeUtc.withZoneSameInstant(ZoneId.of("Europe/Helsinki")).toLocalDateTime()

        val csvRow =
            if (mqttTopic.endsWith("connectionStatus")) {
                val connectionStatus = ConnectionStatus.parseConnectionStatus(mqttPayload)

                if (connectionStatus == null) {
                    log.warn {
                        "Failed to parse connection status message, topic: $mqttTopic, payload: ${mqttPayload.decodeToString()}"
                    }
                    msgAcknowledger(
                        messageId
                    ) // Ack invalid message so that we don't receive it again
                    return
                }

                CsvRow.create(mqttTopic, mqttTimeUtc, connectionStatus)
            } else {
                val mqttHeader =
                    try {
                        MqttHeader.parseFromByteArray(mqttPayload)
                    } catch (e: Exception) {
                        log.warn(e) {
                            "Failed to parse MQTT header, topic: $mqttTopic, dropping message"
                        }
                        msgAcknowledger(
                            messageId
                        ) // Ack unparseable message so it doesn't block the subscription
                        return
                    }
                val rawData = Hex.encodeHexString(mqttPayload)

                CsvRow.create(mqttTopic, mqttTimeUtc, mqttHeader, rawData)
            }

        val unitNumber = getUnitNumber(mqttTopic)
        val fileNameBase = formatCsvFileName(localTime, unitNumber)

        var attempts = 0
        while (true) {
            val csvFile =
                csvFiles.computeIfAbsent(fileNameBase) { createCsvFile(fileNameBase, unitNumber) }
            if (csvFile.writeRow(csvRow, messageId)) {
                return
            }
            // The file was closed by the uploader between lookup and write. Drop the stale
            // reference
            // if it is still mapped and retry with a fresh file.
            csvFiles.remove(fileNameBase, csvFile)
            if (++attempts >= MAX_WRITE_ATTEMPTS) {
                throw IllegalStateException(
                    "Failed to write row for $fileNameBase after $attempts attempts"
                )
            }
        }
    }

    /**
     * Deletes file at the specified path without throwing any exceptions. If the file cannot be
     * deleted for some reason, the behaviour of this function is unspecified
     */
    private fun deleteSafely(path: Path) {
        try {
            Files.deleteIfExists(path)
        } catch (e: Exception) {
            // TODO: swallowing exception can cause the disk to be filled up. Maybe add timer to
            // delete files that have not been modified in a long time?
            log.warn(e) { "Failed to delete file $path" }
        }
    }
}
