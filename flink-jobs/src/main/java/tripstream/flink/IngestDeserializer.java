package tripstream.flink;

import java.io.IOException;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import tripstream.events.TripEvent;

/** Registry-encoded Avro values, tagged with the partition they were read from. */
final class IngestDeserializer implements KafkaRecordDeserializationSchema<Ingested> {
  private final ConfluentRegistryAvroDeserializationSchema<TripEvent> avro;

  IngestDeserializer(String registryUrl) {
    avro = ConfluentRegistryAvroDeserializationSchema.forSpecific(TripEvent.class, registryUrl);
  }

  @Override
  public void open(DeserializationSchema.InitializationContext ctx) throws Exception {
    avro.open(ctx);
  }

  @Override
  public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<Ingested> out)
      throws IOException {
    out.collect(new Ingested(record.partition(), avro.deserialize(record.value()), false));
  }

  @Override
  public TypeInformation<Ingested> getProducedType() {
    return TypeInformation.of(Ingested.class);
  }
}
