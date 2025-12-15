package personal.kafka_receiver_2026.listener;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;
import personal.kafka_receiver_2026.dto.OrderDto;
import tools.jackson.databind.json.JsonMapper;

@Service
@RequiredArgsConstructor
@Slf4j
public class ServiceListener {

    private final JsonMapper jsonMapper;

    @KafkaListener(topics = "order-topic", groupId = "order-consumer-group")
    public void consume(ConsumerRecord<String, byte[]> record, Acknowledgment ack) {
        Object order = jsonMapper.readValue(new String(record.value()), OrderDto.class);
        log.info("Received message: topic = {}, partition = {}, offset = {}, order = {}", record.topic(), record.partition(), record.offset(), order);
        ack.acknowledge();
    }

}
