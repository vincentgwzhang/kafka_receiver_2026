package personal.kafka_receiver_2026.listener;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import personal.kafka_receiver_2026.dto.OrderDto;
import tools.jackson.databind.json.JsonMapper;

import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

@SpringBootTest
@EmbeddedKafka(partitions = 1, topics = ServiceListenerKafkaIT.ORDER_TOPIC)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@TestPropertySource(properties = "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}")
class ServiceListenerKafkaIT {

    static final String ORDER_TOPIC = "order-topic";

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

    @Autowired
    private JsonMapper jsonMapper;

    @MockitoSpyBean
    private ServiceListener serviceListener;

    @Autowired
    private KafkaListenerEndpointRegistry listenerRegistry;

    private DefaultKafkaProducerFactory<String, byte[]> producerFactory;

    private KafkaTemplate<String, byte[]> kafkaTemplate;

    @BeforeEach
    void setUp() {
        Map<String, Object> producerProps = KafkaTestUtils.producerProps(embeddedKafka);
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        producerFactory = new DefaultKafkaProducerFactory<>(producerProps);
        kafkaTemplate = new KafkaTemplate<>(producerFactory);
    }

    @AfterEach
    void tearDown() {
        listenerRegistry.getListenerContainers().forEach(container -> {
            if (container.isRunning()) {
                container.stop();
            }
        });
        if (kafkaTemplate != null) {
            kafkaTemplate.destroy();
        }
        if (producerFactory != null) {
            producerFactory.destroy();
        }
    }

    @Test
    void consumesOrderMessage() throws Exception {
        OrderDto order = new OrderDto();
        order.setOrderId(42);
        order.setCustomerName("Alice");
        byte[] payload = jsonMapper.writeValueAsBytes(order);

        kafkaTemplate.send(ORDER_TOPIC, payload).get(10, TimeUnit.SECONDS);

        ArgumentCaptor<ConsumerRecord<String, byte[]>> recordCaptor = ArgumentCaptor.forClass(ConsumerRecord.class);
        verify(serviceListener, timeout(15_000).times(1))
                .consume(recordCaptor.capture(), any(Acknowledgment.class));

        OrderDto received = jsonMapper.readValue(recordCaptor.getValue().value(), OrderDto.class);
        assertThat(received.getOrderId()).isEqualTo(42);
        assertThat(received.getCustomerName()).isEqualTo("Alice");
        assertThat(recordCaptor.getValue().topic()).isEqualTo(ORDER_TOPIC);
    }
}
