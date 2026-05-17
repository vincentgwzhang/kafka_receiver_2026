package personal.kafka_receiver_2026;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(properties = "spring.kafka.listener.auto-startup=false")
class KafkaReceiver2026ApplicationTests {

    @Test
    void contextLoads() {
    }

}
