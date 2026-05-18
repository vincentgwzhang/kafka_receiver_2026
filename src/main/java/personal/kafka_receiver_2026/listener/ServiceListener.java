package personal.kafka_receiver_2026.listener;

import jakarta.annotation.PostConstruct;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.stream.IntStream;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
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

    @Value("${spring.kafka.partition.count:5}")
    private int WORKER_COUNT;

    /**
     * worker queues
     */
    private final List<BlockingQueue<OrderDto>> queues = new ArrayList<>();

    /**
     * worker thread pool
     */
    private final List<Thread> workers = new ArrayList<>();

    @PostConstruct
    public void init() {

        for (int i = 0; i < WORKER_COUNT; i++) {
            queues.add(new LinkedBlockingQueue<>());
        }

        log.info("Queue initialized: size={}", queues.size());

        for (int i = 0; i < WORKER_COUNT; i++) {
            int workerId = i;
            Thread worker = Thread.ofVirtual()
                .name("order-worker-" + workerId)
                .start(() -> {
                    BlockingQueue<OrderDto> queue = queues.get(workerId);
                    log.info("Worker {} started", workerId);
                    while (true) {
                        try {
                            OrderDto order = queue.take();
                            process(order, workerId);
                        } catch (Exception e) {
                            log.error("Worker {} failed", workerId, e);
                        }
                    }
                });
            workers.add(worker);
        }
    }


    private void process(OrderDto order, int workerId) throws InterruptedException {
        log.info(
            """
            Processing:
            orderId={}
            worker={}
            thread={}
            """,
            order.getOrderId(),
            workerId,
            Thread.currentThread()
                .getName()
        );
        Thread.sleep(1000);
        log.info("Finished orderId={} worker={}", order.getOrderId(), workerId);
    }

    @KafkaListener(topics = "order-topic", groupId = "order-consumer-group")
    public void consume(ConsumerRecord<String, byte[]> record, Acknowledgment ack) {
        OrderDto order = jsonMapper.readValue(new String(record.value()), OrderDto.class);
        int orderId = order.getOrderId();
        int worker = Math.floorMod(orderId, WORKER_COUNT);
        queues.get(worker).offer(order);
        ack.acknowledge();
    }

}
