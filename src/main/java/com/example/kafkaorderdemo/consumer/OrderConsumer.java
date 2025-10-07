package com.example.kafkaorderdemo.consumer;

import com.example.kafkaorderdemo.model.Order;
import com.example.kafkaorderdemo.service.OrderService;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.DltStrategy;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
@Slf4j
public class OrderConsumer {

    @Autowired
    private OrderService orderService;

    // 消费者组1：处理订单
        @RetryableTopic(
            attempts = "4",  // 总共尝试 4 次（1次原始 + 3次重试）
            backoff = @Backoff(delay = 1000, multiplier = 2.0), // 1s, 2s, 4s 重试
            dltTopicSuffix = ".dlt",  // 死信队列 Topic 名：order-topic.dlt
            include = {Exception.class}, // 重试所有异常类型,
            dltStrategy = DltStrategy.FAIL_ON_ERROR  // 处理失败时进入 DLQ
    )
    @KafkaListener(
            topics = "order-topic-new",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeOrderMessage(ConsumerRecord<String, Order> record, @org.springframework.messaging.handler.annotation.Payload(required = false) Object payload, Acknowledgment acknowledgment) {
        try {
            Order order = record.value();
            log.info("接收到订单消息: 订单ID={}, 主题={}, 分区={}, 偏移量={}",
                    order.getOrderId(),
                    record.topic(),
                    record.partition(),
                    record.offset());
            // 处理订单
            processOrder(order);

            //加限定 抛异常
            if (order.getCustomerName().equals("ex")) {
                throw new RuntimeException("订单处理异常");
            }
            acknowledgment.acknowledge();
            log.info("订单消息已确认消费: {}", order.getOrderId());
        } catch (Exception e) {
            log.error("处理订单消息失败: {}", e.getMessage(), e);
            throw e;
        }
    }

    @KafkaListener(topics = "order-topic.dlt", groupId = "${spring.kafka.consumer.group-id}")
    public void dltListener(ConsumerRecord<String, Order> record) {
        log.error("死信队列消息: {}", record.value());
    }

    // 消费者组2：订单确认
    @KafkaListener(
            topics = "order-confirmation-topic",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeOrderConfirmation(ConsumerRecord<String, Order> record, @org.springframework.messaging.handler.annotation.Payload(required = false) Object payload, Acknowledgment acknowledgment) {
        try {
            Order order = record.value();
            log.info("接收到订单确认消息: 订单ID={}", order.getOrderId());

            // 处理订单确认
            orderService.processOrderConfirmation(order);
            //加限定 抛异常
            if (order.getCustomerName().equals("ex")) {
                throw new RuntimeException("订单处理异常");
            }

            // 手动确认
            acknowledgment.acknowledge();
            log.info("订单确认消息已确认消费: {}", order.getOrderId());
        } catch (Exception e) {
            log.error("处理订单确认消息失败: {}", e.getMessage());
        }
    }

    // 订单处理逻辑
    private void processOrder(Order order) {
        try {
            log.info("开始处理订单: {}, 客户名称: {}, 总金额: {}",
                    order.getOrderId(),
                    order.getCustomerName(),
                    order.getTotalAmount());

            // 模拟订单处理时间
            Thread.sleep(1000);

            // 更新订单状态
            order.setStatus("PROCESSING");
            log.info("订单处理中: {}", order.getOrderId());

            // 模拟更多处理
            Thread.sleep(500);

            // 订单处理完成后，可以发布确认消息
            // orderService.publishOrderConfirmation(order);

        } catch (Exception e) {
            log.error("订单处理异常: {}", e.getMessage());
            order.setStatus("FAILED");
        }
    }
}