package com.example.kafkaorderdemo.service;

import com.example.kafkaorderdemo.model.Order;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.util.concurrent.ListenableFuture;
import org.springframework.util.concurrent.ListenableFutureCallback;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import javax.annotation.Resource;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

@Service
@Slf4j
public class OrderService {

    private static final String ORDER_TOPIC = "order-topic-new";
    private static final String ORDER_CONFIRMATION_TOPIC = "order-confirmation-topic";

    @Resource(name="kafkaTemplate")
    private KafkaTemplate<String, Order> kafkaTemplate;

    // 存储订单状态的临时存储
    private Map<String, String> orderStatusMap = new HashMap<>();

    // 创建订单（带事务）
    @Transactional(rollbackFor = Exception.class)
    public void createOrder(Order order) {
        try {
            log.info("开始处理订单: {}", order.getOrderId());
            
            // 构建消息，包含分区键信息
            String partitionKey = order.getTableNumber() != null ? order.getTableNumber() : "default";
            Message<Order> message = MessageBuilder
                    .withPayload(order)
                    .setHeader(KafkaHeaders.TOPIC, ORDER_TOPIC)
                    .setHeader(KafkaHeaders.MESSAGE_KEY, partitionKey)
                    .build();
            
            // 发送订单消息到Kafka
            ListenableFuture<SendResult<String, Order>> future = kafkaTemplate.send(message);
            future.addCallback(new ListenableFutureCallback<SendResult<String, Order>>() {
                @Override
                public void onSuccess(SendResult<String, Order> result) {
                    RecordMetadata metadata = result.getRecordMetadata();
                    log.info("订单消息发送成功: 主题={}, 分区={}, 偏移量={}",
                            metadata.topic(), metadata.partition(), metadata.offset());
                    orderStatusMap.put(order.getOrderId(), "SENT_TO_KAFKA");
                }
                
                @Override
                public void onFailure(Throwable ex) {
                    log.error("订单消息发送失败: {}", ex.getMessage());
                }
            });
            
            // 模拟数据库操作
            // saveOrderToDatabase(order);
            
            log.info("订单处理完成: {}", order.getOrderId());
        } catch (Exception e) {
            log.error("订单处理异常: {}", e.getMessage(), e);
            throw e;  // 抛出异常以触发事务回滚
        }
    }

    // 处理订单确认
    public void processOrderConfirmation(Order order) {
        try {
            log.info("处理订单确认: {}", order.getOrderId());
            order.setStatus("CONFIRMED");
            orderStatusMap.put(order.getOrderId(), "CONFIRMED");
            
            // 记录订单确认信息
            log.info("订单已确认: {}, 总价: {}", order.getOrderId(), order.getTotalAmount());
        } catch (Exception e) {
            log.error("订单确认处理异常: {}", e.getMessage());
        }
    }

    // 获取订单状态
    public String getOrderStatus(String orderId) {
        return orderStatusMap.getOrDefault(orderId, "订单不存在或状态未知");
    }

    // 模拟保存订单到数据库
    private void saveOrderToDatabase(Order order) {
        log.info("保存订单到数据库: {}", order.getOrderId());
        // 实际项目中这里会有数据库操作
    }
}