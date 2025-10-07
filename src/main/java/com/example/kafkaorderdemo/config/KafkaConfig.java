package com.example.kafkaorderdemo.config;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.AbstractMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.retrytopic.RetryTopicConfigurationSupport;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.kafka.transaction.KafkaTransactionManager;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.transaction.support.AbstractPlatformTransactionManager;
import com.example.kafkaorderdemo.model.Order;
import org.springframework.util.backoff.FixedBackOff;
import java.util.HashMap;
import java.util.Map;
@RequiredArgsConstructor
@EnableScheduling
@Configuration
@EnableKafka
public class KafkaConfig extends RetryTopicConfigurationSupport {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.consumer.group-id}")
    private String consumerGroupId;


    @Override
    protected void configureBlockingRetries(BlockingRetriesConfigurer blockingRetries) {
        blockingRetries
                .retryOn(Exception.class)
                .backOff(new FixedBackOff(5000, 2));
    }
//    // 创建订单主题
//    @Bean
//    public NewTopic orderTopic() {
//        Map<String, String> configs = new HashMap<>();
//        configs.put("retention.ms", "86400000");  // 保留1天
//
//        return TopicBuilder.name("order-topic")
//                .partitions(3)  // 3个分区
//                .replicas(1)    // 1个副本
//                .configs(configs)
//                .build();
//    }
    // 创建订单主题
    @Bean
    public NewTopic orderTopicDLQ() {
        Map<String, String> configs = new HashMap<>();
        configs.put("retention.ms", "86400000");  // 保留1天

        return TopicBuilder.name("order-topic-new.dlt")
                .partitions(3)  // 3个分区
                .replicas(1)    // 1个副本
                .configs(configs)
                .build();
    }


    // 创建订单确认主题
    @Bean
    public NewTopic orderConfirmationTopic() {
        return TopicBuilder.name("order-confirmation-topic")
                .partitions(2)
                .replicas(1)
                .build();
    }

    // 生产者配置
    @Bean
    public ProducerFactory<String, Order> orderProducerFactory() {
        Map<String, Object> configProps = new HashMap<>();
        configProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        configProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        configProps.put(ProducerConfig.ACKS_CONFIG, "all");  // 等待所有副本确认
        configProps.put(ProducerConfig.RETRIES_CONFIG, 3);   // 重试次数
        configProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);  // 开启幂等性
        configProps.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "order-service-transaction");  // 事务ID配置
        return new DefaultKafkaProducerFactory<>(configProps);
    }

    @Bean
    public KafkaTemplate<String, Order> kafkaTemplate() {
        return new KafkaTemplate<>(orderProducerFactory());
    }
//
//    @Bean("defaultRetryTopicKafkaTemplate")
//    public KafkaTemplate<String, Order> defaultRetryTopicKafkaTemplate(ProducerFactory<String, Order> producerFactory) {
//        KafkaTemplate<String, Order> template = new KafkaTemplate<>(producerFactory);
//        // 👇 关键：允许非事务发送
//        template.setAllowNonTransactional(true);
//        return template;
//    }
//    @Bean
//    public DeadLetterPublishingRecoverer deadLetterPublishingRecoverer(KafkaTemplate<String, Order> retryKafkaTemplate) {
//        return new DeadLetterPublishingRecoverer(retryKafkaTemplate);
//    }

    // 消费者配置
    @Bean
    public ConsumerFactory<String, Order> orderConsumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, consumerGroupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "com.example.kafkaorderdemo.model");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");  // 从最早的消息开始消费
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);  // 禁用自动提交
        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Order> kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, Order> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(orderConsumerFactory());
        factory.setBatchListener(false);
        factory.setReplyTemplate(kafkaTemplate());
        // 设置手动确认模式，使Acknowledgment可用
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        return factory;
    }

    // 事务管理器配置
    @Bean
    public KafkaTransactionManager<String, Order> kafkaTransactionManager() {
        KafkaTransactionManager<String, Order> transactionManager = new KafkaTransactionManager<>(orderProducerFactory());
        transactionManager.setTransactionSynchronization(AbstractPlatformTransactionManager.SYNCHRONIZATION_ON_ACTUAL_TRANSACTION);
        return transactionManager;
    }

}