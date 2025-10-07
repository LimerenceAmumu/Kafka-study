package com.example.kafkaorderdemo.service;

import com.example.kafkaorderdemo.model.Order;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@EmbeddedKafka(partitions = 3, brokerProperties = {"listeners=PLAINTEXT://localhost:9092", "port=9092"})
@ActiveProfiles("test")
@DirtiesContext  // 测试结束后重置上下文
public class OrderServiceTest {

    @Autowired
    private OrderService orderService;

    @Test
    public void testCreateOrder() throws Exception {
        // 创建订单
        Order order = new Order();
        order.setCustomerName("测试用户");
        order.setTableNumber("T001");
        
        // 添加订单项
        List<Order.MenuItem> items = new ArrayList<>();
        items.add(new Order.MenuItem("1", "宫保鸡丁", 38.00, 1));
        items.add(new Order.MenuItem("2", "麻婆豆腐", 22.00, 1));
        order.setItems(items);
        
        // 计算总价
        order.calculateTotal();
        
        // 调用服务方法
        orderService.createOrder(order);
        
        // 等待消息处理
        TimeUnit.SECONDS.sleep(2);
        
        // 验证订单状态
        String status = orderService.getOrderStatus(order.getOrderId());
        assertThat(status).isEqualTo("SENT_TO_KAFKA");
        
        // 验证订单总价
        assertThat(order.getTotalAmount()).isEqualTo(60.00);
    }

    @Test
    public void testProcessOrderConfirmation() {
        // 创建订单
        Order order = new Order();
        order.setOrderId("test-order-001");
        order.setStatus("PENDING");
        
        // 处理订单确认
        orderService.processOrderConfirmation(order);
        
        // 验证订单状态已更新
        String status = orderService.getOrderStatus("test-order-001");
        assertThat(status).isEqualTo("CONFIRMED");
        assertThat(order.getStatus()).isEqualTo("CONFIRMED");
    }

    @Test
    public void testGetOrderStatus() {
        // 测试查询不存在的订单
        String status = orderService.getOrderStatus("non-existent-order");
        assertThat(status).isEqualTo("订单不存在或状态未知");
        
        // 创建订单并设置状态
        Order order = new Order();
        order.setCustomerName("测试用户");
        orderService.createOrder(order);
        
        // 验证可以获取到订单状态
        String validStatus = orderService.getOrderStatus(order.getOrderId());
        assertThat(validStatus).isNotEqualTo("订单不存在或状态未知");
    }
}