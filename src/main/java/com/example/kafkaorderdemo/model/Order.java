package com.example.kafkaorderdemo.model;

import lombok.Data;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;

@Data
public class Order {
    private String orderId;
    private String customerName;
    private List<MenuItem> items;
    private double totalAmount;
    private String status;
    private LocalDateTime orderTime;
    private String tableNumber;

    public Order() {
        this.orderId = UUID.randomUUID().toString();
        this.orderTime = LocalDateTime.now();
        this.status = "PENDING";
    }

    @Data
    public static class MenuItem {
        private String itemId;
        private String name;
        private double price;
        private int quantity;

        // 无参构造函数，用于JSON反序列化
        public MenuItem() {
        }
        
        public MenuItem(String itemId, String name, double price, int quantity) {
            this.itemId = itemId;
            this.name = name;
            this.price = price;
            this.quantity = quantity;
        }
    }

    public void calculateTotal() {
        this.totalAmount = items.stream()
                .mapToDouble(item -> item.getPrice() * item.getQuantity())
                .sum();
    }
}