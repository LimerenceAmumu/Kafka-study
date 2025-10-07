package com.example.kafkaorderdemo.controller;

import com.example.kafkaorderdemo.model.Order;
import com.example.kafkaorderdemo.service.OrderService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.support.RedirectAttributes;

import java.util.ArrayList;
import java.util.List;

@Controller
@RequestMapping("/orders")
@Slf4j
public class OrderController {

    @Autowired
    private OrderService orderService;

    // 显示订单表单
    @GetMapping("/create")
    public String showOrderForm(Model model) {
        model.addAttribute("order", new Order());
        log.info("显示订单创建表单");
        return "order-form";
    }

    // 提交订单
    @PostMapping("/submit")
    public String submitOrder(
            @RequestParam("customerName") String customerName,
            @RequestParam("tableNumber") String tableNumber,
            @RequestParam("item1Quantity") int item1Quantity,
            @RequestParam("item2Quantity") int item2Quantity,
            @RequestParam("item3Quantity") int item3Quantity,
            @RequestParam("item4Quantity") int item4Quantity,
            @RequestParam("item5Quantity") int item5Quantity,
            RedirectAttributes redirectAttributes) {
        try {
            log.info("接收到订单请求: 客户={}, 桌号={}", customerName, tableNumber);
            
            // 创建订单对象
            Order order = new Order();
            order.setCustomerName(customerName);
            order.setTableNumber(tableNumber);
            
            // 添加订单项
            List<Order.MenuItem> items = new ArrayList<>();
            if (item1Quantity > 0) items.add(new Order.MenuItem("1", "宫保鸡丁", 38.00, item1Quantity));
            if (item2Quantity > 0) items.add(new Order.MenuItem("2", "麻婆豆腐", 22.00, item2Quantity));
            if (item3Quantity > 0) items.add(new Order.MenuItem("3", "水煮鱼", 68.00, item3Quantity));
            if (item4Quantity > 0) items.add(new Order.MenuItem("4", "清炒时蔬", 18.00, item4Quantity));
            if (item5Quantity > 0) items.add(new Order.MenuItem("5", "米饭", 3.00, item5Quantity));
            
            if (items.isEmpty()) {
                throw new IllegalArgumentException("请至少选择一道菜品");
            }
            
            order.setItems(items);
            order.calculateTotal();
            
            // 调用服务创建订单
            orderService.createOrder(order);
            
            log.info("订单成功提交，订单ID: {}, 总金额: {}", order.getOrderId(), order.getTotalAmount());
            redirectAttributes.addFlashAttribute("message", "订单提交成功！订单ID: " + order.getOrderId());
        } catch (IllegalArgumentException e) {
            log.warn("订单验证失败: {}", e.getMessage());
            redirectAttributes.addFlashAttribute("error", e.getMessage());
        } catch (Exception e) {
            log.error("订单提交失败: {}", e.getMessage());
            redirectAttributes.addFlashAttribute("error", "订单提交失败，请重试");
        }
        return "redirect:/orders/create";
    }

    // 查看订单状态
    @GetMapping("/status/{orderId}")
    @ResponseBody
    public String checkOrderStatus(@PathVariable String orderId) {
        log.info("查询订单状态，订单ID: {}", orderId);
        return orderService.getOrderStatus(orderId);
    }

    // 健康检查端点
    @GetMapping("/health")
    @ResponseBody
    public String healthCheck() {
        log.debug("系统健康检查");
        return "System is healthy";
    }
}