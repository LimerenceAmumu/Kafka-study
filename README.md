# Kafka订单处理演示程序

基于用户点餐背景，开发的一个集成Kafka的订单处理演示程序。

## 技术栈
- JDK 8
- Spring Boot 2.7.17
- Spring Kafka
- Thymeleaf
- Lombok
- Maven

## 功能特性
1. **Web界面交互**：提供用户点餐表单和订单状态查询功能
2. **Kafka核心特性应用**：
   - 消息发送与接收
   - 主题创建与配置
   - 分区策略
   - 消费者组
   - 消息序列化与反序列化
   - 事务支持
3. **完善的日志机制**：涵盖信息、警告、错误等级别，记录关键操作节点与异常信息

## 项目结构
```
src/main/java/com/example/kafkaorderdemo/
├── config/           # 配置类
│   └── KafkaConfig.java    # Kafka配置
├── controller/       # 控制器
│   └── OrderController.java # 订单控制器
├── consumer/         # Kafka消费者
│   └── OrderConsumer.java  # 订单消息消费者
├── model/            # 数据模型
│   └── Order.java          # 订单模型
├── service/          # 服务层
│   └── OrderService.java   # 订单服务
└── KafkaOrderDemoApplication.java  # 应用入口
```

## 快速开始

### 前提条件
- JDK 8 或更高版本
- Maven 3.6+ 
- Kafka 服务器运行在 localhost:9092

### 编译和运行
1. 克隆项目
2. 确保Kafka服务器已启动
3. 编译项目：`mvn clean package`
4. 运行应用：`java -jar target/kafka-order-demo-1.0.0.jar`

### 访问应用
打开浏览器，访问：http://localhost:8080/kafka-order/orders/create

## Kafka主题
- `order-topic`：存储订单消息，3个分区，1个副本
- `order-confirmation-topic`：存储订单确认消息，2个分区，1个副本

## 消费者组
- `order-processing-group`：处理订单消息
- `order-confirmation-group`：处理订单确认消息

## 测试
运行单元测试：`mvn test`

## 注意事项
1. 实际运行时需要确保Kafka服务器可用
2. 本项目使用临时内存存储订单状态，生产环境中应替换为持久化存储
3. 如需修改Kafka配置，请编辑`application.properties`文件

## 扩展建议
1. 添加数据库持久化存储
2. 实现更复杂的订单状态流转
3. 添加用户认证和授权
4. 集成支付系统
5. 优化订单处理性能

## 版权信息
© 2023 Kafka订单处理演示程序