package com.example.kafkaorderdemo.exception;

import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.context.request.WebRequest;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.Map;

@ControllerAdvice
@Slf4j
public class GlobalExceptionHandler extends ResponseEntityExceptionHandler {

    // 处理所有未捕获的异常
    @ExceptionHandler(Exception.class)
    public ResponseEntity<?> handleGlobalException(Exception ex, WebRequest request) {
        log.error("未捕获异常: {}", ex.getMessage(), ex);
        
        Map<String, Object> body = new HashMap<>();
        body.put("timestamp", LocalDateTime.now());
        body.put("message", "系统内部错误，请稍后重试");
        body.put("details", request.getDescription(false));
        
        return new ResponseEntity<>(body, HttpStatus.INTERNAL_SERVER_ERROR);
    }

    // 处理Kafka相关异常
    @ExceptionHandler(KafkaException.class)
    public ResponseEntity<?> handleKafkaException(KafkaException ex, WebRequest request) {
        log.error("Kafka异常: {}", ex.getMessage(), ex);
        
        Map<String, Object> body = new HashMap<>();
        body.put("timestamp", LocalDateTime.now());
        body.put("message", "消息处理失败，请稍后重试");
        body.put("details", ex.getMessage());
        
        return new ResponseEntity<>(body, HttpStatus.SERVICE_UNAVAILABLE);
    }

    // 处理订单相关异常
    @ExceptionHandler(OrderException.class)
    public ResponseEntity<?> handleOrderException(OrderException ex, WebRequest request) {
        log.error("订单处理异常: {}", ex.getMessage());
        
        Map<String, Object> body = new HashMap<>();
        body.put("timestamp", LocalDateTime.now());
        body.put("message", ex.getMessage());
        body.put("details", request.getDescription(false));
        
        return new ResponseEntity<>(body, HttpStatus.BAD_REQUEST);
    }
}

// 自定义Kafka异常类
@SuppressWarnings("serial")
class KafkaException extends RuntimeException {
    public KafkaException(String message) {
        super(message);
    }
    
    public KafkaException(String message, Throwable cause) {
        super(message, cause);
    }
}

// 自定义订单异常类
@SuppressWarnings("serial")
class OrderException extends RuntimeException {
    public OrderException(String message) {
        super(message);
    }
    
    public OrderException(String message, Throwable cause) {
        super(message, cause);
    }
}