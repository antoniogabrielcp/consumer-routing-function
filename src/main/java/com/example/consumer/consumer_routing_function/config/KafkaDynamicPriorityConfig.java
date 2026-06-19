package com.example.consumer.consumer_routing_function.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.messaging.Message;

import java.util.function.Consumer;

@Configuration
public class KafkaDynamicPriorityConfig {
    // 1. MÉTODO DE ROUTING AUTOMÁTICO
    // Executado em qualquer thread dinâmica alocada pelo Kafka para este nó
    @Bean
    public Consumer<Message<String>> priorityRouterConsumer() {
        return message -> {
            String priority = (String) message.getHeaders().getOrDefault("x-priority", "low");
            String payload = message.getPayload();
            String currentThread = Thread.currentThread().getName();

            // Roteamento puro baseado no header do Record
            if ("high".equalsIgnoreCase(priority)) {
                processHighPriority(payload, currentThread);
            } else {
                processLowPriority(payload, currentThread);
            }
            // O commit do offset ocorre AGORA, de forma 100% segura após o fim do método de processamento
        };
    }

    // 2. MÉTODO DE PROCESSAMENTO - ALTA PRIORIDADE
    private void processHighPriority(String payload, String threadInfo) {
        System.out.println(String.format("🔥 [ALTA] Processando na Thread [%s]: %s", threadInfo, payload));
        // Lógica de negócio crítica e rápida...
    }

    // 3. MÉTODO DE PROCESSAMENTO - BAIXA PRIORIDADE
    private void processLowPriority(String payload, String threadInfo) {
        System.out.println(String.format("💤 [BAIXA] Processando na Thread [%s]: %s", threadInfo, payload));
        // Lógica de negócio comum...
    }
}
