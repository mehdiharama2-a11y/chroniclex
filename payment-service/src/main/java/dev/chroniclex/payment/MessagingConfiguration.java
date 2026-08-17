package dev.chroniclex.payment;

import java.util.Map;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration
@EnableScheduling
public class MessagingConfiguration {
  @Bean NewTopic chronicleTopic() {
    return TopicBuilder.name("chronicle.events.v1").partitions(6).replicas(1)
        .configs(Map.of("retention.ms", "604800000")).build();
  }
}
