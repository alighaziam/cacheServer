package io.cacheserver.retention;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration
@EnableScheduling
@ConditionalOnProperty(prefix = "cacheserver.retention", name = "enabled", havingValue = "true")
public class RetentionSchedulingConfiguration {
}
