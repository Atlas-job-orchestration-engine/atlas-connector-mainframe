package com.example.jclcli;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
        "connector.vault.addr=https://localhost", "connector.vault.token=test", "spring.flyway.enabled=false"})
@ActiveProfiles("test")
class ConfigurationTest {
    @Test void loadsKafkaListenerAndRecovery() {}
}
