package com.example.jclcli;

import com.example.jclcli.config.MainframeProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties(MainframeProperties.class)
public class JclCliApplication {

    public static void main(String[] args) {
        SpringApplication.run(JclCliApplication.class, args);
    }
}
