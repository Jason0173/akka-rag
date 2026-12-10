package edu.neu.akkarag;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class AkkaRagApplication {

    public static void main(String[] args) {
        SpringApplication.run(AkkaRagApplication.class, args);
    }
}
