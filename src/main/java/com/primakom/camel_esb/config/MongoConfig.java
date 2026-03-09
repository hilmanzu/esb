package com.primakom.camel_esb.config;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class MongoConfig {

    @Bean("mongoClient")
    public MongoClient mongoClient() {
        return MongoClients.create(
            "mongodb://root:!asiwmcll32kk489522039481!!@76.13.193.33:27017"
        );
    }
}