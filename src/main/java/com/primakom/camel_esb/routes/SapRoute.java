package com.primakom.camel_esb.routes;

import org.apache.camel.builder.RouteBuilder;
import org.bson.Document;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.Map;

@Component
public class SapRoute extends RouteBuilder {

    @Override
    public void configure() {

        from("kafka:{{kafka.topic}}" +
                "?brokers={{kafka.bootstrap.servers}}" +
                "&groupId=sap-consumer" +
                "&autoOffsetReset=earliest")
            .routeId("kafka-to-sap")

            .log("Received JSON from Kafka: ${body}")

            // ======================
            // UNMARSHAL JSON KAFKA KE MAP
            // ======================
            .unmarshal().json()

            // ======================
            // FORMAT UNTUK SAP
            // ======================
            .process(exchange -> {
                Map body = exchange.getIn().getBody(Map.class);

                Map<String, Object> sap = new HashMap<>();
                sap.put("_id", body.get("_id"));
                sap.put("COMPANYCODE", body.get("COMPANYCODE"));
                sap.put("ASSETCLASS", body.get("ASSETCLASS"));
                sap.put("DESCRIPT", body.get("DESCRIPT"));
                sap.put("COSTCENTER", body.get("COSTCENTER"));
                sap.put("PLANT", body.get("PLANT"));

                exchange.getIn().setBody(sap);
            })
            .marshal().json()
            .log("Sending to SAP API: ${body}")
            // ======================
            // KIRIM KE SAP
            // ======================
            .setHeader("Content-Type", constant("application/json"))
            .setHeader("CamelHttpMethod", constant("POST"))
            .to("{{sap.api.url}}")
            .log("SAP Response: ${body}")
            .log("Sending to SAP API SUCCESS: ${body}");


            // ======================
            // AMBIL ASSET NUMBER DARI RESPONSE SAP
            // ======================
            // .unmarshal().json()
            // .process(exchange -> {
            //     Map body = exchange.getIn().getBody(Map.class);
            //     Object assetNumber = body.get("Asset_x0020_Number");
            //     Object id = body.get("_id"); // jika SAP response include _id

            //     Document query = new Document("_id", id);
            //     Document update = new Document("$set", new Document("Asset_x0020_Number", assetNumber));

            //     exchange.getIn().setHeader("CamelMongoDbQuery", query);
            //     exchange.getIn().setHeader("CamelMongoDbUpdate", update);
            // })
            // // ======================
            // // UPDATE MONGO
            // // ======================
            // .to("mongodb:mongoClient?database=primakom&collection=primakomESB&operation=update")
            // .log("MongoDB updated with Asset Number: ${body}");
    }
}