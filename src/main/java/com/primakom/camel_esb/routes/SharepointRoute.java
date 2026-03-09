package com.primakom.camel_esb.routes;

import org.apache.camel.builder.RouteBuilder;
import org.bson.Document;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.Map;

@Component
public class SharepointRoute extends RouteBuilder {

    @Override
    public void configure() {

        from("timer:sharepoint-poller?period=300000")
                .routeId("sharepoint-fetch")

                .log("Polling SharePoint API")

                .toD("{{sharepoint.api.url}}")

                .unmarshal().json()

                .split().jsonpath("$.data[*]")

                .setProperty("sharepointBody", body())

                // ======================
                // UPSERT MONGODB
                // ======================
                .process(exchange -> {

                    Map body = exchange.getProperty("sharepointBody", Map.class);

                    Document doc = new Document(body);

                    exchange.getIn().setBody(doc);

                })

                .to("mongodb:mongoClient?database=primakom&collection=primakomESB&operation=save")

                .log("MongoDB insert/update success for _id=${exchangeProperty.sharepointBody[_id]}")

                // ======================
                // FILTER APPROVAL
                // ======================
                .setBody(exchangeProperty("sharepointBody"))

                .filter(simple(
                        "${body[Approved1]} != null && " +
                        "${body[Approved2]} != null && " +
                        "${body[Approved3]} != null"
                ))

                .log("Asset approved → send to SAP")

                // ======================
                // FORMAT SAP
                // ======================
                .process(exchange -> {

                    Map body = exchange.getIn().getBody(Map.class);

                    Map<String, Object> sap = new HashMap<>();

                    sap.put("_id", body.get("_id"));
                    sap.put("COMPANYCODE", body.get("Company_x0020_Code"));
                    sap.put("ASSETCLASS", body.get("Asset_x0020_Class"));
                    sap.put("DESCRIPT", body.get("Asset_x0020_Description"));
                    sap.put("COSTCENTER", body.get("Cost_x0020_Center"));
                    sap.put("PLANT", body.get("Plant"));

                    exchange.getIn().setBody(sap);

                })

                .marshal().json()

                .log("Send to Kafka: ${body}")

                .to("kafka:{{kafka.topic}}?brokers={{kafka.bootstrap.servers}}")

                .log("Data sent to Kafka");
    }
}