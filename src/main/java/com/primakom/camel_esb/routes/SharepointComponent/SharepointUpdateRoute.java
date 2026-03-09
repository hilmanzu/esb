package com.primakom.camel_esb.routes.SharepointComponent;

import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.mongodb.MongoDbConstants;
import org.bson.Document;
import org.springframework.stereotype.Component;

@Component
public class SharepointUpdateRoute extends RouteBuilder {

    @Override
    public void configure() {

        from("kafka:asset-number-topic"
                + "?brokers={{kafka.bootstrap.servers}}"
                + "&groupId=mongo-update")
            .routeId("update-mongodb")

            .log("Receive Asset Number Message: ${body}")

            .unmarshal().json()

            // ======================
            // BUILD MONGO QUERY
            // ======================
            .process(exchange -> {

                var body = exchange.getIn().getBody(java.util.Map.class);

                String id = body.get("_id").toString();
                String assetNumber = body.get("assetNumber").toString();

                Document query = new Document("_id", Integer.parseInt(id));

                Document update = new Document("$set",
                        new Document("assetNumber", assetNumber));

                exchange.getIn().setHeader(MongoDbConstants.CRITERIA, query);
                exchange.getIn().setBody(update);

            })

            // ======================
            // UPDATE MONGODB
            // ======================
            .to("mongodb:mongoClient?database=primakom"
                    + "&collection=primakomESB"
                    + "&operation=update")

            .log("MongoDB updated for _id=${body[_id]} with assetNumber");

    }
}