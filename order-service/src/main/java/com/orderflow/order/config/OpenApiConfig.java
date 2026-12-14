package com.orderflow.order.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.servers.Server;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
class OpenApiConfig {

    /** Relative server URL so "Try it out" works both directly and through the gateway's Swagger UI. */
    @Bean
    OpenAPI orderServiceOpenApi() {
        return new OpenAPI()
                .info(new Info().title("Order Service API").version("1.0")
                        .description("Places orders and orchestrates the order saga."))
                .addServersItem(new Server().url("/"));
    }
}
