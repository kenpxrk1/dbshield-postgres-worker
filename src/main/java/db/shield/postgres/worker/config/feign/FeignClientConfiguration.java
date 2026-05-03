package db.shield.postgres.worker.config.feign;

import org.springframework.cloud.openfeign.EnableFeignClients;
import org.springframework.context.annotation.Configuration;

@Configuration
@EnableFeignClients(basePackages = "db.shield.postgres.worker.integration")
public class FeignClientConfiguration {

}
