package com.example.demo.loadtest;

import java.util.List;

import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.io.ClassPathResource;
import com.example.demo.loadtest.config.LoadTestConfig;

public class SseLoadTestApplication {

    public static void main(String[] args) throws Exception {

        try (final var ctx = new AnnotationConfigApplicationContext()) {

            final var env = ctx.getEnvironment();
            var loader = new YamlPropertySourceLoader();
            var resources = List.of(new ClassPathResource("application-loadtest.yml"));
            loader.load("loadtest", resources.get(0))
                    .forEach(ps -> env.getPropertySources().addLast(ps));

            ctx.register(LoadTestConfig.class);
            ctx.refresh();

            final var runner = ctx.getBean(SseLoadTestRunner.class);

            runner.run();
        }
    }
}
