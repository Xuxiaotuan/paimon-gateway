package com.company.paimon.gateway;

import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.config.annotation.ViewControllerRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

@Configuration(proxyBeanMethods = false)
public class SpaWebMvcConfiguration implements WebMvcConfigurer {

    @Override
    public void addViewControllers(ViewControllerRegistry registry) {
        registry.addViewController("/login").setViewName("forward:/index.html");
        registry.addViewController("/dashboard").setViewName("forward:/index.html");
        registry.addViewController("/metadata").setViewName("forward:/index.html");
        registry.addViewController("/sql").setViewName("forward:/index.html");
        registry.addViewController("/jobs").setViewName("forward:/index.html");
        registry.addViewController("/jobs/{queryId:[^\\.]+}").setViewName("forward:/index.html");
        registry.addViewController("/policies").setViewName("forward:/index.html");
        registry.addViewController("/audit").setViewName("forward:/index.html");
    }
}
