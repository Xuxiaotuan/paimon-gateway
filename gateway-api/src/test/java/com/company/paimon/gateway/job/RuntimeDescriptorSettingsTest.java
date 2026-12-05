package com.company.paimon.gateway.job;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.assertj.core.api.Assertions.assertThat;

class RuntimeDescriptorSettingsTest {

    private final ApplicationContextRunner context = new ApplicationContextRunner()
            .withUserConfiguration(RuntimeDescriptorSettings.class);

    @Test
    void bindingDefaultIsOneThousandRows() {
        context.run(started -> assertThat(started.getBean(RuntimeDescriptorSettings.class).maxRows())
                .isEqualTo(1_000));
    }

    @Test
    void explicitQueryMaxRowsBindingIsPreserved() {
        context.withPropertyValues("runtime-descriptor.max-rows=321")
                .run(started -> assertThat(started.getBean(RuntimeDescriptorSettings.class).maxRows())
                        .isEqualTo(321));
    }
}
