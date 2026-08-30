package com.company.paimon.gateway;

import com.company.paimon.gateway.common.ApiResponse;
import com.company.paimon.gateway.flink.Fabric8FlinkJobGateway;
import com.company.paimon.gateway.flink.FlinkJobGateway;
import com.company.paimon.gateway.flink.FlinkStatusRecovery;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.scheduling.annotation.ScheduledAnnotationBeanPostProcessor;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = {
        "flink.recovery-enabled=true",
        "flink.recovery-batch-size=100",
        "flink.recovery-interval-ms=30000"
})
class GatewayApplicationTest {

    @MockBean
    private KubernetesClient kubernetesClient;

    @Autowired
    private FlinkJobGateway flinkJobGateway;

    @Autowired
    private FlinkStatusRecovery flinkStatusRecovery;

    @Autowired
    private ScheduledAnnotationBeanPostProcessor scheduledTasks;

    @Autowired
    private MeterRegistry meterRegistry;

    @Test
    void contextLoads() {
        assertThat(flinkJobGateway).isInstanceOf(Fabric8FlinkJobGateway.class);
        assertThat(flinkStatusRecovery).isNotNull();
        assertThat(scheduledTasks.getScheduledTasks())
                .anySatisfy(task -> assertThat(task.toString())
                        .contains("FlinkStatusRecovery.recoverScheduled"));
        assertThat(meterRegistry.find("paimon.gateway.query.dispatch.executor.active").gauge()).isNotNull();
        assertThat(meterRegistry.find("paimon.gateway.query.dispatch.executor.queue.size").gauge()).isNotNull();
        assertThat(meterRegistry.find("paimon.gateway.query.dispatch.enqueue").counters()).hasSize(2);
        assertThat(meterRegistry.find("paimon.gateway.query.dispatch.execution").counters()).hasSize(3);
    }

    @Test
    void successResponseUsesStableEnvelope() {
        ApiResponse<String> response = ApiResponse.success("payload");

        assertThat(response.getCode()).isEqualTo(200);
        assertThat(response.getMessage()).isEqualTo("success");
        assertThat(response.getData()).isEqualTo("payload");
    }
}
