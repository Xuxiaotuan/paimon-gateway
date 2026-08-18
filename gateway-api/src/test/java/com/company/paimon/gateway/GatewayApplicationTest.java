package com.company.paimon.gateway;

import com.company.paimon.gateway.common.ApiResponse;
import com.company.paimon.gateway.flink.Fabric8FlinkJobGateway;
import com.company.paimon.gateway.flink.FlinkJobGateway;
import io.fabric8.kubernetes.client.KubernetesClient;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
class GatewayApplicationTest {

    @MockBean
    private KubernetesClient kubernetesClient;

    @Autowired
    private FlinkJobGateway flinkJobGateway;

    @Test
    void contextLoads() {
        assertThat(flinkJobGateway).isInstanceOf(Fabric8FlinkJobGateway.class);
    }

    @Test
    void successResponseUsesStableEnvelope() {
        ApiResponse<String> response = ApiResponse.success("payload");

        assertThat(response.getCode()).isEqualTo(200);
        assertThat(response.getMessage()).isEqualTo("success");
        assertThat(response.getData()).isEqualTo("payload");
    }
}
