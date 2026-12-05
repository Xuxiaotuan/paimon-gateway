import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

public final class GatewayHealthProbe {
    private static final URI HEALTH_URI = URI.create("http://127.0.0.1:8080/actuator/health");

    private GatewayHealthProbe() {
    }

    public static void main(String[] args) {
        try {
            HttpClient client = HttpClient.newBuilder()
                    .connectTimeout(Duration.ofSeconds(2))
                    .followRedirects(HttpClient.Redirect.NEVER)
                    .build();
            HttpRequest request = HttpRequest.newBuilder(HEALTH_URI)
                    .timeout(Duration.ofSeconds(2))
                    .GET()
                    .build();
            int status = client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
            if (status == 200) {
                return;
            }
            System.err.println("Gateway health probe returned HTTP " + status);
        } catch (Exception exception) {
            System.err.println("Gateway health probe failed: "
                    + exception.getClass().getSimpleName());
        }
        System.exit(1);
    }
}
