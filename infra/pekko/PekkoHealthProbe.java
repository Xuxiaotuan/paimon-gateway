import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

public final class PekkoHealthProbe {
    private static final URI READY_URI = URI.create("http://127.0.0.1:8091/health/ready");

    private PekkoHealthProbe() {
    }

    public static void main(String[] args) {
        try {
            HttpClient client = HttpClient.newBuilder()
                    .connectTimeout(Duration.ofSeconds(2))
                    .followRedirects(HttpClient.Redirect.NEVER)
                    .build();
            HttpRequest request = HttpRequest.newBuilder(READY_URI)
                    .timeout(Duration.ofSeconds(2))
                    .GET()
                    .build();
            int status = client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
            if (status == 200) {
                return;
            }
            System.err.println("Pekko Query Server readiness returned HTTP " + status);
        } catch (Exception exception) {
            System.err.println("Pekko Query Server readiness probe failed: "
                    + exception.getClass().getSimpleName());
        }
        System.exit(1);
    }
}
