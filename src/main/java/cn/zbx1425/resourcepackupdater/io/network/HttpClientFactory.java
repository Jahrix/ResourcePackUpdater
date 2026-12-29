package cn.zbx1425.resourcepackupdater.io.network;

import java.net.http.HttpClient;
import java.time.Duration;
import java.util.concurrent.Executor;

public final class HttpClientFactory {
    private HttpClientFactory() {}

    public static HttpClient create(Executor executor) {
        // Keep the JVM's normal certificate and hostname verification.
        return HttpClient.newBuilder()
                .followRedirects(HttpClient.Redirect.NORMAL)
                .connectTimeout(Duration.ofSeconds(10))
                .executor(executor)
                .build();
    }
}
