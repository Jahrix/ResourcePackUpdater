import cn.zbx1425.resourcepackupdater.io.network.HttpClientFactory;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLHandshakeException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.concurrent.Executors;

public class HttpClientTlsTest {
    private static final char[] PASSWORD = "testpassword".toCharArray();

    public static void main(String[] args) throws Exception {
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (var input = Files.newInputStream(Path.of(args[0]))) {
            keys.load(input, PASSWORD);
        }
        var managers = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        managers.init(keys, PASSWORD);
        var ssl = SSLContext.getInstance("TLS");
        ssl.init(managers.getKeyManagers(), null, null);
        var server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setHttpsConfigurator(new HttpsConfigurator(ssl));
        server.createContext("/", exchange -> {
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        server.start();
        var executor = Executors.newFixedThreadPool(4);
        try {
            var client = HttpClientFactory.create(executor);
            String suffix = ":" + server.getAddress().getPort() + "/";
            if ("trusted".equals(args[1])) {
                if (request(client, "https://localhost" + suffix) != 200) {
                    throw new AssertionError("trusted certificate did not work");
                }
                System.out.println("PASS: configured trust works for matching hostname");
                reject(client, "https://127.0.0.1" + suffix, "wrong hostname");
            } else {
                reject(client, "https://localhost" + suffix, "untrusted certificate");
            }
            if (Boolean.getBoolean("jdk.internal.httpclient.disableHostnameVerification")) {
                throw new AssertionError("global hostname verification disabled");
            }
        } finally {
            executor.shutdownNow();
            server.stop(0);
        }
    }

    private static int request(HttpClient client, String url) throws Exception {
        return client.send(HttpRequest.newBuilder(URI.create(url)).GET().build(),
                HttpResponse.BodyHandlers.discarding()).statusCode();
    }

    private static void reject(HttpClient client, String url, String label) throws Exception {
        try {
            int status = request(client, url);
            throw new AssertionError(label + " accepted, HTTP " + status);
        } catch (SSLHandshakeException expected) {
            System.out.println("PASS: " + label + " rejected");
        }
    }
}
