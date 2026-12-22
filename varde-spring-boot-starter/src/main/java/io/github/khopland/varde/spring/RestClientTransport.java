package io.github.khopland.varde.spring;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.feed.web.HttpTransport;

import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;

/**
 * Reads a web feed with a {@link RestClient}, and so with its interceptors, credentials, SSL bundle and observations:
 *
 * <pre>{@code
 * WebFeedSource.of("https://partner.example.com/feed.atom", HttpOption.transport(new RestClientTransport(restClient)));
 * }</pre>
 *
 * <p>The client must not follow redirects, or what an interceptor adds may follow them to another host. One from Spring Boot
 * does unless {@code spring.http.clients.redirects} is {@code dont-follow}. Nor may it buffer responses, if the source is
 * an event stream.
 */
public record RestClientTransport(RestClient client) implements HttpTransport {

    public RestClientTransport {
        Objects.requireNonNull(client, "client");
    }

    @Override
    public Response send(Request request) throws IOException {
        try {
            return client.get().uri(request.uri()).headers(headers -> request.headers().forEach(headers::set))
                .exchangeForRequiredValue((_, response) -> {
                    Map<String, List<String>> headers = new LinkedHashMap<>();
                    response.getHeaders().forEach(headers::put);
                    return new Response(response.getStatusCode().value(), headers, response.getBody());
                }, false); // the source closes the body
        } catch (ResourceAccessException e) {
            if (e.getCause() instanceof IOException cause) {
                throw cause; // the message around it has the query of the address, which may hold credentials
            }
            throw e;
        }
    }
}
