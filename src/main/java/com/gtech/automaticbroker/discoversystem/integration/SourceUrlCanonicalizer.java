package com.gtech.automaticbroker.discoversystem.integration;

import java.net.URI;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

public final class SourceUrlCanonicalizer {

    private SourceUrlCanonicalizer() {
    }

    public static String canonicalize(String value) {
        URI uri;
        try {
            uri = URI.create(value).normalize();
        } catch (IllegalArgumentException exception) {
            throw new IllegalArgumentException("Discovered source URL is invalid", exception);
        }
        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
        String host = uri.getHost() == null ? "" : uri.getHost().toLowerCase(Locale.ROOT);
        if (!("http".equals(scheme) || "https".equals(scheme)) || host.isBlank()
                || uri.getRawUserInfo() != null || uri.getFragment() != null) {
            throw new IllegalArgumentException("Discovered source URL must be an absolute HTTP(S) URL");
        }
        int port = uri.getPort();
        if (("http".equals(scheme) && port == 80) || ("https".equals(scheme) && port == 443)) port = -1;
        String path = uri.getRawPath() == null || uri.getRawPath().isBlank() ? "/" : uri.getRawPath();
        if (path.length() > 1 && path.endsWith("/")) path = path.substring(0, path.length() - 1);
        String query = canonicalQuery(uri.getRawQuery());
        String authorityHost = host.contains(":") && !host.startsWith("[") ? "[" + host + "]" : host;
        return scheme + "://" + authorityHost + (port < 0 ? "" : ":" + port) + path
                + (query == null ? "" : "?" + query);
    }

    private static String canonicalQuery(String rawQuery) {
        if (rawQuery == null || rawQuery.isBlank()) return null;
        List<String> parameters = Arrays.stream(rawQuery.split("&"))
                .filter(parameter -> !parameter.isBlank())
                .filter(parameter -> {
                    String name = parameter.split("=", 2)[0].toLowerCase(Locale.ROOT);
                    return !name.startsWith("utm_") && !List.of("gclid", "fbclid", "msclkid", "_ga")
                            .contains(name);
                })
                .sorted()
                .toList();
        return parameters.isEmpty() ? null : String.join("&", parameters);
    }
}
