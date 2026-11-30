package com.gtech.automaticbroker.discoversystem.domain;

import java.net.URI;

public record DiscoveredSource(String providerId, String sourceId, String name, URI uri) {
}
