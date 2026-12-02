package com.gtech.automaticbroker.discoversystem.domain;

import java.net.URI;
import java.util.List;

public record PublicSearchResult(URI url, String title, String description, List<String> risks) {
    public PublicSearchResult {
        risks = List.copyOf(risks);
    }
}
