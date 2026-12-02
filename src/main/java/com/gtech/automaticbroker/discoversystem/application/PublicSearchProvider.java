package com.gtech.automaticbroker.discoversystem.application;

import com.gtech.automaticbroker.discoversystem.domain.PublicSearchResult;
import java.util.List;

public interface PublicSearchProvider {
    List<PublicSearchResult> search(String query, int maxResults);
}
