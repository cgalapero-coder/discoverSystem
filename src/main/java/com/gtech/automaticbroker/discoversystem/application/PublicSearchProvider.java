package com.gtech.automaticbroker.discoversystem.application;

import com.gtech.automaticbroker.discoversystem.domain.PublicSearchResult;
import java.util.List;

public interface PublicSearchProvider {
    List<PublicSearchResult> search(
            String query,
            List<List<String>> requiredTitleAnyGroups,
            List<List<String>> requiredAnyGroups,
            List<List<String>> requiredUrlAnyGroups,
            int maxResults);

    default List<PublicSearchResult> search(
            String query,
            List<List<String>> requiredTitleAnyGroups,
            List<List<String>> requiredAnyGroups,
            int maxResults) {
        return search(query, requiredTitleAnyGroups, requiredAnyGroups, List.of(), maxResults);
    }

    default List<PublicSearchResult> search(String query, int maxResults) {
        return search(query, List.of(), List.of(), List.of(), maxResults);
    }
}
