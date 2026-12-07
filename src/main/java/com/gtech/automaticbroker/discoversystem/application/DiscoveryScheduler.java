package com.gtech.automaticbroker.discoversystem.application;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.gtech.automaticbroker.discoversystem.config.DiscoverySearchProperties;
import com.gtech.automaticbroker.discoversystem.domain.PublicSearchResult;
import com.gtech.automaticbroker.discoversystem.integration.ManageDatabaseClient;
import com.gtech.automaticbroker.discoversystem.integration.SourceUrlCanonicalizer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class DiscoveryScheduler {

    private static final Logger LOGGER = LoggerFactory.getLogger(DiscoveryScheduler.class);

    private final PublicSearchProvider publicSearchProvider;
    private final DiscoverySearchProperties searchProperties;
    private final ProvisionalPageClassifier classifier;
    private final ObjectMapper objectMapper;
    private final ManageDatabaseClient manageDatabaseClient;

    public DiscoveryScheduler(
            PublicSearchProvider publicSearchProvider,
            DiscoverySearchProperties searchProperties,
            ProvisionalPageClassifier classifier,
            ObjectMapper objectMapper,
            ManageDatabaseClient manageDatabaseClient) {
        this.publicSearchProvider = publicSearchProvider;
        this.searchProperties = searchProperties;
        this.classifier = classifier;
        this.objectMapper = objectMapper;
        this.manageDatabaseClient = manageDatabaseClient;
    }

    @Scheduled(
            fixedDelayString = "${app.discover.schedule.fixed-delay-ms}",
            initialDelayString = "100")
    public void runScheduledDiscovery() {
        List<DiscoveryQuery> queries = DiscoveryQueries.all();
        LOGGER.info("Autonomous discovery started provider=webSearch queryCount={} resultsPerQuery={}",
                queries.size(), searchProperties.resultsPerQuery());
        try {
            Map<String, List<ProvisionalPageClassifier.SearchObservation>> pages = new LinkedHashMap<>();
            for (DiscoveryQuery query : queries) {
                Instant queriedAt = Instant.now();
                List<PublicSearchResult> results = publicSearchProvider.search(
                        query.query(), query.requiredTitleAnyGroups(), query.requiredAnyGroups(),
                        query.requiredUrlAnyGroups(),
                        searchProperties.resultsPerQuery());
                for (PublicSearchResult result : results) {
                    String sourceKey = SourceUrlCanonicalizer.canonicalize(result.url().toString());
                    pages.computeIfAbsent(sourceKey, ignored -> new ArrayList<>())
                            .add(new ProvisionalPageClassifier.SearchObservation(
                                    query.query(), queriedAt, result));
                }
                LOGGER.info("Autonomous discovery query completed category={} resultCount={}",
                        query.category(), results.size());
            }
            if (pages.isEmpty()) {
                LOGGER.info("Autonomous discovery found no results provider=webSearch");
            } else {
                int persistedSources = 0;
                int persistenceFailures = 0;
                for (List<ProvisionalPageClassifier.SearchObservation> observations : pages.values()) {
                    var candidate = classifier.classify(observations);
                    String provisionalJson = objectMapper.writerWithDefaultPrettyPrinter().writeValueAsString(candidate);
                    LOGGER.info("Provisional discovery page from webSearch index:\n{}", provisionalJson);
                    String sourceKey = SourceUrlCanonicalizer.canonicalize(candidate.path("url").asText());
                    try {
                        var stored = manageDatabaseClient.upsertDiscoveredSource(candidate);
                        persistedSources++;
                        LOGGER.info("Discovered source upserted sourceKey={} id={} reviewStatus={}",
                                sourceKey, stored.path("id").asText(),
                                stored.path("bi").path("reviewStatus").asText("UNKNOWN"));
                    } catch (RuntimeException exception) {
                        persistenceFailures++;
                        LOGGER.error("Could not upsert discovered source sourceKey={} errorType={} message={}",
                                sourceKey, exception.getClass().getSimpleName(),
                                safeForLog(exception.getMessage(), 250));
                    }
                }
                LOGGER.info("Autonomous discovery persistence completed persistedSources={} failures={}",
                        persistedSources, persistenceFailures);
            }
            LOGGER.info("Autonomous discovery completed provider=webSearch uniquePages={}", pages.size());
        } catch (JsonProcessingException exception) {
            LOGGER.error("Autonomous discovery could not serialize a provisional page", exception);
        } catch (RuntimeException exception) {
            LOGGER.error("Autonomous discovery failed provider=webSearch errorType={} message={}",
                    exception.getClass().getSimpleName(), safeForLog(exception.getMessage(), 250));
        }
    }

    private String safeForLog(String value, int maxLength) {
        if (value == null) {
            return "";
        }
        String normalized = value.replaceAll("[\\p{Cntrl}]", " ").replaceAll("\\s+", " ").trim();
        return normalized.length() <= maxLength
                ? normalized
                : normalized.substring(0, maxLength) + "…";
    }
}
