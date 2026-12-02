package com.gtech.automaticbroker.discoversystem.application;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.gtech.automaticbroker.discoversystem.config.DiscoverySearchProperties;
import com.gtech.automaticbroker.discoversystem.domain.PublicSearchResult;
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

    public DiscoveryScheduler(
            PublicSearchProvider publicSearchProvider,
            DiscoverySearchProperties searchProperties,
            ProvisionalPageClassifier classifier,
            ObjectMapper objectMapper) {
        this.publicSearchProvider = publicSearchProvider;
        this.searchProperties = searchProperties;
        this.classifier = classifier;
        this.objectMapper = objectMapper;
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
                        query.query(), searchProperties.resultsPerQuery());
                for (PublicSearchResult result : results) {
                    pages.computeIfAbsent(result.url().toString(), ignored -> new ArrayList<>())
                            .add(new ProvisionalPageClassifier.SearchObservation(
                                    query.query(), queriedAt, result));
                }
                LOGGER.info("Autonomous discovery query completed category={} resultCount={}",
                        query.category(), results.size());
            }
            if (pages.isEmpty()) {
                LOGGER.info("Autonomous discovery found no results provider=webSearch");
            } else {
                for (List<ProvisionalPageClassifier.SearchObservation> observations : pages.values()) {
                    String provisionalJson = objectMapper.writerWithDefaultPrettyPrinter()
                            .writeValueAsString(classifier.classify(observations));
                    LOGGER.info("Provisional discovery page from webSearch index:\n{}", provisionalJson);
                }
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
