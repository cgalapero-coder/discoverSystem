package com.gtech.automaticbroker.discoversystem.application;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.gtech.automaticbroker.discoversystem.integration.WebSearchRestClient;
import com.gtech.automaticbroker.discoversystem.config.DiscoverySearchProperties;
import com.gtech.automaticbroker.discoversystem.domain.PublicSearchResult;
import com.gtech.automaticbroker.discoversystem.integration.ManageDatabaseClient;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

@ExtendWith(OutputCaptureExtension.class)
class DiscoverySchedulerTest {

    @Test
    void searchesEveryGeneralCategoryAndLogsProvisionalJson(CapturedOutput output) {
        PublicSearchProvider provider = mock(PublicSearchProvider.class);
        PublicSearchResult result = new PublicSearchResult(
                URI.create("https://example.test/article"),
                "Página indexada con el título: Global equity ETF investment recommendation",
                "The fund is an ETF. An analyst recommendation discusses inflation.",
                List.of());
        for (DiscoveryQuery query : DiscoveryQueries.all()) {
            when(provider.search(
                    query.query(), query.requiredTitleAnyGroups(), query.requiredAnyGroups(),
                    query.requiredUrlAnyGroups(), 4))
                    .thenReturn(List.of(result));
        }
        DiscoveryScheduler scheduler = scheduler(provider, 4);

        scheduler.runScheduledDiscovery();

        assertThat(output)
                .contains("Autonomous discovery started provider=webSearch queryCount=5")
                .contains("\"categories\"")
                .contains("FINANCIAL_INSTRUMENTS")
                .contains("INVESTMENT_RECOMMENDATIONS")
                .contains("ECONOMIC_DATA")
                .contains("ECONOMIC_NEWS")
                .contains("\"observedAssetSubtypes\"")
                .contains("\"classificationStatus\" : \"PROVISIONAL_KEYWORD_MATCH_UNVERIFIED\"")
                .contains("webSearch local OpenSearch index")
                .contains("Autonomous discovery completed provider=webSearch uniquePages=1");
    }

    @Test
    void reportsEmptySearchAndDoesNotClaimPagesWereDiscovered(CapturedOutput output) {
        PublicSearchProvider provider = mock(PublicSearchProvider.class);
        when(provider.search(org.mockito.ArgumentMatchers.anyString(),
                org.mockito.ArgumentMatchers.<List<String>>anyList(),
                org.mockito.ArgumentMatchers.<List<String>>anyList(),
                org.mockito.ArgumentMatchers.<List<String>>anyList(),
                org.mockito.ArgumentMatchers.anyInt()))
                .thenReturn(List.of());
        DiscoveryScheduler scheduler = scheduler(provider, 3);

        scheduler.runScheduledDiscovery();

        assertThat(output)
                .contains("Autonomous discovery found no results provider=webSearch")
                .contains("Autonomous discovery completed provider=webSearch uniquePages=0");
    }

    @Test
    void reportsWebSearchFailures(CapturedOutput output) {
        PublicSearchProvider provider = mock(PublicSearchProvider.class);
        when(provider.search(org.mockito.ArgumentMatchers.anyString(),
                org.mockito.ArgumentMatchers.<List<String>>anyList(),
                org.mockito.ArgumentMatchers.<List<String>>anyList(),
                org.mockito.ArgumentMatchers.<List<String>>anyList(),
                org.mockito.ArgumentMatchers.anyInt()))
                .thenThrow(new WebSearchRestClient.WebSearchException("webSearch unavailable"));
        DiscoveryScheduler scheduler = scheduler(provider, 3);

        scheduler.runScheduledDiscovery();

        assertThat(output)
                .contains("Autonomous discovery failed provider=webSearch")
                .doesNotContain("Autonomous discovery completed");
    }

    private DiscoveryScheduler scheduler(PublicSearchProvider provider, int resultsPerQuery) {
        ManageDatabaseClient manageDatabaseClient = mock(ManageDatabaseClient.class);
        ObjectNode stored = new ObjectMapper().createObjectNode();
        stored.put("id", "source-test");
        stored.putObject("bi").put("reviewStatus", "PENDING");
        when(manageDatabaseClient.upsertDiscoveredSource(any(ObjectNode.class))).thenReturn(stored);
        return new DiscoveryScheduler(
                provider,
                new DiscoverySearchProperties(
                        URI.create("http://127.0.0.1:8093"), Duration.ofSeconds(2), resultsPerQuery),
                new ProvisionalPageClassifier(new ObjectMapper()),
                new ObjectMapper(),
                manageDatabaseClient);
    }
}
