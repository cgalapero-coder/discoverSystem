package com.gtech.automaticbroker.discoversystem.application;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.gtech.automaticbroker.discoversystem.domain.PublicSearchResult;
import java.net.URI;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

class ProvisionalPageClassifierTest {

    @Test
    void classifiesOnlyObservedIndicatorsAndMarksOutputUnverified() {
        PublicSearchResult result = new PublicSearchResult(
                URI.create("https://news.example.org/report"),
                "Página indexada con el título: ETF and central bank report",
                "An ETF analysis covers inflation and interest rates. ISIN: US0378331005.",
                List.of());
        ProvisionalPageClassifier classifier = new ProvisionalPageClassifier(new ObjectMapper());

        DiscoveryQuery financialQuery = DiscoveryQueries.all().stream()
                .filter(item -> item.category().equals("FINANCIAL_INSTRUMENTS"))
                .findFirst().orElseThrow();
        DiscoveryQuery dataQuery = DiscoveryQueries.all().stream()
                .filter(item -> item.category().equals("ECONOMIC_DATA"))
                .findFirst().orElseThrow();
        var document = classifier.classify(List.of(
                new ProvisionalPageClassifier.SearchObservation(
                        financialQuery.query(), Instant.parse("2026-12-01T10:00:00Z"), result),
                new ProvisionalPageClassifier.SearchObservation(
                        dataQuery.query(), Instant.parse("2026-12-01T10:00:01Z"), result)));

        assertThat(document.path("classificationStatus").asText())
                .isEqualTo("PROVISIONAL_KEYWORD_MATCH_UNVERIFIED");
        assertThat(document.path("publishedAt").isNull()).isTrue();
        assertThat(document.path("categories").findValuesAsText("category"))
                .contains("FINANCIAL_INSTRUMENTS", "ECONOMIC_DATA")
                .doesNotContain("INVESTMENT_RECOMMENDATIONS", "ECONOMIC_NEWS");
        assertThat(document.path("observedAssetSubtypes").findValuesAsText("subtype"))
                .contains("ETF");
        assertThat(document.path("observedData").path("isins").toString())
                .contains("US0378331005");
        assertThat(document.path("suggestionsAreUnverified").asBoolean()).isTrue();
        assertThat(document.path("evidence").get(0).path("excerpt").asText())
                .isEqualTo(result.description());
    }

    @Test
    void marksUnrecognizedFinancialInstrumentSubtypeAsOther() {
        PublicSearchResult result = new PublicSearchResult(
                URI.create("https://finance.example.org/securities"),
                "Página indexada con el título: Securities market overview",
                "A securities overview with derivatives and commodities.",
                List.of());
        ProvisionalPageClassifier classifier = new ProvisionalPageClassifier(new ObjectMapper());

        var document = classifier.classify(List.of(
                new ProvisionalPageClassifier.SearchObservation(
                        DiscoveryQueries.all().stream()
                                .filter(item -> item.category().equals("FINANCIAL_INSTRUMENTS"))
                                .findFirst().orElseThrow().query(),
                        Instant.parse("2026-12-01T10:00:00Z"), result)));

        assertThat(document.path("categories").findValuesAsText("category"))
                .contains("FINANCIAL_INSTRUMENTS");
        assertThat(document.path("observedAssetSubtypes").findValuesAsText("subtype"))
                .containsExactly("OTHER");
        assertThat(document.path("observedInstruments").get(0).asText()).isEqualTo("OTHER");
    }
}
