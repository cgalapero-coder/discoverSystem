package com.gtech.automaticbroker.discoversystem.config;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DiscoverPropertiesTest {
    @Test
    void rejectsNonPositiveEvidenceLimit() {
        assertThatThrownBy(() -> new DiscoverProperties(
                "discover-A", "profile-A", "v1", "controlled", 0))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
