package com.gtech.automaticbroker.discoversystem.integration;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.Map;
import java.util.TreeMap;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.stereotype.Component;

@Component
public class InstanceRequestSigner {

    private final ObjectMapper objectMapper;

    public InstanceRequestSigner(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public String sign(
            Map<String, Object> payload,
            String operation,
            String messageId,
            String correlationId,
            String secret) {
        try {
            String canonicalPayload = canonicalize(objectMapper.valueToTree(new TreeMap<>(payload)));
            String input = operation + "\n" + messageId + "\n" + correlationId + "\n" + canonicalPayload;
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            return Base64.getUrlEncoder().withoutPadding()
                    .encodeToString(mac.doFinal(input.getBytes(StandardCharsets.UTF_8)));
        } catch (GeneralSecurityException | JsonProcessingException exception) {
            throw new IllegalStateException("Could not sign manageDatabase request", exception);
        }
    }

    private String canonicalize(JsonNode node) throws JsonProcessingException {
        if (node == null || node.isNull()) {
            return "null";
        }
        if (node.isObject()) {
            var names = new ArrayList<String>();
            node.properties().forEach(entry -> names.add(entry.getKey()));
            names.sort(Comparator.naturalOrder());
            StringBuilder result = new StringBuilder("{");
            for (String name : names) {
                if (result.length() > 1) {
                    result.append(',');
                }
                result.append(objectMapper.writeValueAsString(name))
                        .append(':')
                        .append(canonicalize(node.get(name)));
            }
            return result.append('}').toString();
        }
        if (node.isArray()) {
            StringBuilder result = new StringBuilder("[");
            for (JsonNode value : node) {
                if (result.length() > 1) {
                    result.append(',');
                }
                result.append(canonicalize(value));
            }
            return result.append(']').toString();
        }
        return node.toString();
    }
}
