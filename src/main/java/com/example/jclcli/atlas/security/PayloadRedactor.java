package com.example.jclcli.atlas.security;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Redacts credentials, tokens, secrets, and prohibited raw fields before persisting diagnostic/audit JSON or logging.
 */
public final class PayloadRedactor {

    private static final Pattern SENSITIVE_KEY_PATTERN = Pattern.compile(
            ".*(password|passwd|secret|token|credential|auth|apikey|api_key|privatekey|private_key|ssn|pan).*",
            Pattern.CASE_INSENSITIVE);

    private static final Set<String> PROHIBITED_EXECUTION_KEYS = Set.of(
            "jcl", "rawjcl", "script", "command", "cmd", "endpoint", "url", "uri",
            "webhook", "callbackurl", "password", "passwd", "secret", "token",
            "credential", "credentials", "iamrole", "rolearn", "apikey", "api_key");

    private PayloadRedactor() {
    }

    public static boolean isSensitiveKey(String key) {
        return key != null && SENSITIVE_KEY_PATTERN.matcher(key).matches();
    }

    public static boolean isProhibitedExecutionKey(String key) {
        if (key == null) {
            return false;
        }
        String norm = key.trim().toLowerCase(Locale.ROOT);
        return PROHIBITED_EXECUTION_KEYS.contains(norm) || isSensitiveKey(norm);
    }

    public static String redactJson(ObjectMapper mapper, String rawJson) {
        if (rawJson == null || rawJson.isBlank()) {
            return "";
        }
        try {
            JsonNode tree = mapper.readTree(rawJson);
            Object sanitized = sanitizeNode(tree);
            return mapper.writeValueAsString(sanitized);
        } catch (Exception ex) {
            String safe = rawJson.length() > 512 ? rawJson.substring(0, 512) + "..." : rawJson;
            return "{\"unparseable\":true,\"previewLength\":" + rawJson.length() + ",\"snippetHash\":\""
                    + CanonicalFingerprint.sha256Raw(safe) + "\"}";
        }
    }

    private static Object sanitizeNode(JsonNode node) {
        if (node == null || node.isNull()) {
            return null;
        }
        if (node.isObject()) {
            Map<String, Object> map = new LinkedHashMap<>();
            for (String field : node.propertyNames()) {
                if (isSensitiveKey(field)) {
                    map.put(field, "[REDACTED]");
                } else {
                    map.put(field, sanitizeNode(node.get(field)));
                }
            }
            return map;
        }
        if (node.isArray()) {
            List<Object> list = new ArrayList<>();
            for (JsonNode child : node) {
                list.add(sanitizeNode(child));
            }
            return list;
        }
        if (node.isString()) {
            String text = node.asString();
            return text.length() > 512 ? text.substring(0, 512) + "...[TRUNCATED]" : text;
        }
        if (node.isNumber()) {
            return node.numberValue();
        }
        if (node.isBoolean()) {
            return node.booleanValue();
        }
        return node.asString();
    }
}
