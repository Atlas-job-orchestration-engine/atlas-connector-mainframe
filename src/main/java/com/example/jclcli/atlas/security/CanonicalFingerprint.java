package com.example.jclcli.atlas.security;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.List;

/**
 * Deterministic SHA-256 fingerprint over canonicalized JSON trees for transport-level deduplication.
 */
public final class CanonicalFingerprint {

    private CanonicalFingerprint() {
    }

    public static String sha256(ObjectMapper mapper, String json) {
        try {
            JsonNode tree = mapper.readTree(json);
            StringBuilder canonical = new StringBuilder(json.length());
            appendCanonical(tree, canonical);
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(canonical.toString().getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (Exception ex) {
            return sha256Raw(json);
        }
    }

    public static String sha256Raw(String raw) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest((raw == null ? "" : raw).getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (Exception ex) {
            throw new IllegalStateException("SHA-256 unavailable", ex);
        }
    }

    private static void appendCanonical(JsonNode node, StringBuilder sb) {
        if (node == null || node.isNull()) {
            sb.append("null");
        } else if (node.isObject()) {
            sb.append('{');
            List<String> keys = new ArrayList<>();
            for (String k : node.propertyNames()) {
                keys.add(k);
            }
            Collections.sort(keys);
            for (int i = 0; i < keys.size(); i++) {
                if (i > 0) {
                    sb.append(',');
                }
                String k = keys.get(i);
                sb.append(quote(k)).append(':');
                appendCanonical(node.get(k), sb);
            }
            sb.append('}');
        } else if (node.isArray()) {
            sb.append('[');
            boolean first = true;
            for (JsonNode child : node) {
                if (!first) {
                    sb.append(',');
                }
                first = false;
                appendCanonical(child, sb);
            }
            sb.append(']');
        } else if (node.isString()) {
            sb.append(quote(node.asString()));
        } else {
            sb.append(node.toString());
        }
    }

    private static String quote(String s) {
        StringBuilder out = new StringBuilder(s.length() + 4).append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\b' -> out.append("\\b");
                case '\f' -> out.append("\\f");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (c < 0x20) {
                        out.append(String.format("\\u%04x", (int) c));
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        return out.append('"').toString();
    }
}
