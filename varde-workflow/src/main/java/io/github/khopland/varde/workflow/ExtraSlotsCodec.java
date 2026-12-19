package io.github.khopland.varde.workflow;

import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

import io.github.khopland.varde.PayloadCodecs;

import org.jspecify.annotations.Nullable;

/**
 * Encodes and decodes extra per-run {@link Workflow.Context} slots registered during a step into
 * {@code workflow_event.slots_json} without requiring a JSON library on the runtime classpath.
 */
final class ExtraSlotsCodec {

    private ExtraSlotsCodec() {}

    static @Nullable String encode(
        String stepPath,
        List<Workflow.Context.ExtraSlot> extras,
        CheckpointValues values,
        PayloadCodecs codecs
    ) {
        if (extras.isEmpty()) {
            return null;
        }
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < extras.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            Workflow.Context.ExtraSlot extra = extras.get(i);
            CheckpointValues.Stored stored = values.encode(
                stepPath,
                extra.value(),
                CheckpointValues.Declared.ofReturnType(extra.typeRef().type()),
                codecs
            );
            sb.append("{\"cls\":").append(WorkflowStore.jsonString(extra.slot().type().getName()));
            if (extra.slot().qualifier() != null) {
                sb.append(",\"q\":").append(WorkflowStore.jsonString(extra.slot().qualifier()));
            }
            if (stored.valueType() != null) {
                sb.append(",\"vt\":").append(WorkflowStore.jsonString(stored.valueType()));
            }
            sb.append(",\"ct\":").append(WorkflowStore.jsonString(stored.contentType()));
            sb.append(",\"b64\":").append(WorkflowStore.jsonString(Base64.getEncoder().encodeToString(stored.payload())));
            sb.append('}');
        }
        sb.append(']');
        return sb.toString();
    }

    static void decodeInto(
        String stepPath,
        @Nullable String slotsJson,
        java.util.UUID runId,
        Workflow.Context ctx,
        CheckpointValues values,
        PayloadCodecs codecs
    ) {
        if (slotsJson == null || slotsJson.isBlank()) {
            return;
        }
        List<RawSlot> rawSlots = parse(slotsJson);
        for (RawSlot raw : rawSlots) {
            Class<?> slotClass;
            try {
                slotClass = Class.forName(raw.cls);
            } catch (ClassNotFoundException e) {
                throw new CheckpointException("Cannot resolve context slot class '" + raw.cls + "' for step '" + stepPath + "'", e);
            }
            byte[] bytes = Base64.getDecoder().decode(raw.b64);
            CheckpointValues.Stored stored = new CheckpointValues.Stored(raw.vt, raw.ct, bytes);
            Object decoded = values.decode(stepPath, stored, new CheckpointValues.Declared(slotClass, false), codecs);
            if (decoded != null) {
                ctx.putRestored(runId, new Workflow.Context.Slot(slotClass, raw.q), decoded);
            }
        }
    }

    private record RawSlot(String cls, @Nullable String q, @Nullable String vt, String ct, String b64) {}

    private static List<RawSlot> parse(String json) {
        List<RawSlot> out = new ArrayList<>();
        int i = skipWs(json, 0);
        if (i >= json.length() || json.charAt(i) != '[') {
            return out;
        }
        i = skipWs(json, i + 1);
        while (i < json.length() && json.charAt(i) != ']') {
            if (json.charAt(i) == ',') {
                i = skipWs(json, i + 1);
                continue;
            }
            if (json.charAt(i) != '{') {
                throw new CheckpointException("Invalid slots_json at position " + i);
            }
            i = skipWs(json, i + 1);
            String cls = null;
            String q = null;
            String vt = null;
            String ct = null;
            String b64 = "";
            while (i < json.length() && json.charAt(i) != '}') {
                if (json.charAt(i) == ',') {
                    i = skipWs(json, i + 1);
                    continue;
                }
                ParsedString key = parseString(json, i);
                i = skipWs(json, key.nextIndex);
                if (i >= json.length() || json.charAt(i) != ':') {
                    throw new CheckpointException("Expected ':' in slots_json at " + i);
                }
                i = skipWs(json, i + 1);
                String val;
                if (json.startsWith("null", i)) {
                    val = null;
                    i += 4;
                } else {
                    ParsedString ps = parseString(json, i);
                    val = ps.value;
                    i = ps.nextIndex;
                }
                switch (key.value) {
                    case "cls" -> cls = val;
                    case "q" -> q = val;
                    case "vt" -> vt = val;
                    case "ct" -> ct = val;
                    case "b64" -> b64 = val == null ? "" : val;
                    default -> {}
                }
                i = skipWs(json, i);
            }
            i = skipWs(json, i + 1);
            if (cls != null && ct != null) {
                out.add(new RawSlot(cls, q, vt, ct, b64));
            }
        }
        return out;
    }

    private record ParsedString(String value, int nextIndex) {}

    private static ParsedString parseString(String s, int start) {
        if (start >= s.length() || s.charAt(start) != '"') {
            throw new CheckpointException("Expected '\"' in slots_json at " + start);
        }
        StringBuilder sb = new StringBuilder();
        int i = start + 1;
        while (i < s.length()) {
            char c = s.charAt(i++);
            if (c == '"') {
                return new ParsedString(sb.toString(), i);
            }
            if (c == '\\') {
                if (i >= s.length()) {
                    throw new CheckpointException("Unterminated escape in slots_json");
                }
                char esc = s.charAt(i++);
                switch (esc) {
                    case '"' -> sb.append('"');
                    case '\\' -> sb.append('\\');
                    case '/' -> sb.append('/');
                    case 'b' -> sb.append('\b');
                    case 'f' -> sb.append('\f');
                    case 'n' -> sb.append('\n');
                    case 'r' -> sb.append('\r');
                    case 't' -> sb.append('\t');
                    case 'u' -> {
                        int code = Integer.parseInt(s.substring(i, i + 4), 16);
                        sb.append((char) code);
                        i += 4;
                    }
                    default -> sb.append(esc);
                }
            } else {
                sb.append(c);
            }
        }
        throw new CheckpointException("Unterminated string in slots_json");
    }

    private static int skipWs(String s, int i) {
        while (i < s.length() && Character.isWhitespace(s.charAt(i))) {
            i++;
        }
        return i;
    }
}
