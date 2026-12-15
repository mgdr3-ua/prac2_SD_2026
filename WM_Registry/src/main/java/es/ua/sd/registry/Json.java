package es.ua.sd.registry;

import java.util.LinkedHashMap;
import java.util.Map;

/** JSON pequeño y estricto para objetos REST; sin dependencias externas. */
public final class Json {
    private Json() {}
    public static String quote(String s) {
        if (s == null) return "null";
        StringBuilder out = new StringBuilder("\"");
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> { if (c < 32) out.append(String.format("\\u%04x", (int) c)); else out.append(c); }
            }
        }
        return out.append('"').toString();
    }
    public static String object(Object... fields) {
        StringBuilder out = new StringBuilder("{");
        for (int i = 0; i < fields.length; i += 2) {
            if (i > 0) out.append(',');
            out.append(quote((String) fields[i])).append(':');
            Object v = fields[i + 1];
            if (v == null) out.append("null");
            else if (v instanceof Boolean || v instanceof Number) out.append(v);
            else out.append(quote(v.toString()));
        }
        return out.append('}').toString();
    }
    public static Map<String,String> strings(String json) {
        Parser p = new Parser(json);
        p.ws(); p.take('{');
        Map<String,String> result = new LinkedHashMap<>();
        p.ws();
        if (p.peek('}')) { p.take('}'); p.end(); return result; }
        while (true) {
            p.ws(); String key = p.string(); p.ws(); p.take(':'); p.ws();
            if (!p.peek('"')) throw new IllegalArgumentException("Solo se admiten campos JSON de texto");
            String val = p.string();
            if (result.putIfAbsent(key, val) != null) throw new IllegalArgumentException("Clave JSON duplicada");
            p.ws();
            if (p.peek('}')) { p.take('}'); p.end(); return result; }
            p.take(',');
        }
    }
    private static final class Parser {
        final String s; int i;
        Parser(String s) { this.s = s; }
        boolean peek(char c) { return i < s.length() && s.charAt(i) == c; }
        void ws() { while (i < s.length() && Character.isWhitespace(s.charAt(i))) i++; }
        void take(char c) { if (!peek(c)) throw new IllegalArgumentException("JSON no valido"); i++; }
        void end() { ws(); if (i != s.length()) throw new IllegalArgumentException("Contenido JSON inesperado"); }
        String string() {
            take('"'); StringBuilder out = new StringBuilder();
            while (i < s.length()) {
                char c = s.charAt(i++);
                if (c == '"') return out.toString();
                if (c == '\\') {
                    if (i == s.length()) break;
                    char e = s.charAt(i++);
                    switch (e) {
                        case '"' -> out.append('"'); case '\\' -> out.append('\\'); case '/' -> out.append('/');
                        case 'b' -> out.append('\b'); case 'f' -> out.append('\f');
                        case 'n' -> out.append('\n'); case 'r' -> out.append('\r'); case 't' -> out.append('\t');
                        case 'u' -> {
                            if (i + 4 > s.length()) throw new IllegalArgumentException("Unicode JSON incompleto");
                            try { out.append((char) Integer.parseInt(s.substring(i, i + 4), 16)); }
                            catch (NumberFormatException x) { throw new IllegalArgumentException("Unicode JSON incorrecto"); }
                            i += 4;
                        }
                        default -> throw new IllegalArgumentException("Escape JSON desconocido");
                    }
                } else {
                    if (c < 32) throw new IllegalArgumentException("Caracter de control JSON");
                    out.append(c);
                }
            }
            throw new IllegalArgumentException("Cadena JSON sin cerrar");
        }
    }
}
