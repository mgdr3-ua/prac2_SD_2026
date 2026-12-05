package es.ua.sd.weather;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Parser/emisor JSON compacto sin dependencias, admite objetos, listas y números de OpenWeather. */
public final class Json {
    private Json() {}
    public static String quote(String s) {
        if (s == null) return "null";
        StringBuilder b = new StringBuilder("\"");
        for (char c : s.toCharArray()) {
            switch (c) {
                case '"' -> b.append("\\\""); case '\\' -> b.append("\\\\");
                case '\n' -> b.append("\\n"); case '\r' -> b.append("\\r"); case '\t' -> b.append("\\t");
                default -> { if (c < 32) b.append(String.format("\\u%04x", (int) c)); else b.append(c); }
            }
        }
        return b.append('"').toString();
    }
    public static String stringify(Object value) {
        if (value == null) return "null";
        if (value instanceof String s) return quote(s);
        if (value instanceof Number || value instanceof Boolean) return value.toString();
        if (value instanceof Map<?,?> m) {
            StringBuilder b = new StringBuilder("{"); boolean first = true;
            for (Map.Entry<?,?> e : m.entrySet()) {
                if (!first) b.append(','); first = false;
                b.append(quote(e.getKey().toString())).append(':').append(stringify(e.getValue()));
            }
            return b.append('}').toString();
        }
        if (value instanceof List<?> list) {
            StringBuilder b = new StringBuilder("[");
            for (Object x : list) { if (b.length() > 1) b.append(','); b.append(stringify(x)); }
            return b.append(']').toString();
        }
        throw new IllegalArgumentException("Tipo JSON desconocido");
    }
    public static Object parse(String json) { Parser p = new Parser(json); Object v = p.value(); p.ws(); if (p.i != json.length()) throw new IllegalArgumentException("JSON final invalido"); return v; }
    @SuppressWarnings("unchecked")
    public static Map<String,Object> object(String json) {
        Object result = parse(json);
        if (!(result instanceof Map<?, ?>)) throw new IllegalArgumentException("Esperado objeto JSON");
        return (Map<String,Object>) result;
    }
    public static Map<String,Object> map(Object v) {
        if (!(v instanceof Map<?,?>)) throw new IllegalArgumentException("Objeto JSON requerido");
        @SuppressWarnings("unchecked") Map<String,Object> m = (Map<String,Object>) v;
        return m;
    }
    private static class Parser {
        final String s; int i;
        Parser(String s) { this.s = s; }
        void ws() { while (i < s.length() && Character.isWhitespace(s.charAt(i))) i++; }
        boolean has(char c) { return i < s.length() && s.charAt(i) == c; }
        void take(char c) { ws(); if (!has(c)) throw new IllegalArgumentException("JSON incorrecto en posicion " + i); i++; }
        Object value() {
            ws(); if (i == s.length()) throw new IllegalArgumentException("JSON vacio");
            char c = s.charAt(i);
            if (c == '{') return obj(); if (c == '[') return arr(); if (c == '"') return str();
            if (s.startsWith("true", i)) { i += 4; return true; }
            if (s.startsWith("false", i)) { i += 5; return false; }
            if (s.startsWith("null", i)) { i += 4; return null; }
            int start = i;
            if (has('-')) i++;
            while (i < s.length() && Character.isDigit(s.charAt(i))) i++;
            if (has('.')) { i++; while (i < s.length() && Character.isDigit(s.charAt(i))) i++; }
            if (has('e') || has('E')) { i++; if (has('+') || has('-')) i++; while (i < s.length() && Character.isDigit(s.charAt(i))) i++; }
            if (start == i) throw new IllegalArgumentException("Valor JSON incorrecto");
            try { return Double.valueOf(s.substring(start, i)); }
            catch (NumberFormatException e) { throw new IllegalArgumentException("Numero JSON incorrecto"); }
        }
        Map<String,Object> obj() {
            take('{'); Map<String,Object> m = new LinkedHashMap<>(); ws();
            if (has('}')) { i++; return m; }
            while (true) {
                ws(); String k = str(); take(':'); Object v = value();
                if (m.putIfAbsent(k, v) != null) throw new IllegalArgumentException("Clave repetida");
                ws(); if (has('}')) { i++; return m; } take(',');
            }
        }
        List<Object> arr() {
            take('['); List<Object> l = new ArrayList<>(); ws(); if (has(']')) { i++; return l; }
            while (true) { l.add(value()); ws(); if (has(']')) { i++; return l; } take(','); }
        }
        String str() {
            take('"'); StringBuilder b = new StringBuilder();
            while (i < s.length()) {
                char c = s.charAt(i++);
                if (c == '"') return b.toString();
                if (c == '\\') {
                    if (i == s.length()) throw new IllegalArgumentException("Escape incompleto");
                    char e = s.charAt(i++);
                    switch (e) {
                        case '"' -> b.append('"'); case '\\' -> b.append('\\'); case '/' -> b.append('/');
                        case 'n' -> b.append('\n'); case 'r' -> b.append('\r'); case 't' -> b.append('\t');
                        case 'b' -> b.append('\b'); case 'f' -> b.append('\f');
                        case 'u' -> {
                            if (i + 4 > s.length()) throw new IllegalArgumentException("Unicode invalido");
                            try { b.append((char)Integer.parseInt(s.substring(i, i + 4), 16)); }
                            catch (NumberFormatException ex) { throw new IllegalArgumentException("Unicode invalido"); }
                            i += 4;
                        }
                        default -> throw new IllegalArgumentException("Escape JSON desconocido");
                    }
                } else { if (c < 32) throw new IllegalArgumentException("Control JSON no valido"); b.append(c); }
            }
            throw new IllegalArgumentException("Texto JSON incompleto");
        }
    }
}
