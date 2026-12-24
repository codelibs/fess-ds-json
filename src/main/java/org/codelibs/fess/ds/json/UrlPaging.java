/*
 * Copyright 2012-2025 CodeLibs Project and the Others.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
 * either express or implied. See the License for the specific language
 * governing permissions and limitations under the License.
 */
package org.codelibs.fess.ds.json;

import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Reader;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.codelibs.core.lang.StringUtil;
import org.codelibs.curl.CurlResponse;
import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.exception.DataStoreException;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.core.JsonToken;

/**
 * Decides which URL to request after each response, for the {@code paging.type} parameter.
 *
 * <p>
 * A next URL taken from a response must have the origin of the configured URL, so that the
 * credentials are never sent to another server.
 * </p>
 */
public class UrlPaging {

    /** The paging types. */
    public enum Type {
        NONE, PAGE, OFFSET, CURSOR, LINK
    }

    protected static final String TYPE_PARAM = "paging.type";

    protected static final String PAGE_PARAM_PARAM = "paging.page_param";

    protected static final String START_PARAM = "paging.start";

    protected static final String OFFSET_PARAM_PARAM = "paging.offset_param";

    protected static final String LIMIT_PARAM_PARAM = "paging.limit_param";

    protected static final String LIMIT_PARAM = "paging.limit";

    protected static final String CURSOR_PARAM_PARAM = "paging.cursor_param";

    protected static final String NEXT_POINTER_PARAM = "paging.next_pointer";

    protected static final String MAX_PAGES_PARAM = "paging.max_pages";

    /** Splits only where another URL starts, because a query may contain commas. */
    private static final Pattern URL_SEPARATOR = Pattern.compile(",(?=\\s*[a-zA-Z][a-zA-Z0-9+.-]*://)");

    private static final Pattern LINK_PATTERN = Pattern.compile("<([^>]*)>([^<]*)");

    private static final Pattern REL_PATTERN = Pattern.compile("rel\\s*=\\s*\"?([^\";,]*)", Pattern.CASE_INSENSITIVE);

    private final Type type;

    private final String pageParam;

    private final int start;

    private final String offsetParam;

    private final String limitParam;

    private final int limit;

    private final String cursorParam;

    private final JsonPointer nextPointer;

    private final int maxPages;

    /**
     * Reads the paging settings.
     *
     * @param paramMap the data store parameters
     * @param format the document format
     * @throws DataStoreException if a setting is missing or unusable
     */
    public UrlPaging(final DataStoreParams paramMap, final JsonRecordReader.Format format) {
        final String value = paramMap.getAsString(TYPE_PARAM, "none").trim();
        try {
            type = Type.valueOf(value.toUpperCase(Locale.ROOT));
        } catch (final IllegalArgumentException e) {
            throw new DataStoreException("Unknown " + TYPE_PARAM + ": " + value, e);
        }
        pageParam = paramMap.getAsString(PAGE_PARAM_PARAM, "page");
        start = JsonApiClient.getInt(paramMap, START_PARAM, 1, 0);
        offsetParam = paramMap.getAsString(OFFSET_PARAM_PARAM, "offset");
        limitParam = paramMap.getAsString(LIMIT_PARAM_PARAM, "limit");
        limit = JsonApiClient.getInt(paramMap, LIMIT_PARAM, 100, 1);
        cursorParam = paramMap.getAsString(CURSOR_PARAM_PARAM, "cursor");
        maxPages = JsonApiClient.getInt(paramMap, MAX_PAGES_PARAM, 10_000, 1);

        final String pointer = paramMap.getAsString(NEXT_POINTER_PARAM);
        if (StringUtil.isBlank(pointer)) {
            if (type == Type.CURSOR) {
                throw new DataStoreException(NEXT_POINTER_PARAM + " is required for " + TYPE_PARAM + "=cursor.");
            }
            nextPointer = null;
        } else {
            if (format == JsonRecordReader.Format.JSONL && (type == Type.CURSOR || type == Type.LINK)) {
                throw new DataStoreException(NEXT_POINTER_PARAM + " cannot be read from a JSON Lines response.");
            }
            try {
                nextPointer = JsonPointer.compile(pointer.trim());
            } catch (final IllegalArgumentException e) {
                throw new DataStoreException(NEXT_POINTER_PARAM + " is not a JSON Pointer: " + pointer, e);
            }
        }
    }

    /**
     * Splits and checks the {@code urls} parameter.
     *
     * @param value the parameter value
     * @return the URLs
     * @throws DataStoreException if a URL is not an {@code http} or {@code https} URL, or carries a user
     */
    public static List<String> parseUrls(final String value) {
        final List<String> urls = new ArrayList<>();
        for (final String part : URL_SEPARATOR.split(value)) {
            final String url = part.trim();
            if (url.isEmpty()) {
                continue;
            }
            final URI uri = toUri(url);
            final String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
            if (!"http".equals(scheme) && !"https".equals(scheme) || uri.getHost() == null) {
                throw new DataStoreException("urls accepts http and https URLs only.");
            }
            if (uri.getRawUserInfo() != null) {
                throw new DataStoreException("urls must not contain a user name or password. Use auth.type=basic.");
            }
            urls.add(url);
        }
        if (urls.isEmpty()) {
            throw new DataStoreException("urls has no URL.");
        }
        return urls;
    }

    /**
     * Returns a URL without its query and fragment, for logs and failure records.
     *
     * @param url the URL
     * @return the URL without query and fragment
     */
    public static String toName(final String url) {
        final String base = stripFragment(url);
        final int pos = base.indexOf('?');
        return pos < 0 ? base : base.substring(0, pos);
    }

    /**
     * Returns the first URL to request.
     *
     * @param url the configured URL
     * @return the URL of the first page
     */
    public String firstUrl(final String url) {
        return switch (type) {
        case PAGE -> setParam(url, pageParam, Integer.toString(start));
        case OFFSET -> setParam(setParam(url, offsetParam, "0"), limitParam, Integer.toString(limit));
        default -> url;
        };
    }

    /**
     * Returns the URL to request after a response.
     *
     * @param url the configured URL
     * @param currentUrl the URL of the response
     * @param pages the number of responses read so far
     * @param records the number of records of the response
     * @param response the response
     * @param encoding the encoding of the response
     * @return the next URL, or {@code null} after the last page
     * @throws IOException if the response cannot be read
     * @throws DataStoreException if the next URL is unusable or there are too many pages
     */
    public String nextUrl(final String url, final String currentUrl, final int pages, final int records, final CurlResponse response,
            final String encoding) throws IOException {
        final String next = switch (type) {
        case NONE -> null;
        case PAGE -> records == 0 ? null : setParam(url, pageParam, Integer.toString(start + pages));
        case OFFSET -> records == 0 ? null
                : setParam(setParam(url, offsetParam, Long.toString((long) pages * limit)), limitParam, Integer.toString(limit));
        case CURSOR -> {
            final String cursor = readNext(response, encoding);
            yield StringUtil.isBlank(cursor) ? null : setParam(url, cursorParam, cursor);
        }
        case LINK -> resolve(currentUrl, nextPointer != null ? readNext(response, encoding) : readLinkHeader(response));
        };
        // page and offset paging end with an empty page, which is not one of the pages
        final boolean tooMany = type == Type.PAGE || type == Type.OFFSET ? pages > maxPages : pages >= maxPages;
        if (next != null && tooMany) {
            throw new DataStoreException(toName(url) + " has more pages than " + MAX_PAGES_PARAM + "=" + maxPages + ".");
        }
        return next;
    }

    private String readNext(final CurlResponse response, final String encoding) throws IOException {
        try (Reader reader = new InputStreamReader(response.getContentAsStream(), encoding);
                JsonParser parser = new JsonFactory().createParser(reader)) {
            JsonToken token;
            while ((token = parser.nextToken()) != null) {
                if (token != JsonToken.FIELD_NAME && nextPointer.equals(parser.getParsingContext().pathAsPointer())) {
                    if (token == JsonToken.VALUE_NULL || token == JsonToken.VALUE_FALSE) {
                        return null;
                    }
                    if (token == JsonToken.VALUE_STRING || token.isNumeric()) {
                        return parser.getText();
                    }
                    throw new DataStoreException(NEXT_POINTER_PARAM + " does not point to a string or a number.");
                }
            }
        }
        return null;
    }

    private String readLinkHeader(final CurlResponse response) {
        for (final String header : response.getHeaderValues("Link")) {
            final Matcher link = LINK_PATTERN.matcher(header);
            while (link.find()) {
                final Matcher rel = REL_PATTERN.matcher(link.group(2));
                if (rel.find() && List.of(rel.group(1).trim().toLowerCase(Locale.ROOT).split("\\s+")).contains("next")) {
                    return link.group(1);
                }
            }
        }
        return null;
    }

    private static String resolve(final String currentUrl, final String next) {
        if (StringUtil.isBlank(next)) {
            return null;
        }
        final URI current = toUri(currentUrl);
        final String reference = next.trim();
        // URI#resolve drops the last path segment for a reference that is only a query
        final URI resolved = reference.startsWith("?") ? toUri(toName(currentUrl) + reference) : current.resolve(toUri(reference));
        if (resolved.getRawUserInfo() != null || !origin(current).equals(origin(resolved))) {
            throw new DataStoreException(
                    "The next page of " + toName(currentUrl) + " is on another origin, so it is not requested: " + resolved.getHost());
        }
        return resolved.toString();
    }

    private static String origin(final URI uri) {
        final String scheme = String.valueOf(uri.getScheme()).toLowerCase(Locale.ROOT);
        final int port = uri.getPort() >= 0 ? uri.getPort() : "https".equals(scheme) ? 443 : 80;
        return scheme + "://" + String.valueOf(uri.getHost()).toLowerCase(Locale.ROOT) + ":" + port;
    }

    private static URI toUri(final String url) {
        try {
            return new URI(url);
        } catch (final URISyntaxException e) {
            // neither the URL nor the message of the exception: both may carry a password or a key
            throw new DataStoreException("A configured URL or a next page link is not a valid URL.");
        }
    }

    private static String stripFragment(final String url) {
        final int pos = url.indexOf('#');
        return pos < 0 ? url : url.substring(0, pos);
    }

    /** Sets a query parameter, replacing the one the URL already has. */
    private static String setParam(final String url, final String name, final String value) {
        final String base = stripFragment(url);
        final int pos = base.indexOf('?');
        final List<String> params = new ArrayList<>();
        if (pos >= 0) {
            for (final String param : base.substring(pos + 1).split("&")) {
                final int eq = param.indexOf('=');
                final String key = eq < 0 ? param : param.substring(0, eq);
                if (!param.isEmpty() && !name.equals(URLDecoder.decode(key, StandardCharsets.UTF_8))) {
                    params.add(param);
                }
            }
        }
        params.add(URLEncoder.encode(name, StandardCharsets.UTF_8) + "=" + URLEncoder.encode(value, StandardCharsets.UTF_8));
        return (pos < 0 ? base : base.substring(0, pos)) + "?" + String.join("&", params);
    }
}
