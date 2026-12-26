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

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.BooleanSupplier;
import java.util.regex.Pattern;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.codelibs.core.lang.StringUtil;
import org.codelibs.core.lang.ThreadUtil;
import org.codelibs.curl.Curl;
import org.codelibs.curl.CurlRequest;
import org.codelibs.curl.CurlResponse;
import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.exception.DataStoreException;

/**
 * Sends the GET requests of the {@code urls} parameter: authentication, extra headers, timeouts and
 * retries of {@code 429} and {@code 5xx} responses.
 *
 * <p>
 * Redirects are not followed, and no exception raised here carries the requested URL, whose query may
 * hold a credential.
 * </p>
 */
public class JsonApiClient {

    private static final Logger logger = LogManager.getLogger(JsonApiClient.class);

    protected static final String AUTH_TYPE_PARAM = "auth_type";

    protected static final String BASIC_USERNAME_PARAM = "basic.username";

    protected static final String BASIC_PASSWORD_PARAM = "basic.password";

    protected static final String BEARER_TOKEN_PARAM = "bearer.token";

    protected static final String API_KEY_HEADER_PARAM = "api_key.header";

    protected static final String API_KEY_TOKEN_PARAM = "api_key.token";

    // Fess also resolves a parameter written in camelCase (authType, apiKey.token)
    private static final Pattern AUTH_PARAM_PATTERN = Pattern.compile("auth_type|authType|(basic|bearer|api_key|apiKey)\\..*");

    protected static final String HEADER_PARAM_PREFIX = "header.";

    protected static final String MAX_RETRY_COUNT_PARAM = "max_retry_count";

    protected static final String CONNECTION_TIMEOUT_PARAM = "connection_timeout";

    protected static final String READ_TIMEOUT_PARAM = "read_timeout";

    private static final long MAX_RETRY_WAIT_SECONDS = 60L;

    private final Map<String, String> headers = new LinkedHashMap<>();

    private final int maxRetryCount;

    private final int connectionTimeout;

    private final int readTimeout;

    /**
     * Reads the request settings.
     *
     * @param paramMap the data store parameters
     * @throws DataStoreException if a setting is missing or unusable
     */
    public JsonApiClient(final DataStoreParams paramMap) {
        headers.put("Accept", "application/json");
        paramMap.asMap().forEach((key, value) -> {
            if (key.startsWith(HEADER_PARAM_PREFIX) && value != null) {
                headers.put(key.substring(HEADER_PARAM_PREFIX.length()), value.toString());
            }
        });
        final String authType = paramMap.getAsString(AUTH_TYPE_PARAM, "none").trim();
        switch (authType) {
        case "none" -> logger.debug("No authentication.");
        case "bearer" -> headers.put("Authorization", "Bearer " + require(paramMap, BEARER_TOKEN_PARAM));
        case "basic" -> headers.put("Authorization",
                "Basic " + Base64.getEncoder()
                        .encodeToString((require(paramMap, BASIC_USERNAME_PARAM) + ":" + require(paramMap, BASIC_PASSWORD_PARAM))
                                .getBytes(StandardCharsets.UTF_8)));
        case "api_key" -> headers.put(require(paramMap, API_KEY_HEADER_PARAM), require(paramMap, API_KEY_TOKEN_PARAM));
        default -> throw new DataStoreException("Unknown " + AUTH_TYPE_PARAM + ": " + authType);
        }
        maxRetryCount = getInt(paramMap, MAX_RETRY_COUNT_PARAM, 3, 0);
        connectionTimeout = getInt(paramMap, CONNECTION_TIMEOUT_PARAM, 10_000, 1);
        readTimeout = getInt(paramMap, READ_TIMEOUT_PARAM, 30_000, 1);
    }

    static boolean isAuthParam(final String key) {
        return AUTH_PARAM_PATTERN.matcher(key).matches();
    }

    /**
     * Requests a URL until it answers with a {@code 2xx} status.
     *
     * @param url the URL
     * @param name the name of the request in messages, without any credential
     * @param alive tells whether the crawl is still running
     * @return the response, to be closed by the caller, or {@code null} if the crawl was stopped while
     *         waiting to retry
     * @throws DataStoreException if no successful response was received
     */
    public CurlResponse get(final String url, final String name, final BooleanSupplier alive) {
        for (int attempt = 0;; attempt++) {
            final CurlRequest request = Curl.get(url)
                    .timeout(connectionTimeout, readTimeout)
                    .onConnect((r, connection) -> connection.setInstanceFollowRedirects(false));
            headers.forEach(request::header);
            final CurlResponse response;
            try {
                response = request.execute();
            } catch (final RuntimeException e) {
                Throwable cause = e;
                while (cause.getCause() != null) {
                    cause = cause.getCause();
                }
                throw new DataStoreException("Failed to access " + name + " (" + cause.getClass().getSimpleName() + ").");
            }
            final int status = response.getHttpStatusCode();
            if (status >= 200 && status < 300) {
                return response;
            }
            final long waitSeconds = getRetryWaitSeconds(response.getHeaderValue("Retry-After"), attempt);
            try {
                response.close();
            } catch (final Exception e) {
                logger.debug("Failed to close the response of {}.", name, e);
            }
            if (status != 429 && status < 500 || attempt >= maxRetryCount) {
                throw new DataStoreException(name + " returned HTTP " + status + ".");
            }
            logger.info("{} returned HTTP {}. Retrying in {} seconds.", name, status, waitSeconds);
            for (long i = 0; i < waitSeconds && alive.getAsBoolean(); i++) {
                ThreadUtil.sleep(1000L);
            }
            if (!alive.getAsBoolean()) {
                return null;
            }
        }
    }

    private static long getRetryWaitSeconds(final String retryAfter, final int attempt) {
        if (retryAfter != null) {
            try {
                return Math.min(Math.max(Long.parseLong(retryAfter.trim()), 0L), MAX_RETRY_WAIT_SECONDS);
            } catch (final NumberFormatException e) {
                logger.debug("Retry-After is not a number of seconds: {}", retryAfter, e);
            }
        }
        return Math.min(1L << Math.min(attempt, 6), MAX_RETRY_WAIT_SECONDS);
    }

    private static String require(final DataStoreParams paramMap, final String name) {
        final String value = paramMap.getAsString(name);
        if (StringUtil.isBlank(value)) {
            throw new DataStoreException(name + " is required.");
        }
        return value;
    }

    static int getInt(final DataStoreParams paramMap, final String name, final int defaultValue, final int min) {
        final String value = paramMap.getAsString(name);
        if (StringUtil.isBlank(value)) {
            return defaultValue;
        }
        try {
            final int number = Integer.parseInt(value.trim());
            if (number >= min) {
                return number;
            }
        } catch (final NumberFormatException e) {
            throw new DataStoreException(name + " is not an int value: " + value, e);
        }
        throw new DataStoreException(name + " must be " + min + " or more: " + value);
    }
}
