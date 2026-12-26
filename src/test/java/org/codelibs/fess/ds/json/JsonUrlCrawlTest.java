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
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import org.codelibs.fess.app.service.FailureUrlService;
import org.codelibs.fess.ds.callback.IndexUpdateCallback;
import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.exception.DataStoreCrawlingException;
import org.codelibs.fess.exception.DataStoreException;
import org.codelibs.fess.helper.CrawlerStatsHelper;
import org.codelibs.fess.helper.SystemHelper;
import org.codelibs.fess.opensearch.config.exentity.CrawlingConfig;
import org.codelibs.fess.opensearch.config.exentity.DataConfig;
import org.codelibs.fess.opensearch.config.exentity.FailureUrl;
import org.codelibs.fess.script.ScriptEngineFactory;
import org.codelibs.fess.script.javascript.JavaScriptEngine;
import org.codelibs.fess.util.ComponentUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import com.sun.net.httpserver.HttpServer;

/** {@code urls}: the JSON data store reading records over HTTP, against a local server. */
public class JsonUrlCrawlTest extends UnitDsTestCase {

    private JsonDataStore dataStore;
    private Server server;
    private final List<String> failureUrls = new ArrayList<>();
    private final List<Map<String, Object>> stored = new ArrayList<>();

    @Override
    protected String prepareConfigFile() {
        return "test_app.xml";
    }

    @Override
    protected boolean isSuppressTestCaseTransaction() {
        return true;
    }

    @Override
    public void setUp(final TestInfo testInfo) throws Exception {
        super.setUp(testInfo);
        dataStore = new JsonDataStore();
        server = new Server();
        failureUrls.clear();
        stored.clear();
        ComponentUtil.register(new SystemHelper(), "systemHelper");
        final CrawlerStatsHelper crawlerStatsHelper = new CrawlerStatsHelper();
        crawlerStatsHelper.init();
        ComponentUtil.register(crawlerStatsHelper, "crawlerStatsHelper");
        ComponentUtil.register(new FailureUrlService() {
            @Override
            public FailureUrl store(final CrawlingConfig crawlingConfig, final String errorName, final String url, final Throwable e) {
                failureUrls.add(url + " " + e.getMessage());
                return null;
            }
        }, FailureUrlService.class.getCanonicalName());
        ComponentUtil.register(new ScriptEngineFactory(), "scriptEngineFactory");
        new JavaScriptEngine().register();
    }

    @Override
    public void tearDown(final TestInfo testInfo) throws Exception {
        server.close();
        super.tearDown(testInfo);
    }

    @Test
    public void test_singleUrl() {
        server.handler = r -> json("{\"data\":{\"items\":[{\"id\":\"1\"},{\"id\":\"2\"}]}}");

        crawl(params("urls", server.url("/items"), "root_path", "/data/items"));

        assertEquals("[1, 2]", ids());
        assertEquals(1, server.requests.size());
    }

    @Test
    public void test_commasInAQueryDoNotSplitTheUrl() {
        server.handler = r -> json("[]");

        crawl(params("urls", server.url("/a?fields=id,name") + " , " + server.url("/b")));

        assertEquals("[fields=id,name, ]", queries());
    }

    @Test
    public void test_urlsAndFiles() throws IOException {
        server.handler = r -> json("[{\"id\":\"url\"}]");
        final Path file = Files.createTempFile("records", ".json");
        Files.writeString(file, "[{\"id\":\"file\"}]");

        crawl(params("urls", server.url("/items"), "files", file.toString()));

        assertEquals("[file, url]", ids());
    }

    @Test
    public void test_bearerAndExtraHeader() {
        server.handler = r -> json("[]");

        crawl(params("urls", server.url("/a"), "auth_type", "bearer", "bearer.token", "t0k", "header.X-Extra", "yes"));

        assertEquals("Bearer t0k", server.requests.get(0).headers.get("authorization"));
        assertEquals("yes", server.requests.get(0).headers.get("x-extra"));
    }

    @Test
    public void test_basicAuth() {
        server.handler = r -> json("[]");

        crawl(params("urls", server.url("/a"), "auth_type", "basic", "basic.username", "user", "basic.password", "pw"));

        assertEquals("Basic " + Base64.getEncoder().encodeToString("user:pw".getBytes(StandardCharsets.UTF_8)),
                server.requests.get(0).headers.get("authorization"));
    }

    @Test
    public void test_apiKeyAuth() {
        server.handler = r -> json("[]");

        crawl(params("urls", server.url("/a"), "auth_type", "api_key", "api_key.header", "X-API-Key", "api_key.token", "k3y"));

        assertEquals("k3y", server.requests.get(0).headers.get("x-api-key"));
    }

    /** Fess resolves a snake_case parameter name to its camelCase spelling. */
    @Test
    public void test_camelCaseAuthNames() {
        server.handler = r -> json("[]");

        crawl(params("urls", server.url("/a"), "authType", "api_key", "apiKey.header", "X-API-Key", "apiKey.token", "k3y"));

        assertEquals("k3y", server.requests.get(0).headers.get("x-api-key"));
    }

    @Test
    public void test_redirectIsNotFollowed() throws IOException {
        try (Server other = new Server()) {
            other.handler = r -> json("[{\"id\":\"x\"}]");
            server.handler = r -> new Response(302, "", Map.of("Location", other.url("/elsewhere")));

            assertCrawlFails(params("urls", server.url("/a")));

            assertEquals(0, other.requests.size());
            assertEquals("[]", ids());
        }
    }

    @Test
    public void test_pagePagingStopsOnAnEmptyPage() {
        server.handler = r -> json(r.query.contains("page=3") ? "{\"items\":[]}"
                : "{\"items\":[{\"id\":\"" + (r.query.contains("page=2") ? "2" : "1") + "\"}]}");

        crawl(params("urls", server.url("/items?type=a&page=9"), "root_path", "/items", "paging.type", "page"));

        assertEquals("[1, 2]", ids());
        assertEquals("[type=a&page=1, type=a&page=2, type=a&page=3]", queries());
    }

    @Test
    public void test_offsetPaging() {
        server.handler = r -> json(r.query.contains("skip=4") ? "[]" : "[{\"id\":\"" + (r.query.contains("skip=2") ? "c" : "a") + "\"}]");

        crawl(params("urls", server.url("/items"), "paging.type", "offset", "paging.offset_param", "skip", "paging.limit_param", "top",
                "paging.limit", "2"));

        assertEquals("[skip=0&top=2, skip=2&top=2, skip=4&top=2]", queries());
    }

    @Test
    public void test_cursorPaging() {
        server.handler = r -> json(r.query.isEmpty() ? "{\"items\":[{\"id\":\"1\"}],\"meta\":{\"next\":\"a b\"}}"
                : "{\"items\":[{\"id\":\"2\"}],\"meta\":{\"next\":null}}");

        crawl(params("urls", server.url("/items"), "root_path", "/items", "paging.type", "cursor", "paging.next_pointer", "/meta/next"));

        assertEquals("[1, 2]", ids());
        assertEquals("[, cursor=a+b]", queries());
    }

    @Test
    public void test_linkHeaderPaging() {
        server.handler = r -> r.query.isEmpty()
                ? new Response(200, "[{\"id\":\"1\"}]", Map.of("Link", "</items?p=2>; rel=\"next\", </items?p=9>; rel=\"last\""))
                : json("[{\"id\":\"2\"}]");

        crawl(params("urls", server.url("/items"), "paging.type", "link"));

        assertEquals("[1, 2]", ids());
        assertEquals("[, p=2]", queries());
    }

    @Test
    public void test_linkPointerPaging() {
        server.handler = r -> json(r.query.isEmpty() ? "{\"items\":[{\"id\":\"1\"}],\"next\":\"" + server.url("/items?p=2") + "\"}"
                : "{\"items\":[{\"id\":\"2\"}]}");

        crawl(params("urls", server.url("/items"), "root_path", "/items", "paging.type", "link", "paging.next_pointer", "/next"));

        assertEquals("[1, 2]", ids());
    }

    @Test
    public void test_nextUrlOnAnotherOriginIsNotRequested() throws IOException {
        try (Server other = new Server()) {
            other.handler = r -> json("[{\"id\":\"x\"}]");
            server.handler = r -> new Response(200, "[{\"id\":\"1\"}]", Map.of("Link", "<" + other.url("/b") + ">; rel=next"));

            assertCrawlFails(params("urls", server.url("/a"), "paging.type", "link", "auth_type", "bearer", "bearer.token", "t0k"));

            assertEquals(0, other.requests.size());
        }
    }

    @Test
    public void test_repeatedCursorFails() {
        server.handler = r -> json("{\"items\":[{\"id\":\"1\"}],\"next\":\"same\"}");

        assertCrawlFails(
                params("urls", server.url("/items"), "root_path", "/items", "paging.type", "cursor", "paging.next_pointer", "/next"));

        assertEquals(2, server.requests.size());
    }

    @Test
    public void test_maxPagesFails() {
        server.handler = r -> json("[{\"id\":\"1\"}]");

        assertCrawlFails(params("urls", server.url("/items"), "paging.type", "page", "paging.max_pages", "3"));

        assertEquals(4, server.requests.size());
    }

    /** The empty page that ends page and offset paging is not one of the pages. */
    @Test
    public void test_exactlyMaxPagesSucceeds() {
        server.handler = r -> json(r.query.contains("page=3") ? "[]" : "[{\"id\":\"1\"}]");

        crawl(params("urls", server.url("/items"), "paging.type", "page", "paging.max_pages", "2"));

        assertEquals("[1, 1]", ids());
    }

    @Test
    public void test_queryOnlyNextLinkKeepsThePath() {
        server.handler = r -> r.query.equals("p=2") ? json("[{\"id\":\"2\"}]")
                : new Response(200, "[{\"id\":\"1\"}]", Map.of("Link", "<?p=2>; rel=next"));

        crawl(params("urls", server.url("/api/items?p=1"), "paging.type", "link"));

        assertEquals("[/api/items, /api/items]", server.requests.stream().map(r -> r.path).toList().toString());
    }

    /** A URL that does not parse may still carry a password, so it is never repeated. */
    @Test
    public void test_brokenUrlWithAPasswordIsNotRepeated() {
        final DataStoreException e = assertCrawlFails(params("urls", "https://u:S3CRET@127.0.0.1:1/x?q=a b"));

        assertFalse(e.getMessage(), e.getMessage().contains("S3CRET"));
        assertFalse(failureUrls.toString(), failureUrls.toString().contains("S3CRET"));
    }

    /** The authentication settings stay hidden even where the configured encryption pattern would not cover them. */
    @Test
    public void test_scriptsCannotReadAuthSettings() {
        final String[] names = { "auth_type", "authType", "basic.username", "basic.password", "bearer.token", "api_key.header",
                "api_key.token", "apiKey.header", "apiKey.token" };
        final DataStoreParams params = params("root_path", "/items");
        for (final String name : names) {
            params.put(name, "S3CRET");
        }

        final Map<String, Object> scriptParams = dataStore.createScriptParamMap(params, java.util.regex.Pattern.compile("nothing"));

        for (final String name : names) {
            assertTrue(name, scriptParams.containsKey(name));
            assertNull(name, scriptParams.get(name));
        }
        assertEquals("/items", scriptParams.get("root_path"));
    }

    @Test
    public void test_tooManyRequestsIsRetried() {
        server.handler = r -> server.requests.size() == 1 ? new Response(429, "", Map.of("Retry-After", "0")) : json("[{\"id\":\"1\"}]");

        crawl(params("urls", server.url("/items")));

        assertEquals("[1]", ids());
        assertEquals(2, server.requests.size());
    }

    @Test
    public void test_failingUrlFailsTheCrawlAfterTheOthersWereRead() {
        server.handler = r -> r.path.equals("/bad") ? new Response(500, "", Map.of("Retry-After", "0")) : json("[{\"id\":\"1\"}]");

        final DataStoreException e =
                assertCrawlFails(params("urls", server.url("/bad?api_key=S3CRET") + "," + server.url("/good"), "max_retry_count", "1"));

        assertEquals("[1]", ids());
        assertEquals(3, server.requests.size());
        assertEquals(1, failureUrls.size());
        assertTrue(failureUrls.get(0), failureUrls.get(0).contains("/bad"));
        assertFalse(failureUrls.get(0), failureUrls.get(0).contains("S3CRET"));
        assertFalse(e.getMessage(), e.getMessage().contains("S3CRET"));
    }

    @Test
    public void test_unparseableBodyFails() {
        server.handler = r -> new Response(200, "<html>\n<body>sign in</body>\n</html>\n", Map.of());

        assertCrawlFails(params("urls", server.url("/items")));
    }

    @Test
    public void test_emptyBodyFails() {
        server.handler = r -> json("");

        assertCrawlFails(params("urls", server.url("/items")));
    }

    @Test
    public void test_unmatchedRootPathFails() {
        server.handler = r -> json("{\"error\":\"expired\"}");

        assertCrawlFails(params("urls", server.url("/items"), "root_path", "/items"));

        assertEquals("[]", ids());
    }

    @Test
    public void test_abortedRecordFailsTheCrawl() {
        server.handler = r -> json("[{\"id\":\"1\"}]");
        final IndexUpdateCallback aborting = new Callback() {
            @Override
            public void store(final DataStoreParams paramMap, final Map<String, Object> dataMap) {
                throw new DataStoreCrawlingException("u", "stop", new IllegalStateException(), true);
            }
        };

        try {
            dataStore.storeData(new DataConfig(), aborting, params("urls", server.url("/items")), script(), new HashMap<>());
            fail("the crawl must fail");
        } catch (final DataStoreException e) {
            // expected
        }
    }

    @Test
    public void test_stopEndsPagingWithoutAFailure() {
        server.handler = r -> {
            dataStore.stop();
            return json("[{\"id\":\"1\"}]");
        };

        crawl(params("urls", server.url("/items"), "paging.type", "page"));

        assertEquals(1, server.requests.size());
    }

    @Test
    public void test_scriptsCannotReadUrlsOrHeaders() {
        server.handler = r -> json("[{\"id\":\"1\"}]");
        final Map<String, String> scriptMap = script();
        scriptMap.put("title", "urls");
        scriptMap.put("content", "header.Cookie");

        dataStore.storeData(new DataConfig(), new Callback(), params("urls", server.url("/items?k=S3CRET"), "header.Cookie", "c=S3CRET"),
                scriptMap, new HashMap<>());

        assertFalse(stored.toString(), stored.toString().contains("S3CRET"));
    }

    @Test
    public void test_invalidSettingsFailTheCrawlWithoutARequest() {
        server.handler = r -> json("[]");
        final String url = server.url("/items");

        assertCrawlFails(params("urls", "ftp://127.0.0.1/items"));
        assertCrawlFails(params("urls", url.replace("http://", "http://user:pw@")));
        assertCrawlFails(params("urls", url, "auth_type", "bearer"));
        assertCrawlFails(params("urls", url, "auth_type", "basic", "basic.username", "user"));
        assertCrawlFails(params("urls", url, "auth_type", "api_key", "api_key.token", "k3y"));
        assertCrawlFails(params("urls", url, "auth_type", "api_key", "api_key.header", "X-API-Key"));
        assertCrawlFails(params("urls", url, "auth_type", "header", "api_key.header", "X-API-Key", "api_key.token", "k3y"));
        assertCrawlFails(params("urls", url, "auth_type", "oauth"));
        assertCrawlFails(params("urls", url, "paging.type", "token"));
        assertCrawlFails(params("urls", url, "paging.type", "cursor"));
        assertCrawlFails(params("urls", url, "paging.type", "cursor", "paging.next_pointer", "/next", "format", "jsonl"));
        assertCrawlFails(params("urls", url, "format", "xml"));
        assertCrawlFails(params("urls", url, "include_pattern", "("));

        assertEquals(0, server.requests.size());
    }

    private void crawl(final DataStoreParams params) {
        dataStore.storeData(new DataConfig(), new Callback(), params, script(), new HashMap<>());
    }

    private DataStoreException assertCrawlFails(final DataStoreParams params) {
        try {
            crawl(params);
        } catch (final DataStoreException e) {
            return e;
        }
        fail("the crawl must fail: " + params.asMap());
        return null;
    }

    private static Map<String, String> script() {
        final Map<String, String> scriptMap = new HashMap<>();
        scriptMap.put("url", "id");
        return scriptMap;
    }

    private static DataStoreParams params(final String... values) {
        final DataStoreParams params = new DataStoreParams();
        for (int i = 0; i < values.length; i += 2) {
            params.put(values[i], values[i + 1]);
        }
        return params;
    }

    private String ids() {
        return stored.stream().map(m -> (String) m.get("url")).toList().toString();
    }

    private String queries() {
        return server.requests.stream().map(r -> r.query).toList().toString();
    }

    private static Response json(final String body) {
        return new Response(200, body, Map.of("Content-Type", "application/json"));
    }

    private class Callback implements IndexUpdateCallback {
        @Override
        public void store(final DataStoreParams paramMap, final Map<String, Object> dataMap) {
            stored.add(dataMap);
        }

        @Override
        public long getDocumentSize() {
            return stored.size();
        }

        @Override
        public long getExecuteTime() {
            return 0L;
        }

        @Override
        public void commit() {
            // nothing to commit
        }
    }

    private record Request(String path, String query, Map<String, String> headers) {
    }

    private record Response(int status, String body, Map<String, String> headers) {
    }

    /** A local HTTP server answering every request through {@link #handler}. */
    private static class Server implements AutoCloseable {
        private final HttpServer server;
        private final List<Request> requests = new ArrayList<>();
        private Function<Request, Response> handler;

        Server() throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/", exchange -> {
                final Map<String, String> headers = new HashMap<>();
                exchange.getRequestHeaders().forEach((k, v) -> headers.put(k.toLowerCase(java.util.Locale.ROOT), v.get(0)));
                final String query = exchange.getRequestURI().getRawQuery();
                final Request request = new Request(exchange.getRequestURI().getPath(), query == null ? "" : query, headers);
                requests.add(request);
                final Response response = handler.apply(request);
                response.headers.forEach((k, v) -> exchange.getResponseHeaders().add(k, v));
                final byte[] body = response.body.getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(response.status, body.length == 0 ? -1 : body.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(body);
                }
            });
            server.start();
        }

        String url(final String path) {
            return "http://127.0.0.1:" + server.getAddress().getPort() + path;
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }
}
