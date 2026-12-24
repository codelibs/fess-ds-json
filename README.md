JSON Data Store for Fess
[![Java CI with Maven](https://github.com/codelibs/fess-ds-json/actions/workflows/maven.yml/badge.svg)](https://github.com/codelibs/fess-ds-json/actions/workflows/maven.yml)
==========================

## Overview

JSON Data Store is an extension for Fess Data Store Crawling. It reads JSON from
local files or over HTTP and indexes each JSON object as a document.

Three document shapes are supported, and by default the shape is detected from the
document itself:

- JSON Lines - one JSON object per line
- a JSON array of objects, pretty-printed or minified
- a single JSON object

Records are pulled one at a time, so a large array is not held in memory.

## Installation

Install it from the Fess admin UI, under System > Plugin, or place the jar
manually:

1. Download `fess-ds-json-X.X.X.jar` from the
   [CodeLibs repository](https://maven.codelibs.org/release/org/codelibs/fess/fess-ds-json/)
   (15.7.0 and earlier are on
   [Maven Central](https://repo1.maven.org/maven2/org/codelibs/fess/fess-ds-json/)).
2. Copy it to `$FESS_HOME/app/WEB-INF/plugin` (`/usr/share/fess/app/WEB-INF/plugin`
   for a package install).
3. Restart Fess.

## Crawling Setting

Create the configuration under Crawler > Data Store, with `JsonDataStore` as the
handler name.

Parameter:

```
files=/var/data/products.jsonl
file_encoding=UTF-8
```

Script:

```
url="https://shop.example.com/product/" + id
title=name
content=description
digest=description
host="shop.example.com"
site="shop.example.com"
```

Top-level fields of the record are readable in the script as variables of the same
name. A nested object is a map and a nested array is a list, so `product.name` and
`tags[0]` work as well. A field whose name is not a valid identifier in the script
language cannot be referenced this way.

## Parameters

Names are given in snake_case; the camelCase spelling of each (`file_encoding` /
`fileEncoding`) works too.

| Parameter | Description | Default |
| --- | --- | --- |
| `files` | Comma-separated file paths. | |
| `directories` | Comma-separated directory paths whose files are crawled. | |
| `recursive` | Whether `directories` are scanned below their top level. | `false` |
| `max_depth` | How far below each directory the scan may descend when `recursive=true`. | `10` |
| `include_pattern` | Regular expression that a file's absolute path must match in full. | |
| `exclude_pattern` | Regular expression that a file's absolute path must not match in full. | |
| `file_suffixes` | Comma-separated file suffixes to accept, matched case-insensitively. | `.json,.jsonl` |
| `file_encoding` | Character encoding of the files. | `UTF-8` |
| `format` | Document shape: `auto`, `jsonl` or `json`. | `auto` |
| `root_path` | JSON Pointer selecting the part of each document to read records from, e.g. `/data/items`. | |

At least one of `files`, `directories` and `urls` must be set. Each file is read once
however many of `files` and `directories` reach it. Files named in `files` are crawled in
the given order, and the files found under a directory are crawled oldest first.

An unusable `format`, `include_pattern`, `exclude_pattern` or `urls` setting ends the
crawl before anything is read, and is recorded as a failure named after that
parameter. An unusable `max_depth` is reported in the log and the default is used.

### `urls`

```
urls=https://api.example.com/v1/articles
auth.type=bearer
auth.token=xxxxxxxx
paging.type=cursor
paging.next_pointer=/meta/next_cursor
root_path=/data
```

Each URL is read with `GET`. Several URLs are separated by commas; a comma inside a
query is kept. `format`, `root_path` and `file_encoding` apply to the responses.

| Parameter | Description | Default |
| --- | --- | --- |
| `urls` | Comma-separated `http` / `https` URLs. A user name in the URL is rejected. | |
| `auth.type` | `none`, `bearer` (`auth.token`), `basic` (`auth.username`, `auth.password`) or `header` (`auth.header` names the header, `auth.token` is its value). | `none` |
| `header.<name>` | An additional request header. | |
| `paging.type` | `none`, `page`, `offset`, `cursor` or `link`. | `none` |
| `paging.page_param`, `paging.start` | `page`: the query parameter and the first page number. | `page`, `1` |
| `paging.offset_param`, `paging.limit_param`, `paging.limit` | `offset`: the query parameters and the page size. | `offset`, `limit`, `100` |
| `paging.cursor_param` | `cursor`: the query parameter that takes the cursor. | `cursor` |
| `paging.next_pointer` | JSON Pointer to the next cursor (`cursor`, required) or to the next URL (`link`; without it the `Link` header with `rel="next"` is used). | |
| `paging.max_pages` | More pages than this is a failure. | `10000` |
| `max_retry_count` | Retries of a `429` or `5xx` response, waiting as `Retry-After` says (at most 60 seconds). | `3` |
| `connection_timeout`, `read_timeout` | Milliseconds. | `10000`, `30000` |

`page` and `offset` stop at a response with no records. `cursor` and `link` stop when
there is no next value. A next URL on another scheme, host or port is not requested, so
the credentials are not sent elsewhere, and redirects are not followed. Every URL in `urls` gets the same `auth.*`
and `header.*` values, so list only servers that may receive them.

Keep credentials in `auth.token` or `auth.password`: Fess encrypts parameters with such
names. `urls`, `auth.*` and `header.*` are not visible to scripts.

The crawl of a data config with `urls` fails when a URL cannot be read completely: a
status other than `2xx`, an empty or unparseable response, a `root_path` that matches
nothing, or a paging limit. The reason is in the failure URLs, without the query of the
URL. The other URLs are still read. Fess 15.11 or later then keeps the documents of the
previous crawls; earlier versions remove the documents that were not read. An API that
answers `404`, or drops the `root_path` key, after the last page of `page` or `offset`
paging therefore fails the crawl.

There is no incremental fetch, OAuth or `POST`, and no proxy setting.

### Permissions from the records

```
role.user_pointer=/acl/users
role.group_pointer=/acl/groups
default_permissions={role}admin
```

When a pointer is set, the roles of each document are the users and groups its record names, plus
`default_permissions`, and the **Permissions** field of the data config is not applied. A `role` entry
in the script still replaces them.

| Parameter | Description |
| --- | --- |
| `role.user_pointer`, `role.group_pointer` | JSON Pointer in each record (after `root_path`) to a name or an array of names. |
| `default_permissions` | Comma-separated permissions such as `{role}admin`, added to every document. Used only with a pointer. |

The names must be the ones Fess knows the users and groups by. Objects and names containing a
backslash are skipped with a WARN. A record that names nobody gets `default_permissions` only, and its
document is not searchable when that is empty. `{role}guest` in `default_permissions` makes every
document public.

**Changing who may read a document does not remove its old version at once.** The roles are part of the
document ID, so a changed record is indexed as a new document, and the old one stays searchable with its
old roles until it expires (the cleanup period, 3 days by default). The same applies to the documents
indexed before you first set a pointer, which usually carry `{role}guest`. To remove them at the end of
each crawl, set `keep_expires_docs=false` on the data config. A crawl which ends normally after reading
only a part of the data then removes the rest at once, so use it where that is acceptable.

### `root_path`

A JSON Pointer to a nested array indexes its elements as records:

```
root_path=/data/items
```

```json
{ "meta": { "count": 2 }, "data": { "items": [ { "id": "1" }, { "id": "2" } ] } }
```

A pointer that lands on an object instead yields that object as a single record,
and a pointer that matches nothing yields no records. `root_path` outranks
`format`, because a document reached through a pointer is never read line by line;
setting both logs a warning saying so.

### `format`

`auto` reads the start of the document and decides from its grammar, which is
enough for a well-formed file of any of the three shapes. Set `format=jsonl`
explicitly for a JSON Lines file whose leading lines may be broken or very long -
a banner, a progress log, a record cut off mid-transfer - since those are what the
detection has to read past.

The setting also decides what a bad record costs. Each line of a JSON Lines file is
parsed on its own, so a malformed line costs that line only. The other shapes are
read as a token stream, where a failure can swallow the record that follows, and a
document truncated mid-object never recovers: the source is abandoned with a
warning once it has produced only failures for long enough.

## Notes

Parameters whose names match `app.encrypt.property.pattern` (by default anything
ending in `password`, `key`, `token` or `secret`) are visible to scripts as `null`,
so a credential in the data store parameters cannot be copied into an indexed
field. A record field of the same name still takes priority, as any record field
does over a parameter.

## Documentation

See [JSON Connector](https://fess.codelibs.org/15.8/config/datastore/ds-json.html)
in the Fess documentation.
