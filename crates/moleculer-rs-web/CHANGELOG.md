# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org). Changes not listed here are in the git history.

## [Unreleased]

## [1.5.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-web-v1.4.3...moleculer-rs-web-v1.5.0) - 2026-12-31

### Added

- *(moleculer-rs-web)* serve the gateway from a server of the application

### Other

- *(moleculer-rs-web)* end server-sent event streams when the broker stops
- changelog sections of the versions released on 2026-12-26 by hand

## [1.4.3](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-web-v1.4.2...moleculer-rs-web-v1.4.3) - 2026-12-30

### Other

- updated the following local packages: moleculer-rs-core

## [1.4.2](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-web-v1.4.1...moleculer-rs-web-v1.4.2) - 2026-12-28

### Fixed

- *(moleculer-rs-web)* fail the file stream of a multipart request that is cancelled mid-upload
- *(web)* warn when PORT is not a port number

### Other

- *(moleculer-rs-web)* action visibility and properties are checked on one instance
- *(web)* add the request body fix to the 1.4.1 changelog

## [1.4.1](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-web-v1.4.0...moleculer-rs-web-v1.4.1) - 2026-12-26

### Fixed

- *(web)* do not serve internal actions (`$node.list` and the like) and the `listAliases` of a gateway over HTTP, by name or through `auto_aliases`: they gave the nodes, settings and routes of the system to anyone. To serve one, name it in an alias on a route that checks who is calling: `.alias("GET health", "$node.health")`
- *(web)* read off a request body that was left unread, so a client that is still sending keeps its connection and gets the response

## [1.4.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-web-v1.3.0...moleculer-rs-web-v1.4.0) - 2026-12-26

### Added

- setters for every `RouteConfig` option, and `RouteConfig::node_info`, a route for a project page that answers only this machine

### Other

- update brotli to 9 (was 8)

## [1.3.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-web-v1.2.3...moleculer-rs-web-v1.3.0) - 2026-12-26

### Added

- *(web)* implement Debug for the public types and re-export http and tracing

### Fixed

- *(web)* give a slow HTTP/2 reader 60 s to answer a ping
- *(web)* merge a JSON object of a Buffer-typed body by its keys
- *(web)* refuse a REST alias given a function instead of a service
- *(web)* read an X-Forwarded-For entry with a port as the client address
- *(web)* close silent HTTP/2 connections, stop during TLS handshakes and answer 503 to an unhandled request
- *(web)* treat route paths that differ only in slashes as one in add_route and remove_route
- *(web)* keep the rate limit counters of a route when the routes are rebuilt
- *(web)* match aliases with several params in time linear in the URL length
- *(web)* ignore a 1xx $statusCode
- *(web)* inflate every zstd frame within a bounded window, and clearer body errors
- *(web)* let multipart actions see a failed upload, and accept large files over HTTP/2
- *(web)* send the whole body of a stream alias when the action answers first
- ship the license file with every crate

### Other

- *(web)* show authentication with authorization, and use the paths of the facade
- *(web)* cover use middlewares, per-route authentication and on_after_call with streams

## [1.2.3](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-web-v1.2.2...moleculer-rs-web-v1.2.3) - 2026-12-24

### Fixed

- *(web)* close open connections after shutdown_timeout on stop

### Other

- how a producer learns that a stream is not read

## [1.2.2](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-web-v1.2.1...moleculer-rs-web-v1.2.2) - 2026-12-24

### Fixed

- *(web)* keep response headers when a middleware fails

## [1.2.1](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-web-v1.2.0...moleculer-rs-web-v1.2.1) - 2026-12-24

### Fixed

- *(web)* warn when a route of the settings replaces another

### Other

- a changelog in every crate

## [1.2.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-web-v1.1.0...moleculer-rs-web-v1.2.0) - 2026-12-24

### Added

- compress responses with br, gzip or deflate, off unless set on the gateway, a route or the static files ([#78](https://github.com/hotdream1990/moleculer-rs/pull/78))

### Fixed

- no OPTIONS request calls an action: one without `Access-Control-Request-Method` is answered 204 instead of calling the `GET` alias ([#78](https://github.com/hotdream1990/moleculer-rs/pull/78))

## [1.1.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-web-v1.0.1...moleculer-rs-web-v1.1.0) - 2026-12-24

### Added

- `pathToRegexpOptions` of a route ([#76](https://github.com/hotdream1990/moleculer-rs/pull/76))
